import uuid

import pytest

from app.core.geo import is_batch_compatible
from app.services.dispatch import create_offer_for_order
from tests.conftest import create_paid_order, provision_actors


@pytest.mark.asyncio
async def test_bonus_order_batching_two_orders_one_rider(client, redis_store, db_session):
    # Pure geo route compatibility sanity check
    ok, detour = is_batch_compatible(
        existing_pickup=(12.9716, 77.5946),
        existing_dropoff=(12.9850, 77.6050),
        new_pickup=(12.9720, 77.5950),
        new_dropoff=(12.9870, 77.6070),
    )
    assert ok is True
    assert detour < 1.5

    # End-to-end batching: 1 rider with capacity=2 accepts two nearby same-direction orders
    actors = await provision_actors(client, riders=1, restaurants=1, customers=2, capacity=2)
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    c1, c2 = actors["customers"][0], actors["customers"][1]

    o1 = await create_paid_order(client, c1["token"], rest["id"], dropoff={"lat": 12.9850, "lng": 77.6050})
    o2 = await create_paid_order(client, c2["token"], rest["id"], dropoff={"lat": 12.9870, "lng": 77.6070})

    for o in (o1, o2):
        await client.post(f"/api/orders/{o['id']}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "ACCEPTED"})
        await client.post(f"/api/orders/{o['id']}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "READY"})

    # Dispatch & accept order 1
    off1 = await create_offer_for_order(uuid.UUID(o1["id"]), db_session, redis_store)
    assert off1 is not None and off1.is_batched is False
    a1 = await client.post(f"/api/riders/{rider['id']}/offers/{off1.id}/accept", headers={"Authorization": f"Bearer {rider['token']}"})
    assert a1.status_code == 200
    assert a1.json()["rider_active_orders"] == 1

    # Dispatch & accept order 2 -> should be BATCHED onto the same rider!
    off2 = await create_offer_for_order(uuid.UUID(o2["id"]), db_session, redis_store)
    assert off2 is not None
    assert str(off2.rider_id) == rider["id"]
    assert off2.is_batched is True
    a2 = await client.post(f"/api/riders/{rider['id']}/offers/{off2.id}/accept", headers={"Authorization": f"Bearer {rider['token']}"})
    assert a2.status_code == 200
    assert a2.json()["is_batched"] is True
    assert a2.json()["rider_active_orders"] == 2

    # Both orders share batch_group_id
    g1 = (await client.get(f"/api/orders/{o1['id']}", headers={"Authorization": f"Bearer {c1['token']}"})).json()
    g2 = (await client.get(f"/api/orders/{o2['id']}", headers={"Authorization": f"Bearer {c2['token']}"})).json()
    assert g1["batch_group_id"] is not None
    assert g1["batch_group_id"] == g2["batch_group_id"]


@pytest.mark.asyncio
async def test_bonus_surge_aware_multiplier(client, redis_store):
    actors = await provision_actors(client, riders=1, restaurants=1, customers=1, lat=12.9716, lng=77.5946)
    # 0 demand -> 1.0x
    s0 = await client.get("/api/ops/surge?lat=12.9716&lng=77.5946")
    assert s0.status_code == 200
    assert s0.json()["surge_multiplier"] == 1.0

    # Simulate 2 ready orders with only 1 rider nearby -> 2.0x surge!
    await redis_store.record_zone_demand(12.9716, 77.5946, str(uuid.uuid4()))
    await redis_store.record_zone_demand(12.9716, 77.5946, str(uuid.uuid4()))
    s1 = await client.get("/api/ops/surge?lat=12.9716&lng=77.5946")
    assert s1.status_code == 200
    assert s1.json()["demand_ready_orders"] == 2
    assert s1.json()["online_riders_nearby"] == 1
    assert s1.json()["surge_multiplier"] == 2.0


@pytest.mark.asyncio
async def test_bonus_rate_limiting_returns_429(redis_store, monkeypatch):
    from httpx import ASGITransport, AsyncClient
    from app.core.config import get_settings
    from app.main import create_app

    monkeypatch.setenv("RATE_LIMIT_ENABLED", "true")
    monkeypatch.setenv("RATE_LIMIT_DEFAULT_PER_MINUTE", "3")
    get_settings.cache_clear()

    app = create_app()
    app.state.redis = redis_store.client
    app.state.redis_store = redis_store
    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
            statuses = []
            for _ in range(5):
                r = await ac.get("/api/ops/surge?lat=12.97&lng=77.59")
                statuses.append(r.status_code)
                if r.status_code == 429:
                    assert r.json()["error"]["code"] == "RATE_LIMITED"
                    assert "Retry-After" in r.headers
            assert statuses[:3] == [200, 200, 200]
            assert 429 in statuses[3:]
    finally:
        monkeypatch.setenv("RATE_LIMIT_DEFAULT_PER_MINUTE", "1000")
        get_settings.cache_clear()
