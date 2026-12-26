import asyncio
import json
import time
import uuid

import pytest

from app.services.dispatch import create_offer_for_order
from tests.conftest import create_paid_order, provision_actors


@pytest.mark.asyncio
async def test_location_store_nearest_query_and_60s_offline_detection(client, redis_store):
    actors = await provision_actors(client, riders=2, restaurants=1, customers=1)
    r_near = actors["riders"][0]
    r_far = actors["riders"][1]

    # Update exact coordinates via Redis store with controlled timestamps
    now = time.time()
    await redis_store.update_rider_location(r_near["id"], 12.9718, 77.5948, now_ts=now)
    await redis_store.update_rider_location(r_far["id"], 12.9900, 77.6100, now_ts=now)

    nearby = await redis_store.find_nearby_riders(12.9716, 77.5946, radius_km=5.0)
    assert len(nearby) == 2
    assert nearby[0]["rider_id"] == r_near["id"]
    assert nearby[0]["distance_km"] < nearby[1]["distance_km"]

    # Simulate near rider silent for 65 seconds (> 60s threshold)
    await redis_store.update_rider_location(r_near["id"], 12.9718, 77.5948, now_ts=now - 65)
    loc = await redis_store.get_rider_location(r_near["id"])
    assert loc is not None
    assert loc["online"] is False

    swept = await redis_store.sweep_offline_riders()
    assert r_near["id"] in swept
    assert r_far["id"] not in swept

    nearby_after = await redis_store.find_nearby_riders(12.9716, 77.5946, radius_km=5.0)
    assert [n["rider_id"] for n in nearby_after] == [r_far["id"]]


@pytest.mark.asyncio
async def test_realtime_tracking_sse_and_eta_updates(client, redis_store, db_session):
    actors = await provision_actors(client, riders=1, restaurants=1, customers=1)
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    order = await create_paid_order(
        client,
        cust["token"],
        rest["id"],
        dropoff={"lat": 12.9916, "lng": 77.6146},
    )
    oid = order["id"]

    await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "ACCEPTED"},
    )
    await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )

    offer = await create_offer_for_order(uuid.UUID(oid), db_session, redis_store)
    assert offer is not None
    await client.post(
        f"/api/riders/{rider['id']}/offers/{offer.id}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )

    # Push rider location closer to restaurant and verify ETA is positive & updates
    await client.post(
        f"/api/riders/{rider['id']}/location",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"lat": 12.9720, "lng": 77.5950, "speed_mps": 7.5},
    )
    got = await client.get(f"/api/orders/{oid}", headers={"Authorization": f"Bearer {cust['token']}"})
    assert got.status_code == 200
    eta_far = got.json()["eta_seconds"]
    assert eta_far is not None and eta_far > 0

    # Mark PICKED_UP and move rider very close to dropoff
    await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"status": "PICKED_UP"},
    )
    await client.post(
        f"/api/riders/{rider['id']}/location",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"lat": 12.9910, "lng": 77.6140, "speed_mps": 7.5},
    )
    got2 = await client.get(f"/api/orders/{oid}", headers={"Authorization": f"Bearer {cust['token']}"})
    eta_close = got2.json()["eta_seconds"]
    assert eta_close is not None and eta_close < eta_far

    # Test real SSE stream snapshot + live rider_location event via Redis Pub/Sub
    pubsub = redis_store.client.pubsub()
    await pubsub.subscribe(f"order:track:{oid}")
    try:
        # Drain subscribe ack
        await pubsub.get_message(timeout=0.2)
        await client.post(
            f"/api/riders/{rider['id']}/location",
            headers={"Authorization": f"Bearer {rider['token']}"},
            json={"lat": 12.9914, "lng": 77.6144, "heading": 45.0},
        )
        msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=2.0)
        assert msg is not None
        payload = json.loads(msg["data"])
        assert payload["event"] == "rider_location"
        assert payload["data"]["rider_location"]["lat"] == 12.9914
        assert payload["data"]["eta_seconds"] is not None
    finally:
        await pubsub.unsubscribe(f"order:track:{oid}")
        await pubsub.aclose()
