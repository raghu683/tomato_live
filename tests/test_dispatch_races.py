import asyncio
import uuid
from datetime import timedelta

import pytest
from sqlalchemy import func, select, update

from app.db.models import DispatchOffer, OfferStatus, Order, OrderAssignment, Rider
from app.db.session import get_session_factory
from app.services.dispatch import accept_offer, create_offer_for_order, expire_overdue_offers
from tests.conftest import create_paid_order, provision_actors


@pytest.mark.asyncio
async def test_concurrent_accept_same_offer_only_one_succeeds(client, redis_store, db_session):
    actors = await provision_actors(client, riders=1, restaurants=1, customers=1, capacity=2)
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    order = await create_paid_order(client, cust["token"], rest["id"])
    oid = order["id"]
    await client.post(f"/api/orders/{oid}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "ACCEPTED"})
    await client.post(f"/api/orders/{oid}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "READY"})

    offer = await create_offer_for_order(uuid.UUID(oid), db_session, redis_store)
    assert offer is not None

    # 15 parallel accept attempts for the exact same offer
    resps = await asyncio.gather(
        *[
            client.post(
                f"/api/riders/{rider['id']}/offers/{offer.id}/accept",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
            for _ in range(15)
        ]
    )
    ok_count = sum(1 for r in resps if r.status_code == 200)
    conflict_count = sum(1 for r in resps if r.status_code == 409)
    assert ok_count == 1
    assert conflict_count == 14

    # Verify DB invariants: exactly 1 OrderAssignment and rider.active_orders == 1
    async with get_session_factory()() as check_sess:
        assign_cnt = await check_sess.scalar(
            select(func.count(OrderAssignment.id)).where(OrderAssignment.order_id == uuid.UUID(oid))
        )
        r_row = await check_sess.scalar(select(Rider).where(Rider.id == uuid.UUID(rider["id"])))
        assert assign_cnt == 1
        assert r_row.active_orders == 1


@pytest.mark.asyncio
async def test_concurrent_workers_never_create_duplicate_pending_offers(client, redis_store):
    actors = await provision_actors(client, riders=5, restaurants=1, customers=1, capacity=2)
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    order = await create_paid_order(client, cust["token"], rest["id"])
    oid = uuid.UUID(order["id"])
    await client.post(f"/api/orders/{oid}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "ACCEPTED"})
    await client.post(f"/api/orders/{oid}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "READY"})

    factory = get_session_factory()

    async def worker_attempt():
        async with factory() as sess:
            await create_offer_for_order(oid, sess, redis_store)

    await asyncio.gather(*[worker_attempt() for _ in range(12)])

    async with factory() as check_sess:
        pending_cnt = await check_sess.scalar(
            select(func.count(DispatchOffer.id)).where(
                DispatchOffer.order_id == oid,
                DispatchOffer.status == OfferStatus.PENDING.value,
            )
        )
        assert pending_cnt == 1


@pytest.mark.asyncio
async def test_rider_capacity_never_exceeded_under_parallel_accepts(client, redis_store):
    # One rider with capacity=1, TWO different orders with offers directly inserted
    actors = await provision_actors(client, riders=1, restaurants=1, customers=1, capacity=1)
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    o1 = await create_paid_order(client, cust["token"], rest["id"])
    o2 = await create_paid_order(client, cust["token"], rest["id"])
    for o in (o1, o2):
        await client.post(f"/api/orders/{o['id']}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "ACCEPTED"})
        await client.post(f"/api/orders/{o['id']}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "READY"})

    factory = get_session_factory()
    async with factory() as sess:
        db_now = await sess.scalar(select(func.now()))
        off1 = DispatchOffer(
            order_id=uuid.UUID(o1["id"]),
            rider_id=uuid.UUID(rider["id"]),
            status=OfferStatus.PENDING.value,
            expires_at=db_now + timedelta(seconds=30),
        )
        off2 = DispatchOffer(
            order_id=uuid.UUID(o2["id"]),
            rider_id=uuid.UUID(rider["id"]),
            status=OfferStatus.PENDING.value,
            expires_at=db_now + timedelta(seconds=30),
        )
        sess.add_all([off1, off2])
        await sess.commit()
        off1_id, off2_id = off1.id, off2.id

    res1, res2 = await asyncio.gather(
        client.post(f"/api/riders/{rider['id']}/offers/{off1_id}/accept", headers={"Authorization": f"Bearer {rider['token']}"}),
        client.post(f"/api/riders/{rider['id']}/offers/{off2_id}/accept", headers={"Authorization": f"Bearer {rider['token']}"}),
    )
    codes = sorted([res1.status_code, res2.status_code])
    assert codes == [200, 409]

    async with factory() as check_sess:
        r_row = await check_sess.scalar(select(Rider).where(Rider.id == uuid.UUID(rider["id"])))
        assert r_row.active_orders == 1
        assert r_row.active_orders <= r_row.capacity


@pytest.mark.asyncio
async def test_offer_timeout_rejects_late_accept_and_redispatches_to_next_rider(client, redis_store, db_session):
    actors = await provision_actors(client, riders=2, restaurants=1, customers=1, capacity=2)
    r1, r2 = actors["riders"][0], actors["riders"][1]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    # Put r1 strictly closer to restaurant
    rest_lat = (await client.get(f"/api/orders/{(await create_paid_order(client, cust['token'], rest['id']))['id']}", headers={"Authorization": f"Bearer {cust['token']}"})).json()["pickup"]["lat"]
    order = await create_paid_order(client, cust["token"], rest["id"])
    oid = uuid.UUID(order["id"])
    await client.post(f"/api/orders/{oid}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "ACCEPTED"})
    await client.post(f"/api/orders/{oid}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "READY"})

    # Drain queue created by READY
    while await redis_store.pop_dispatch_job(timeout_seconds=0) is not None:
        pass

    first_offer = await create_offer_for_order(oid, db_session, redis_store)
    assert first_offer is not None
    first_rider_id = str(first_offer.rider_id)

    # Backdate expires_at past DB now to simulate 30-second timeout
    await db_session.execute(
        update(DispatchOffer)
        .where(DispatchOffer.id == first_offer.id)
        .values(expires_at=func.now() - timedelta(seconds=5))
    )
    await db_session.commit()

    # Rider attempts to accept AFTER timeout -> MUST be rejected with 409 OFFER_EXPIRED
    first_token = r1["token"] if r1["id"] == first_rider_id else r2["token"]
    late = await client.post(
        f"/api/riders/{first_rider_id}/offers/{first_offer.id}/accept",
        headers={"Authorization": f"Bearer {first_token}"},
    )
    assert late.status_code == 409
    assert late.json()["error"]["code"] == "OFFER_EXPIRED"

    # Redispatch job was enqueued -> next offer goes to the SECOND rider!
    job = await redis_store.pop_dispatch_job(timeout_seconds=1)
    assert job is not None and job["order_id"] == str(oid)

    second_offer = await create_offer_for_order(oid, db_session, redis_store)
    assert second_offer is not None
    assert str(second_offer.rider_id) != first_rider_id
    assert second_offer.attempt == 2

    # Also test reaper helper directly
    await db_session.execute(
        update(DispatchOffer)
        .where(DispatchOffer.id == second_offer.id)
        .values(expires_at=func.now() - timedelta(seconds=1))
    )
    await db_session.commit()
    expired_count = await expire_overdue_offers(db_session, redis_store)
    assert expired_count == 1
