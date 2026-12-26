import asyncio
import uuid

import pytest

from tests.conftest import create_paid_order, make_webhook_request, provision_actors


@pytest.mark.asyncio
async def test_idempotent_order_creation_and_conflict(client):
    actors = await provision_actors(client, riders=1, restaurants=1, customers=1)
    cust_tok = actors["customers"][0]["token"]
    rest_id = actors["restaurants"][0]["id"]

    # Missing Idempotency-Key rejected
    missing = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust_tok}"},
        json={"restaurant_id": rest_id, "total": 20.0},
    )
    assert missing.status_code == 400
    assert missing.json()["error"]["code"] == "MISSING_IDEMPOTENCY_KEY"

    payload = {
        "restaurant_id": rest_id,
        "items": [{"name": "Pasta", "quantity": 2, "price": 12.5}],
        "dropoff_lat": 12.98,
        "dropoff_lng": 77.60,
    }
    headers = {"Authorization": f"Bearer {cust_tok}", "Idempotency-Key": "order-key-123"}

    # Fire 5 concurrent identical requests
    responses = await asyncio.gather(
        *[client.post("/api/orders", headers=headers, json=payload) for _ in range(5)]
    )
    ids = {r.json()["id"] for r in responses}
    assert all(r.status_code == 201 for r in responses)
    assert len(ids) == 1
    assert responses[0].json()["total"] == 25.0
    assert responses[0].json()["status"] == "PLACED"

    # Reusing key with DIFFERENT payload returns 409 Conflict
    diff_payload = {**payload, "items": [{"name": "Pizza", "quantity": 1, "price": 99.0}]}
    conflict = await client.post("/api/orders", headers=headers, json=diff_payload)
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "IDEMPOTENCY_KEY_REUSED"


@pytest.mark.asyncio
async def test_order_state_machine_and_payment_gate(client, redis_store, db_session):
    from app.services.dispatch import create_offer_for_order

    actors = await provision_actors(client, riders=1, restaurants=1, customers=1)
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    # Create UNPAID order
    cr = await client.post(
        "/api/orders",
        headers={
            "Authorization": f"Bearer {cust['token']}",
            "Idempotency-Key": f"sm-{uuid.uuid4().hex}",
        },
        json={"restaurant_id": rest["id"], "total": 18.0},
    )
    assert cr.status_code == 201
    oid = cr.json()["id"]

    # Illegal skip PLACED -> READY
    skip = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )
    assert skip.status_code == 409
    assert skip.json()["error"]["code"] == "INVALID_STATE_TRANSITION"

    # Blocked PLACED -> ACCEPTED before payment succeeds (M6)
    unpaid_acc = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "ACCEPTED"},
    )
    assert unpaid_acc.status_code == 409
    assert unpaid_acc.json()["error"]["code"] == "PAYMENT_REQUIRED"

    # Pay via signed webhook
    body, wh_headers = make_webhook_request(oid, 18.0)
    wh = await client.post("/api/payments/webhook", content=body, headers=wh_headers)
    assert wh.status_code == 200

    # Customer cannot ACCEPT order (RBAC)
    cust_acc = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={"status": "ACCEPTED"},
    )
    assert cust_acc.status_code == 403

    # Restaurant ACCEPT -> READY (enqueues dispatch job on Redis queue)
    acc = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "ACCEPTED"},
    )
    assert acc.status_code == 200
    assert acc.json()["status"] == "ACCEPTED"

    ready = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )
    assert ready.status_code == 200
    assert ready.json()["status"] == "READY"
    assert await redis_store.queue_depth() == 1

    # Worker picks up job and creates offer
    job = await redis_store.pop_dispatch_job(timeout_seconds=1)
    assert job and job["order_id"] == oid
    offer = await create_offer_for_order(uuid.UUID(oid), db_session, redis_store)
    assert offer is not None

    # Rider accepts offer
    r_acc = await client.post(
        f"/api/riders/{rider['id']}/offers/{offer.id}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert r_acc.status_code == 200

    # Restaurant cannot mark PICKED_UP (rider only)
    rest_pu = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "PICKED_UP"},
    )
    assert rest_pu.status_code == 403

    # Rider marks PICKED_UP -> DELIVERED
    pu = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"status": "PICKED_UP"},
    )
    assert pu.status_code == 200

    # Cannot CANCEL after PICKED_UP
    bad_cancel = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={"status": "CANCELLED"},
    )
    assert bad_cancel.status_code == 409

    deliv = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"status": "DELIVERED"},
    )
    assert deliv.status_code == 200
    assert deliv.json()["status"] == "DELIVERED"

    # Terminal state: no outgoing transitions
    after = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"status": "PICKED_UP"},
    )
    assert after.status_code == 409


@pytest.mark.asyncio
async def test_cancel_rules(client):
    actors = await provision_actors(client, riders=1, restaurants=1, customers=1)
    order = await create_paid_order(client, actors["customers"][0]["token"], actors["restaurants"][0]["id"])
    cancel = await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {actors['customers'][0]['token']}"},
        json={"status": "CANCELLED", "reason": "changed mind"},
    )
    assert cancel.status_code == 200
    assert cancel.json()["status"] == "CANCELLED"
    assert cancel.json()["cancel_reason"] == "changed mind"
