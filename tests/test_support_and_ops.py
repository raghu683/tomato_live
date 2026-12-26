import uuid
from datetime import timedelta

import pytest
from sqlalchemy import func, update

from app.db.models import Order
from app.services.dispatch import create_offer_for_order
from tests.conftest import create_paid_order, provision_actors


@pytest.mark.asyncio
async def test_ai_support_grounded_answers_and_delay_classification(client, redis_store, db_session):
    actors = await provision_actors(client, riders=1, restaurants=1, customers=2)
    cust = actors["customers"][0]
    other_cust = actors["customers"][1]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    order = await create_paid_order(client, cust["token"], rest["id"])
    oid = order["id"]

    # Unauthorized customer cannot query someone else's order
    unauth = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {other_cust['token']}"},
        json={"order_id": oid, "question": "Where is my order?"},
    )
    assert unauth.status_code == 403

    # Move order to READY and backdate ready_at to trigger DISPATCH_NO_RIDER delay classification
    await client.post(f"/api/orders/{oid}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "ACCEPTED"})
    await client.post(f"/api/orders/{oid}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "READY"})
    await db_session.execute(
        update(Order).where(Order.id == uuid.UUID(oid)).values(ready_at=func.now() - timedelta(seconds=120))
    )
    await db_session.commit()

    ask_late = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={"order_id": oid, "question": "Why is my order late?"},
    )
    assert ask_late.status_code == 200
    body = ask_late.json()
    assert body["grounded"] is True
    assert body["status"] == "READY"
    assert "READY" in body["answer"]
    assert body["delay_classification"]["category"] == "DISPATCH_NO_RIDER"
    tool_names = [tc["tool"] for tc in body["tool_calls"]]
    assert "get_order_details" in tool_names
    assert "get_dispatch_history" in tool_names
    assert "get_rider_live_location" in tool_names
    assert "classify_delay_reason" in tool_names

    # Now assign rider and verify support reports live rider info & real status
    offer = await create_offer_for_order(uuid.UUID(oid), db_session, redis_store)
    await client.post(
        f"/api/riders/{rider['id']}/offers/{offer.id}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    ask_where = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={"order_id": oid, "question": "Where is my order now?"},
    )
    assert ask_where.status_code == 200
    where_body = ask_where.json()
    assert where_body["status"] == "READY"
    assert rider["id"] in where_body["answer"]
    assert where_body["eta_seconds"] is not None

    # Non-existent order returns 404 (never invents a status)
    missing = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={"order_id": str(uuid.uuid4()), "question": "Where is my order?"},
    )
    assert missing.status_code == 404
