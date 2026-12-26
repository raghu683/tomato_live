import asyncio
import time
import uuid

import pytest

from tests.conftest import make_webhook_request, provision_actors


@pytest.mark.asyncio
async def test_payment_webhook_signature_replay_and_idempotency(client):
    actors = await provision_actors(client, riders=1, restaurants=1, customers=1)
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]

    cr = await client.post(
        "/api/orders",
        headers={
            "Authorization": f"Bearer {cust['token']}",
            "Idempotency-Key": f"pay-{uuid.uuid4().hex}",
        },
        json={"restaurant_id": rest["id"], "total": 42.50},
    )
    order = cr.json()
    oid = order["id"]

    # 1. Missing signature -> 401
    raw, _ = make_webhook_request(oid, 42.50)
    r_missing = await client.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json"})
    assert r_missing.status_code == 401
    assert r_missing.json()["error"]["code"] == "MISSING_WEBHOOK_SIGNATURE"

    # 2. Forged signature (wrong secret) -> 401
    forged_raw, forged_hdr = make_webhook_request(oid, 42.50, secret="whsec_wrong_secret")
    r_forged = await client.post("/api/payments/webhook", content=forged_raw, headers=forged_hdr)
    assert r_forged.status_code == 401
    assert r_forged.json()["error"]["code"] == "INVALID_WEBHOOK_SIGNATURE"

    # 3. Tampered body with valid sig for original body -> 401
    orig_raw, orig_hdr = make_webhook_request(oid, 42.50)
    tampered_raw = orig_raw.replace(b"42.5", b"1.0")
    r_tamper = await client.post("/api/payments/webhook", content=tampered_raw, headers=orig_hdr)
    assert r_tamper.status_code == 401

    # 4. Replayed old timestamp (> 5 min ago) -> 401
    stale_ts = int(time.time()) - 600
    stale_raw, stale_hdr = make_webhook_request(oid, 42.50, ts=stale_ts)
    r_stale = await client.post("/api/payments/webhook", content=stale_raw, headers=stale_hdr)
    assert r_stale.status_code == 401
    assert r_stale.json()["error"]["code"] == "WEBHOOK_TIMESTAMP_OUT_OF_RANGE"

    # 5. Amount mismatch -> 422
    bad_amt_raw, bad_amt_hdr = make_webhook_request(oid, 10.00)
    r_amt = await client.post("/api/payments/webhook", content=bad_amt_raw, headers=bad_amt_hdr)
    assert r_amt.status_code == 422
    assert r_amt.json()["error"]["code"] == "AMOUNT_MISMATCH"

    # 6. Valid webhook delivered 4 times concurrently -> processed ONCE, others duplicate
    evt_id = f"evt_idem_{uuid.uuid4().hex}"
    valid_raw, valid_hdr = make_webhook_request(oid, 42.50, event_id=evt_id)
    results = await asyncio.gather(
        *[client.post("/api/payments/webhook", content=valid_raw, headers=valid_hdr) for _ in range(4)]
    )
    assert all(r.status_code == 200 for r in results)
    statuses = [r.json()["status"] for r in results]
    assert statuses.count("processed") == 1
    assert statuses.count("duplicate") == 3

    # Order payment_status is now SUCCEEDED
    got = await client.get(f"/api/orders/{oid}", headers={"Authorization": f"Bearer {cust['token']}"})
    assert got.status_code == 200
    assert got.json()["payment_status"] == "SUCCEEDED"
