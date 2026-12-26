#!/usr/bin/env python3
"""Tomato Live load & concurrency simulator (G2).

Creates N moving riders (pinging every 5s) and M orders across restaurants/customers,
signs payment webhooks with HMAC-SHA256, marks orders READY, polls/accepts offers
concurrently, completes pickup -> delivery to recycle rider capacity, and verifies:
  - ZERO double assignments (every order assigned to at most 1 rider)
  - ZERO capacity violations (no rider exceeds capacity at any time)
  - Assignment latency percentiles (p50 / p95 / p99)

Usage:
  python scripts/simulate.py --url http://127.0.0.1:8000 --riders 100 --orders 200
  python scripts/simulate.py --url http://127.0.0.1:8000 --riders 100 --orders 300 --duration 120
"""

import argparse
import asyncio
import hashlib
import hmac
import json
import random
import statistics
import time
import uuid
from collections import Counter

import httpx


def sign_webhook(secret: str, raw_body: bytes) -> str:
    ts = int(time.time())
    sig = hmac.new(secret.encode(), f"{ts}.".encode() + raw_body, hashlib.sha256).hexdigest()
    return f"t={ts},v1={sig}"


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, int(round((pct / 100.0) * (len(ordered) - 1))))
    return ordered[idx]


async def run_simulation(
    base_url: str,
    num_riders: int,
    num_orders: int,
    num_restaurants: int,
    num_customers: int,
    rider_capacity: int,
    webhook_secret: str,
    duration_seconds: float,
    ping_interval: float,
    center_lat: float,
    center_lng: float,
) -> int:
    limits = httpx.Limits(max_connections=120, max_keepalive_connections=60)
    async with httpx.AsyncClient(base_url=base_url, timeout=30.0, limits=limits) as client:
        print(
            f"[sim] Provisioning {num_riders} riders (cap={rider_capacity}), "
            f"{num_restaurants} restaurants, {num_customers} customers near ({center_lat}, {center_lng})..."
        )
        resp = await client.post(
            "/api/eval/actors",
            json={
                "riders": num_riders,
                "restaurants": num_restaurants,
                "customers": num_customers,
                "near": {"lat": center_lat, "lng": center_lng},
                "rider_capacity": rider_capacity,
            },
        )
        resp.raise_for_status()
        actors = resp.json()
        riders = actors["riders"]
        restaurants = actors["restaurants"]
        customers = actors["customers"]

        # Track simulation state & invariants
        stop_event = asyncio.Event()
        rider_positions = {
            r["id"]: [
                center_lat + random.uniform(-0.01, 0.01),
                center_lng + random.uniform(-0.01, 0.01),
            ]
            for r in riders
        }
        order_assigned_to: dict[str, set[str]] = {}
        rider_active_count: Counter[str] = Counter()
        rider_max_seen: Counter[str] = Counter()
        order_ready_ts: dict[str, float] = {}
        assign_latencies_ms: list[float] = []
        completed_orders = 0
        double_assignments = 0
        capacity_violations = 0
        errors: Counter[str] = Counter()
        lock = asyncio.Lock()

        rider_tokens = {r["id"]: r["token"] for r in riders}
        rest_tokens = {r["id"]: r["token"] for r in restaurants}
        cust_tokens = {c["id"]: c["token"] for c in customers}

        order_meta: dict[str, dict] = {}
        delivered_set: set[str] = set()

        async def rider_loop(rider: dict):
            rid = rider["id"]
            headers = {"Authorization": f"Bearer {rider['token']}"}
            last_ping = 0.0
            while not stop_event.is_set():
                now = time.monotonic()
                if now - last_ping >= ping_interval:
                    pos = rider_positions[rid]
                    pos[0] += random.uniform(-0.0005, 0.0005)
                    pos[1] += random.uniform(-0.0005, 0.0005)
                    try:
                        await client.post(
                            f"/api/riders/{rid}/location",
                            headers=headers,
                            json={
                                "lat": round(pos[0], 6),
                                "lng": round(pos[1], 6),
                                "speed_mps": round(random.uniform(4.0, 9.0), 2),
                            },
                        )
                    except Exception:
                        errors["location_ping"] += 1
                    last_ping = now

                try:
                    offer_resp = await client.get(f"/api/riders/{rid}/offers", headers=headers)
                    if offer_resp.status_code == 200:
                        offers = offer_resp.json().get("offers", [])
                        for offer in offers:
                            oid = offer["order_id"]
                            offer_id = offer["offer_id"]
                            acc = await client.post(
                                f"/api/riders/{rid}/offers/{offer_id}/accept",
                                headers=headers,
                            )
                            if acc.status_code == 200:
                                acc_data = acc.json()
                                async with lock:
                                    owners = order_assigned_to.setdefault(oid, set())
                                    owners.add(rid)
                                    if len(owners) > 1:
                                        nonlocal double_assignments
                                        double_assignments += 1
                                    rider_active_count[rid] += 1
                                    if rider_active_count[rid] > rider_max_seen[rid]:
                                        rider_max_seen[rid] = rider_active_count[rid]
                                    if rider_active_count[rid] > rider_capacity or acc_data.get("rider_active_orders", 0) > rider_capacity:
                                        nonlocal capacity_violations
                                        capacity_violations += 1
                                    if oid in order_ready_ts:
                                        assign_latencies_ms.append(
                                            (time.monotonic() - order_ready_ts[oid]) * 1000.0
                                        )

                                # Simulate fast pickup + delivery so capacity recycles cleanly
                                await asyncio.sleep(random.uniform(0.15, 0.45))
                                p_resp = await client.post(
                                    f"/api/orders/{oid}/status",
                                    headers=headers,
                                    json={"status": "PICKED_UP"},
                                )
                                if p_resp.status_code == 200:
                                    await asyncio.sleep(random.uniform(0.2, 0.6))
                                    d_resp = await client.post(
                                        f"/api/orders/{oid}/status",
                                        headers=headers,
                                        json={"status": "DELIVERED"},
                                    )
                                    if d_resp.status_code == 200:
                                        async with lock:
                                            rider_active_count[rid] = max(0, rider_active_count[rid] - 1)
                                            delivered_set.add(oid)
                                            nonlocal completed_orders
                                            completed_orders += 1
                                    else:
                                        errors[f"deliver_{d_resp.status_code}"] += 1
                                else:
                                    errors[f"pickup_{p_resp.status_code}"] += 1
                            elif acc.status_code != 409:
                                errors[f"accept_{acc.status_code}"] += 1
                except Exception:
                    errors["offer_poll"] += 1

                await asyncio.sleep(random.uniform(0.15, 0.35))

        async def submit_order(idx: int):
            rest = restaurants[idx % len(restaurants)]
            cust = customers[idx % len(customers)]
            idem_key = f"sim-{uuid.uuid4().hex}"
            total = round(random.uniform(12.0, 55.0), 2)
            try:
                cr = await client.post(
                    "/api/orders",
                    headers={
                        "Authorization": f"Bearer {cust['token']}",
                        "Idempotency-Key": idem_key,
                    },
                    json={
                        "restaurant_id": rest["id"],
                        "items": [{"name": f"Dish {idx % 12}", "quantity": 1, "price": total}],
                        "dropoff_lat": center_lat + random.uniform(-0.015, 0.015),
                        "dropoff_lng": center_lng + random.uniform(-0.015, 0.015),
                    },
                )
                if cr.status_code != 201:
                    errors[f"create_{cr.status_code}"] += 1
                    return
                order = cr.json()
                oid = order["id"]
                order_meta[oid] = {"restaurant_id": rest["id"], "customer_id": cust["id"]}

                # Signed payment webhook
                wh_payload = json.dumps(
                    {
                        "id": f"evt_sim_{uuid.uuid4().hex}",
                        "type": "payment.succeeded",
                        "data": {"order_id": oid, "amount": order["total"]},
                    }
                ).encode()
                wh_resp = await client.post(
                    "/api/payments/webhook",
                    content=wh_payload,
                    headers={
                        "Content-Type": "application/json",
                        "X-Signature": sign_webhook(webhook_secret, wh_payload),
                    },
                )
                if wh_resp.status_code != 200:
                    errors[f"webhook_{wh_resp.status_code}"] += 1
                    return

                # Restaurant ACCEPT -> READY (triggers async queue dispatch)
                rh = {"Authorization": f"Bearer {rest['token']}"}
                ar = await client.post(f"/api/orders/{oid}/status", headers=rh, json={"status": "ACCEPTED"})
                if ar.status_code != 200:
                    errors[f"accept_order_{ar.status_code}"] += 1
                    return
                async with lock:
                    order_ready_ts[oid] = time.monotonic()
                rr = await client.post(f"/api/orders/{oid}/status", headers=rh, json={"status": "READY"})
                if rr.status_code != 200:
                    errors[f"ready_{rr.status_code}"] += 1
            except Exception:
                errors["submit_exception"] += 1

        start_time = time.monotonic()
        rider_tasks = [asyncio.create_task(rider_loop(r)) for r in riders]

        # Pace order submissions smoothly across duration (or fast burst if duration is small)
        delay_between = duration_seconds / max(1, num_orders) if duration_seconds > 0 else 0.0
        order_tasks: list[asyncio.Task] = []
        sem = asyncio.Semaphore(25)

        async def bounded_submit(i: int):
            async with sem:
                await submit_order(i)

        print(f"[sim] Submitting {num_orders} orders (pacing={delay_between:.3f}s)...")
        for i in range(num_orders):
            order_tasks.append(asyncio.create_task(bounded_submit(i)))
            if delay_between > 0:
                await asyncio.sleep(delay_between)

        await asyncio.gather(*order_tasks)

        # Wait up to 30s for remaining READY orders to be delivered
        drain_deadline = time.monotonic() + 30.0
        while time.monotonic() < drain_deadline:
            async with lock:
                done = completed_orders
            if done >= len(order_ready_ts):
                break
            await asyncio.sleep(0.3)

        stop_event.set()
        await asyncio.gather(*rider_tasks, return_exceptions=True)
        elapsed = time.monotonic() - start_time

        print("\n=== Tomato Live Simulation Summary ===")
        print(f"Elapsed:              {elapsed:.2f}s")
        print(f"Riders:               {num_riders} (capacity={rider_capacity})")
        print(f"Orders submitted:     {num_orders}")
        print(f"Orders marked READY:  {len(order_ready_ts)}")
        print(f"Orders assigned:      {len(order_assigned_to)}")
        print(f"Orders delivered:     {completed_orders}")
        print(f"Double assignments:   {double_assignments}")
        print(f"Capacity violations:  {capacity_violations}")
        print(f"Max load on a rider:  {max(rider_max_seen.values(), default=0)}")
        if assign_latencies_ms:
            print(
                f"Dispatch->Accept ms:  p50={percentile(assign_latencies_ms, 50):.1f}ms, "
                f"p95={percentile(assign_latencies_ms, 95):.1f}ms, "
                f"p99={percentile(assign_latencies_ms, 99):.1f}ms, "
                f"avg={statistics.mean(assign_latencies_ms):.1f}ms"
            )
        if errors:
            print(f"Errors:               {dict(errors)}")
        else:
            print("Errors:               none")

        if double_assignments > 0 or capacity_violations > 0:
            print("RESULT: FAIL (invariant violation detected!)")
            return 1
        print("RESULT: PASS (zero double assignments, zero capacity violations)")
        return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Tomato Live load & dispatch race simulator")
    parser.add_argument("--url", default="http://127.0.0.1:8000", help="Base API URL")
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--restaurants", type=int, default=15)
    parser.add_argument("--customers", type=int, default=50)
    parser.add_argument("--capacity", type=int, default=2)
    parser.add_argument("--webhook-secret", default="whsec_aiopen_r2_test")
    parser.add_argument("--duration", type=float, default=15.0, help="Seconds over which to pace orders")
    parser.add_argument("--ping-interval", type=float, default=5.0)
    parser.add_argument("--lat", type=float, default=12.9716)
    parser.add_argument("--lng", type=float, default=77.5946)
    args = parser.parse_args()

    return asyncio.run(
        run_simulation(
            base_url=args.url,
            num_riders=args.riders,
            num_orders=args.orders,
            num_restaurants=args.restaurants,
            num_customers=args.customers,
            rider_capacity=args.capacity,
            webhook_secret=args.webhook_secret,
            duration_seconds=args.duration,
            ping_interval=args.ping_interval,
            center_lat=args.lat,
            center_lng=args.lng,
        )
    )


if __name__ == "__main__":
    raise SystemExit(main())
