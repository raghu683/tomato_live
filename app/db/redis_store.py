import json
import time
from typing import Any

import redis.asyncio as aioredis

from app.core.config import get_settings
from app.core.geo import zone_key

RIDERS_GEO_KEY = "riders:geo"
RIDERS_HEARTBEAT_KEY = "riders:heartbeat"
RIDER_META_PREFIX = "rider:meta:"
DISPATCH_QUEUE_KEY = "dispatch:queue"
DISPATCH_RETRY_ZSET = "dispatch:retry"
ORDER_TRACK_CHANNEL_PREFIX = "order:track:"
SURGE_READY_ZSET_PREFIX = "surge:ready:"


def create_redis_client() -> aioredis.Redis:
    settings = get_settings()
    return aioredis.from_url(
        settings.redis_url,
        decode_responses=True,
        max_connections=100,
    )


class RedisStore:
    """High-throughput Redis layer for GEO rider locations, offline detection, dispatch queue, pub/sub, and surge."""

    def __init__(self, client: aioredis.Redis) -> None:
        self.client = client

    # --- Rider Location & Presence (hot path: single pipelined round-trip, never hits Postgres) ---

    async def update_rider_location(
        self,
        rider_id: str,
        lat: float,
        lng: float,
        heading: float | None = None,
        speed_mps: float | None = None,
        capacity: int | None = None,
        active_orders: int | None = None,
        now_ts: float | None = None,
    ) -> float:
        ts = time.time() if now_ts is None else now_ts
        meta_key = f"{RIDER_META_PREFIX}{rider_id}"
        mapping: dict[str, Any] = {
            "lat": lat,
            "lng": lng,
            "updated_at": ts,
            "online": 1,
        }
        if heading is not None:
            mapping["heading"] = heading
        if speed_mps is not None:
            mapping["speed_mps"] = speed_mps
        if capacity is not None:
            mapping["capacity"] = capacity
        if active_orders is not None:
            mapping["active_orders"] = active_orders

        async with self.client.pipeline(transaction=False) as pipe:
            pipe.geoadd(RIDERS_GEO_KEY, (lng, lat, rider_id))
            pipe.zadd(RIDERS_HEARTBEAT_KEY, {rider_id: ts})
            pipe.hset(meta_key, mapping=mapping)
            pipe.expire(meta_key, 3600)
            await pipe.execute()
        return ts

    async def set_rider_load(self, rider_id: str, active_orders: int, capacity: int) -> None:
        meta_key = f"{RIDER_META_PREFIX}{rider_id}"
        async with self.client.pipeline(transaction=False) as pipe:
            pipe.hset(meta_key, mapping={"active_orders": active_orders, "capacity": capacity})
            pipe.expire(meta_key, 3600)
            await pipe.execute()

    async def get_rider_location(
        self, rider_id: str, offline_after_seconds: int | None = None
    ) -> dict[str, Any] | None:
        settings = get_settings()
        ttl = offline_after_seconds if offline_after_seconds is not None else settings.rider_offline_after_seconds
        meta_key = f"{RIDER_META_PREFIX}{rider_id}"
        meta, heartbeat = await self.client.hgetall(meta_key), await self.client.zscore(
            RIDERS_HEARTBEAT_KEY, rider_id
        )
        if not meta or "lat" not in meta or "lng" not in meta:
            return None
        now = time.time()
        last_seen = float(heartbeat) if heartbeat is not None else float(meta.get("updated_at", 0))
        age = max(0.0, now - last_seen)
        is_online = age <= ttl
        return {
            "rider_id": rider_id,
            "lat": float(meta["lat"]),
            "lng": float(meta["lng"]),
            "heading": float(meta["heading"]) if "heading" in meta else None,
            "speed_mps": float(meta["speed_mps"]) if "speed_mps" in meta else None,
            "updated_at": last_seen,
            "age_seconds": round(age, 2),
            "online": is_online,
            "capacity": int(meta["capacity"]) if "capacity" in meta else None,
            "active_orders": int(meta["active_orders"]) if "active_orders" in meta else None,
        }

    async def find_nearby_riders(
        self,
        lat: float,
        lng: float,
        radius_km: float,
        count: int = 50,
        offline_after_seconds: int | None = None,
    ) -> list[dict[str, Any]]:
        """Query Redis GEO sorted ascending by distance, filtering out riders silent > 60s."""
        settings = get_settings()
        ttl = offline_after_seconds if offline_after_seconds is not None else settings.rider_offline_after_seconds
        cutoff = time.time() - ttl

        results = await self.client.geosearch(
            RIDERS_GEO_KEY,
            longitude=lng,
            latitude=lat,
            radius=radius_km,
            unit="km",
            withdist=True,
            withcoord=True,
            sort="ASC",
            count=count,
        )
        if not results:
            return []

        rider_ids = [item[0] for item in results]
        async with self.client.pipeline(transaction=False) as pipe:
            for rid in rider_ids:
                pipe.zscore(RIDERS_HEARTBEAT_KEY, rid)
            scores = await pipe.execute()

        nearby: list[dict[str, Any]] = []
        stale_ids: list[str] = []
        for item, hb in zip(results, scores):
            rid, dist_km, coords = item[0], float(item[1]), item[2]
            if hb is None or float(hb) < cutoff:
                stale_ids.append(rid)
                continue
            nearby.append(
                {
                    "rider_id": rid,
                    "distance_km": round(dist_km, 4),
                    "lng": float(coords[0]),
                    "lat": float(coords[1]),
                    "last_seen_ts": float(hb),
                }
            )

        if stale_ids:
            async with self.client.pipeline(transaction=False) as pipe:
                pipe.zrem(RIDERS_GEO_KEY, *stale_ids)
                pipe.zrem(RIDERS_HEARTBEAT_KEY, *stale_ids)
                for rid in stale_ids:
                    pipe.hset(f"{RIDER_META_PREFIX}{rid}", "online", 0)
                await pipe.execute()

        return nearby

    async def sweep_offline_riders(self, offline_after_seconds: int | None = None) -> list[str]:
        """Remove riders silent longer than threshold (60s) from GEO index."""
        settings = get_settings()
        ttl = offline_after_seconds if offline_after_seconds is not None else settings.rider_offline_after_seconds
        cutoff = time.time() - ttl
        stale_ids = await self.client.zrangebyscore(RIDERS_HEARTBEAT_KEY, "-inf", cutoff)
        if not stale_ids:
            return []
        async with self.client.pipeline(transaction=False) as pipe:
            pipe.zrem(RIDERS_GEO_KEY, *stale_ids)
            pipe.zrem(RIDERS_HEARTBEAT_KEY, *stale_ids)
            for rid in stale_ids:
                pipe.hset(f"{RIDER_META_PREFIX}{rid}", "online", 0)
            await pipe.execute()
        return list(stale_ids)

    # --- Dispatch Queue (strictly async queue-driven, never inside HTTP handler) ---

    async def enqueue_dispatch(self, order_id: str, reason: str = "order_ready") -> None:
        payload = json.dumps({"order_id": order_id, "reason": reason, "enqueued_at": time.time()})
        await self.client.rpush(DISPATCH_QUEUE_KEY, payload)

    async def schedule_dispatch_retry(self, order_id: str, delay_seconds: float, reason: str = "retry") -> None:
        due_at = time.time() + max(0.2, delay_seconds)
        payload = json.dumps({"order_id": order_id, "reason": reason})
        await self.client.zadd(DISPATCH_RETRY_ZSET, {payload: due_at})

    async def promote_due_retries(self) -> int:
        now = time.time()
        due = await self.client.zrangebyscore(DISPATCH_RETRY_ZSET, "-inf", now, start=0, num=200)
        if not due:
            return 0
        moved = 0
        for raw in due:
            removed = await self.client.zrem(DISPATCH_RETRY_ZSET, raw)
            if removed:
                await self.client.rpush(DISPATCH_QUEUE_KEY, raw)
                moved += 1
        return moved

    async def pop_dispatch_job(self, timeout_seconds: int = 1) -> dict[str, Any] | None:
        if timeout_seconds <= 0:
            raw = await self.client.lpop(DISPATCH_QUEUE_KEY)
            if not raw:
                return None
        else:
            item = await self.client.blpop(DISPATCH_QUEUE_KEY, timeout=timeout_seconds)
            if not item:
                return None
            _, raw = item
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            return None

    async def queue_depth(self) -> int:
        return int(await self.client.llen(DISPATCH_QUEUE_KEY))

    # --- Realtime Order Tracking Pub/Sub ---

    async def publish_order_event(self, order_id: str, event_type: str, data: dict[str, Any]) -> None:
        channel = f"{ORDER_TRACK_CHANNEL_PREFIX}{order_id}"
        message = json.dumps(
            {
                "event": event_type,
                "order_id": order_id,
                "timestamp": time.time(),
                "data": data,
            }
        )
        await self.client.publish(channel, message)

    # --- Bonus: Surge Tracking ---

    async def record_zone_demand(self, lat: float, lng: float, order_id: str) -> None:
        zk = f"{SURGE_READY_ZSET_PREFIX}{zone_key(lat, lng)}"
        now = time.time()
        async with self.client.pipeline(transaction=False) as pipe:
            pipe.zadd(zk, {order_id: now})
            pipe.zremrangebyscore(zk, "-inf", now - 600)
            pipe.expire(zk, 900)
            await pipe.execute()

    async def clear_zone_demand(self, lat: float, lng: float, order_id: str) -> None:
        zk = f"{SURGE_READY_ZSET_PREFIX}{zone_key(lat, lng)}"
        await self.client.zrem(zk, order_id)

    async def get_zone_demand(self, lat: float, lng: float) -> int:
        zk = f"{SURGE_READY_ZSET_PREFIX}{zone_key(lat, lng)}"
        now = time.time()
        await self.client.zremrangebyscore(zk, "-inf", now - 600)
        return int(await self.client.zcard(zk))

    async def compute_surge_multiplier(self, lat: float, lng: float, radius_km: float = 5.0) -> dict[str, Any]:
        zk_name = zone_key(lat, lng)
        demand = await self.get_zone_demand(lat, lng)
        online_nearby = await self.find_nearby_riders(lat, lng, radius_km=radius_km, count=200)
        supply = len(online_nearby)

        if supply == 0:
            ratio = float(demand) if demand > 0 else 0.0
        else:
            ratio = demand / supply

        if demand == 0:
            multiplier = 1.0
        elif ratio >= 2.0:
            multiplier = 2.0
        elif ratio >= 1.5:
            multiplier = 1.75
        elif ratio >= 1.0:
            multiplier = 1.5
        elif ratio >= 0.6:
            multiplier = 1.25
        else:
            multiplier = 1.0

        return {
            "zone": zk_name,
            "demand_ready_orders": demand,
            "online_riders_nearby": supply,
            "demand_supply_ratio": round(ratio, 2),
            "surge_multiplier": multiplier,
        }
