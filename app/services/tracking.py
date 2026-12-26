from typing import Any

from app.core.config import get_settings
from app.core.geo import compute_order_eta_seconds
from app.db.models import Order
from app.db.redis_store import RedisStore


async def build_tracking_snapshot(
    order: Order,
    redis_store: RedisStore,
) -> dict[str, Any]:
    """Assemble live order tracking snapshot with rider location and dynamically computed ETA."""
    settings = get_settings()
    rider_loc: dict[str, Any] | None = None
    rider_lat: float | None = None
    rider_lng: float | None = None

    if order.rider_id is not None:
        rider_loc = await redis_store.get_rider_location(str(order.rider_id))
        if rider_loc and rider_loc.get("online"):
            rider_lat = rider_loc["lat"]
            rider_lng = rider_loc["lng"]
        elif rider_loc:
            # Keep last known coordinates flagged offline for transparency
            rider_lat = rider_loc["lat"]
            rider_lng = rider_loc["lng"]

    eta_seconds = compute_order_eta_seconds(
        order_status=order.status,
        pickup_lat=order.pickup_lat,
        pickup_lng=order.pickup_lng,
        dropoff_lat=order.dropoff_lat,
        dropoff_lng=order.dropoff_lng,
        rider_lat=rider_lat,
        rider_lng=rider_lng,
        default_speed_kmh=settings.default_rider_speed_kmh,
        prep_buffer_seconds=order.prep_time_minutes * 60,
    )

    return {
        "order_id": str(order.id),
        "status": order.status,
        "payment_status": order.payment_status,
        "rider_id": str(order.rider_id) if order.rider_id else None,
        "rider_location": (
            {
                "lat": rider_loc["lat"],
                "lng": rider_loc["lng"],
                "heading": rider_loc.get("heading"),
                "speed_mps": rider_loc.get("speed_mps"),
                "online": rider_loc.get("online", False),
                "updated_at": rider_loc.get("updated_at"),
                "age_seconds": rider_loc.get("age_seconds"),
            }
            if rider_loc
            else None
        ),
        "pickup": {"lat": order.pickup_lat, "lng": order.pickup_lng},
        "dropoff": {"lat": order.dropoff_lat, "lng": order.dropoff_lng},
        "eta_seconds": eta_seconds,
        "surge_multiplier": order.surge_multiplier,
        "is_batched": order.is_batched,
    }


async def publish_status_update(
    order: Order,
    redis_store: RedisStore,
    event_type: str = "status_changed",
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    snapshot = await build_tracking_snapshot(order, redis_store)
    if extra:
        snapshot.update(extra)
    await redis_store.publish_order_event(str(order.id), event_type, snapshot)
    return snapshot


async def publish_rider_location_for_orders(
    rider_id: str,
    lat: float,
    lng: float,
    heading: float | None,
    speed_mps: float | None,
    active_orders: list[Order],
    redis_store: RedisStore,
    ts: float,
) -> int:
    """Publish live rider coordinates + recomputed ETA to every active order tracking channel."""
    settings = get_settings()
    published = 0
    for order in active_orders:
        eta_seconds = compute_order_eta_seconds(
            order_status=order.status,
            pickup_lat=order.pickup_lat,
            pickup_lng=order.pickup_lng,
            dropoff_lat=order.dropoff_lat,
            dropoff_lng=order.dropoff_lng,
            rider_lat=lat,
            rider_lng=lng,
            default_speed_kmh=settings.default_rider_speed_kmh,
            prep_buffer_seconds=order.prep_time_minutes * 60,
        )
        await redis_store.publish_order_event(
            str(order.id),
            "rider_location",
            {
                "order_id": str(order.id),
                "status": order.status,
                "rider_id": rider_id,
                "rider_location": {
                    "lat": lat,
                    "lng": lng,
                    "heading": heading,
                    "speed_mps": speed_mps,
                    "online": True,
                    "updated_at": ts,
                    "age_seconds": 0.0,
                },
                "eta_seconds": eta_seconds,
            },
        )
        published += 1
    return published
