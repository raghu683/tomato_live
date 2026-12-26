from collections import Counter
from typing import Any

from fastapi import APIRouter, Depends, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import AuthActor, get_current_actor, get_redis_store, require_roles
from app.api.schemas import SupportAskRequest
from app.db.models import Order, OrderStatus, UserRole
from app.db.redis_store import RedisStore
from app.db.session import get_db
from app.services.support import (
    answer_support_question,
    tool_classify_delay_reason,
    tool_get_dispatch_history,
    tool_get_rider_live_location,
)

router = APIRouter(tags=["AI Support & Ops"])


@router.post("/api/support/ask")
async def support_ask(
    payload: SupportAskRequest,
    actor: AuthActor = Depends(get_current_actor),
    session: AsyncSession = Depends(get_db),
    redis_store: RedisStore = Depends(get_redis_store),
) -> dict[str, Any]:
    """Answer order status and delay questions using live tool calls (never invents a status)."""
    return await answer_support_question(
        question=payload.question,
        order_id=payload.order_id,
        actor_id=str(actor.user_id),
        actor_role=actor.role,
        session=session,
        redis_store=redis_store,
    )


@router.get("/api/ops/delays")
async def ops_delay_summary(
    actor: AuthActor = Depends(require_roles(UserRole.ADMIN)),
    session: AsyncSession = Depends(get_db),
    redis_store: RedisStore = Depends(get_redis_store),
) -> dict[str, Any]:
    """Classify delay reasons across all active (non-terminal) orders for operations."""
    res = await session.execute(
        select(Order).where(
            Order.status.notin_([OrderStatus.DELIVERED.value, OrderStatus.CANCELLED.value])
        )
    )
    active_orders = list(res.scalars().all())
    counts: Counter[str] = Counter()
    items: list[dict[str, Any]] = []

    for order in active_orders:
        dispatch_info = await tool_get_dispatch_history(order.id, session)
        order_details = {
            "status": order.status,
            "pickup": {"lat": order.pickup_lat, "lng": order.pickup_lng},
            "dropoff": {"lat": order.dropoff_lat, "lng": order.dropoff_lng},
            "prep_time_minutes": order.prep_time_minutes,
        }
        rider_info = await tool_get_rider_live_location(
            str(order.rider_id) if order.rider_id else None, order_details, redis_store
        )
        classification = tool_classify_delay_reason(order, dispatch_info, rider_info)
        counts[classification["category"]] += 1
        items.append(
            {
                "order_id": str(order.id),
                "status": order.status,
                "rider_id": str(order.rider_id) if order.rider_id else None,
                "classification": classification,
            }
        )

    return {
        "total_active_orders": len(active_orders),
        "reason_counts": dict(counts),
        "orders": items,
    }


@router.get("/api/ops/surge")
async def ops_surge_status(
    lat: float = Query(..., ge=-90, le=90),
    lng: float = Query(..., ge=-180, le=180),
    radius_km: float = Query(default=5.0, gt=0, le=50),
    redis_store: RedisStore = Depends(get_redis_store),
) -> dict[str, Any]:
    """Inspect real-time surge demand/supply ratio and multiplier for a coordinate zone."""
    return await redis_store.compute_surge_multiplier(lat=lat, lng=lng, radius_km=radius_km)
