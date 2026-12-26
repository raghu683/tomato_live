import uuid
from typing import Any

from fastapi import APIRouter, Depends
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import AuthActor, get_current_actor, get_redis_store
from app.api.schemas import OfferItem, RiderLocationRequest, RiderOffersResponse
from app.core.errors import AppError
from app.db.models import DispatchOffer, OfferStatus, Order, OrderStatus, Rider, UserRole
from app.db.redis_store import RedisStore
from app.db.session import get_db
from app.services.dispatch import accept_offer, reject_offer
from app.services.tracking import publish_rider_location_for_orders

router = APIRouter(prefix="/api/riders", tags=["Riders"])


def _authorize_rider_access(rider_id: uuid.UUID, actor: AuthActor) -> None:
    if actor.role == UserRole.ADMIN.value:
        return
    if actor.role == UserRole.RIDER.value and actor.rider_id == rider_id:
        return
    raise AppError(403, "FORBIDDEN", "You are not authorized to act as this rider")


@router.post("/{rider_id}/location")
async def update_rider_location(
    rider_id: uuid.UUID,
    payload: RiderLocationRequest,
    actor: AuthActor = Depends(get_current_actor),
    session: AsyncSession = Depends(get_db),
    redis_store: RedisStore = Depends(get_redis_store),
) -> dict[str, Any]:
    """Ingest high-frequency rider GPS ping (every ~5s) into Redis GEO + heartbeat.

    Hot path avoids Postgres writes entirely; only broadcasts ETA updates for active orders.
    """
    _authorize_rider_access(rider_id, actor)

    ts = await redis_store.update_rider_location(
        rider_id=str(rider_id),
        lat=payload.lat,
        lng=payload.lng,
        heading=payload.heading,
        speed_mps=payload.speed_mps,
    )

    # Only query active orders if cached metadata indicates this rider is currently carrying an order
    meta = await redis_store.client.hgetall(f"rider:meta:{rider_id}")
    published_orders = 0
    if int(meta.get("active_orders", 0) or 0) > 0:
        res = await session.execute(
            select(Order).where(
                Order.rider_id == rider_id,
                Order.status.in_([OrderStatus.READY.value, OrderStatus.PICKED_UP.value]),
            )
        )
        active_orders = list(res.scalars().all())
        if active_orders:
            published_orders = await publish_rider_location_for_orders(
                rider_id=str(rider_id),
                lat=payload.lat,
                lng=payload.lng,
                heading=payload.heading,
                speed_mps=payload.speed_mps,
                active_orders=active_orders,
                redis_store=redis_store,
                ts=ts,
            )

    return {
        "rider_id": str(rider_id),
        "lat": payload.lat,
        "lng": payload.lng,
        "updated_at": ts,
        "online": True,
        "tracking_events_published": published_orders,
    }


@router.get("/{rider_id}/offers", response_model=RiderOffersResponse)
async def get_rider_offers(
    rider_id: uuid.UUID,
    actor: AuthActor = Depends(get_current_actor),
    session: AsyncSession = Depends(get_db),
) -> RiderOffersResponse:
    """Return active (PENDING, non-expired) dispatch offers for this rider."""
    _authorize_rider_access(rider_id, actor)

    db_now = await session.scalar(select(func.now()))
    res = await session.execute(
        select(DispatchOffer)
        .where(
            DispatchOffer.rider_id == rider_id,
            DispatchOffer.status == OfferStatus.PENDING.value,
            DispatchOffer.expires_at > db_now,
        )
        .order_by(DispatchOffer.created_at.asc())
    )
    offers = [
        OfferItem(
            offer_id=o.id,
            order_id=o.order_id,
            status=o.status,
            attempt=o.attempt,
            distance_km=o.distance_km,
            surge_multiplier=o.surge_multiplier,
            is_batched=o.is_batched,
            expires_at=o.expires_at,
        )
        for o in res.scalars().all()
    ]
    return RiderOffersResponse(offers=offers)


@router.post("/{rider_id}/offers/{offer_id}/accept")
async def accept_rider_offer(
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
    actor: AuthActor = Depends(get_current_actor),
    session: AsyncSession = Depends(get_db),
    redis_store: RedisStore = Depends(get_redis_store),
) -> dict[str, Any]:
    """Atomically accept a dispatch offer within 30s timeout."""
    _authorize_rider_access(rider_id, actor)
    return await accept_offer(rider_id, offer_id, session, redis_store)


@router.post("/{rider_id}/offers/{offer_id}/reject")
async def reject_rider_offer(
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
    actor: AuthActor = Depends(get_current_actor),
    session: AsyncSession = Depends(get_db),
    redis_store: RedisStore = Depends(get_redis_store),
) -> dict[str, Any]:
    """Reject a dispatch offer so the worker immediately offers to the next nearest rider."""
    _authorize_rider_access(rider_id, actor)
    return await reject_offer(rider_id, offer_id, session, redis_store)


@router.get("/{rider_id}")
async def get_rider_status(
    rider_id: uuid.UUID,
    actor: AuthActor = Depends(get_current_actor),
    session: AsyncSession = Depends(get_db),
    redis_store: RedisStore = Depends(get_redis_store),
) -> dict[str, Any]:
    _authorize_rider_access(rider_id, actor)
    rider = await session.scalar(select(Rider).where(Rider.id == rider_id))
    if rider is None:
        raise AppError(404, "RIDER_NOT_FOUND", f"Rider {rider_id} not found")
    loc = await redis_store.get_rider_location(str(rider.id))
    return {
        "id": str(rider.id),
        "name": rider.name,
        "capacity": rider.capacity,
        "active_orders": rider.active_orders,
        "online": bool(loc and loc["online"]),
        "location": loc,
    }
