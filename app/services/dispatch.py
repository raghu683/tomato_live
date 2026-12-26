import uuid
from datetime import timedelta
from typing import Any

from sqlalchemy import func, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.errors import AppError
from app.core.geo import is_batch_compatible
from app.db.models import (
    DispatchOffer,
    OfferStatus,
    Order,
    OrderAssignment,
    OrderStatus,
    Rider,
)
from app.db.redis_store import RedisStore
from app.services.tracking import publish_status_update


async def _db_now(session: AsyncSession):
    return await session.scalar(select(func.now()))


async def create_offer_for_order(
    order_id: uuid.UUID,
    session: AsyncSession,
    redis_store: RedisStore,
) -> DispatchOffer | None:
    """Select the nearest eligible online rider and create a single PENDING offer.

    Called exclusively by the async queue-driven dispatch worker.
    Safe under concurrent workers via partial unique index uq_active_pending_offer_per_order.
    """
    settings = get_settings()

    order = await session.scalar(select(Order).where(Order.id == order_id))
    if order is None or order.status != OrderStatus.READY.value or order.rider_id is not None:
        return None

    now = await _db_now(session)

    # Already has a live pending offer? Leave it alone.
    existing_pending = await session.scalar(
        select(DispatchOffer).where(
            DispatchOffer.order_id == order_id,
            DispatchOffer.status == OfferStatus.PENDING.value,
        )
    )
    if existing_pending is not None:
        if existing_pending.expires_at > now:
            return existing_pending
        # Stale pending offer: expire it first so partial index allows a new offer
        existing_pending.status = OfferStatus.EXPIRED.value
        existing_pending.responded_at = now
        await session.flush()

    # Query Redis GEO once for nearest online riders (silent > 60s automatically excluded)
    # Use expanded surge radius if demand is already elevated, then compute exact surge multiplier.
    zone_demand = await redis_store.get_zone_demand(order.pickup_lat, order.pickup_lng)
    initial_radius = (
        settings.dispatch_surge_radius_km
        if zone_demand >= 10
        else settings.dispatch_search_radius_km
    )
    nearby = await redis_store.find_nearby_riders(
        lat=order.pickup_lat,
        lng=order.pickup_lng,
        radius_km=initial_radius,
        count=100,
    )
    supply = len(nearby)
    ratio = (zone_demand / supply) if supply > 0 else (float(zone_demand) if zone_demand > 0 else 0.0)
    if zone_demand == 0:
        surge_multiplier = 1.0
    elif ratio >= 2.0:
        surge_multiplier = 2.0
    elif ratio >= 1.5:
        surge_multiplier = 1.75
    elif ratio >= 1.0:
        surge_multiplier = 1.5
    elif ratio >= 0.6:
        surge_multiplier = 1.25
    else:
        surge_multiplier = 1.0
    order.surge_multiplier = surge_multiplier

    # Expand search radius dynamically if surge kicked in and we initially searched narrow radius
    if surge_multiplier >= 1.5 and initial_radius < settings.dispatch_surge_radius_km:
        nearby = await redis_store.find_nearby_riders(
            lat=order.pickup_lat,
            lng=order.pickup_lng,
            radius_km=settings.dispatch_surge_radius_km,
            count=100,
        )

    # Riders already offered this order (expired/rejected) so we move to the next nearest rider
    prev_offers_result = await session.execute(
        select(DispatchOffer.rider_id, DispatchOffer.status).where(
            DispatchOffer.order_id == order_id
        )
    )
    prev_offers = prev_offers_result.all()
    attempt_num = len(prev_offers) + 1
    excluded_rider_ids = {str(r_id) for r_id, _ in prev_offers}

    if attempt_num > settings.dispatch_max_offers_per_order:
        # Allow a clean retry wave after exhausting candidates (handles high-demand bursts)
        excluded_rider_ids = set()

    if not nearby:
        await session.commit()
        await redis_store.schedule_dispatch_retry(
            str(order_id), settings.dispatch_retry_delay_seconds, reason="no_online_riders"
        )
        await redis_store.publish_order_event(
            str(order_id),
            "dispatch_waiting",
            {"order_id": str(order_id), "reason": "no_online_riders", "surge_multiplier": surge_multiplier},
        )
        return None

    candidate_uuids: list[uuid.UUID] = []
    distance_map: dict[uuid.UUID, float] = {}
    for entry in nearby:
        rid_str = entry["rider_id"]
        if rid_str in excluded_rider_ids:
            continue
        try:
            rid_uuid = uuid.UUID(rid_str)
        except ValueError:
            continue
        candidate_uuids.append(rid_uuid)
        distance_map[rid_uuid] = entry["distance_km"]

    if not candidate_uuids:
        # Reset exclusion if all nearby riders were already tried so we can retry smoothly
        await session.commit()
        await redis_store.schedule_dispatch_retry(
            str(order_id), settings.dispatch_retry_delay_seconds, reason="all_candidates_tried"
        )
        return None

    # Fetch rider capacity & current active orders from Postgres (source of truth)
    riders_result = await session.execute(
        select(Rider).where(Rider.id.in_(candidate_uuids))
    )
    riders_by_id = {r.id: r for r in riders_result.scalars().all()}

    # Count live pending offers per candidate so one rider isn't flooded beyond capacity
    pending_counts_result = await session.execute(
        select(DispatchOffer.rider_id, func.count(DispatchOffer.id))
        .where(
            DispatchOffer.rider_id.in_(candidate_uuids),
            DispatchOffer.status == OfferStatus.PENDING.value,
            DispatchOffer.expires_at > now,
        )
        .group_by(DispatchOffer.rider_id)
    )
    pending_counts = dict(pending_counts_result.all())

    # Fetch active orders for riders carrying 1 order (for bonus route batching)
    busy_rider_ids = [
        rid for rid, r in riders_by_id.items() if 0 < r.active_orders < r.capacity
    ]
    active_orders_by_rider: dict[uuid.UUID, list[Order]] = {}
    if busy_rider_ids:
        ao_res = await session.execute(
            select(Order).where(
                Order.rider_id.in_(busy_rider_ids),
                Order.status.in_([OrderStatus.READY.value, OrderStatus.PICKED_UP.value]),
            )
        )
        for ao in ao_res.scalars().all():
            if ao.rider_id is not None:
                active_orders_by_rider.setdefault(ao.rider_id, []).append(ao)

    # Score eligible riders:
    # Lower score wins. Prefer closer distance, idle riders, and high-capacity/compatible batch routes.
    scored_candidates: list[tuple[float, Rider, float, bool, uuid.UUID | None]] = []
    for rid in candidate_uuids:
        rider = riders_by_id.get(rid)
        if rider is None:
            continue
        in_flight = pending_counts.get(rid, 0)
        if rider.active_orders + in_flight >= rider.capacity:
            continue

        dist_km = distance_map[rid]
        is_batched = False
        batch_order_id: uuid.UUID | None = None
        score = dist_km

        if rider.active_orders > 0:
            active_list = active_orders_by_rider.get(rid, [])
            batch_ok = False
            best_detour = 999.0
            for existing in active_list:
                ok, detour = is_batch_compatible(
                    existing_pickup=(existing.pickup_lat, existing.pickup_lng),
                    existing_dropoff=(existing.dropoff_lat, existing.dropoff_lng),
                    new_pickup=(order.pickup_lat, order.pickup_lng),
                    new_dropoff=(order.dropoff_lat, order.dropoff_lng),
                    pickup_radius_km=settings.batch_pickup_radius_km,
                    max_detour_km=settings.batch_max_detour_km,
                )
                if ok and detour < best_detour:
                    batch_ok = True
                    best_detour = detour
                    batch_order_id = existing.id
            if batch_ok:
                is_batched = True
                # During surge, batching is rewarded so throughput climbs safely
                score = dist_km + (0.2 if surge_multiplier >= 1.5 else 0.6) + (best_detour * 0.25)
            else:
                # Avoid inefficient cross-city double-loading when better idle riders exist
                score = dist_km + 3.0
        elif surge_multiplier >= 1.5 and rider.capacity >= 2:
            # Slightly prefer multi-capacity riders during surge
            score = dist_km - 0.15

        scored_candidates.append((score, rider, dist_km, is_batched, batch_order_id))

    if not scored_candidates:
        await session.commit()
        await redis_store.schedule_dispatch_retry(
            str(order_id), settings.dispatch_retry_delay_seconds, reason="no_riders_with_capacity"
        )
        await redis_store.publish_order_event(
            str(order_id),
            "dispatch_waiting",
            {"order_id": str(order_id), "reason": "no_riders_with_capacity", "surge_multiplier": surge_multiplier},
        )
        return None

    scored_candidates.sort(key=lambda t: t[0])
    _, chosen_rider, chosen_dist, is_batched, batch_order_id = scored_candidates[0]

    expires_at = now + timedelta(seconds=settings.dispatch_offer_ttl_seconds)
    offer = DispatchOffer(
        order_id=order.id,
        rider_id=chosen_rider.id,
        status=OfferStatus.PENDING.value,
        attempt=attempt_num,
        distance_km=chosen_dist,
        surge_multiplier=surge_multiplier,
        is_batched=is_batched,
        batch_order_id=batch_order_id,
        expires_at=expires_at,
    )
    session.add(offer)

    try:
        await session.commit()
        await session.refresh(offer)
    except IntegrityError:
        # Another concurrent dispatch worker won the race to create the pending offer
        await session.rollback()
        return None

    await redis_store.publish_order_event(
        str(order.id),
        "offer_created",
        {
            "order_id": str(order.id),
            "offer_id": str(offer.id),
            "rider_id": str(chosen_rider.id),
            "attempt": attempt_num,
            "distance_km": chosen_dist,
            "surge_multiplier": surge_multiplier,
            "is_batched": is_batched,
            "expires_at": offer.expires_at.isoformat(),
        },
    )
    return offer


async def accept_offer(
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
    session: AsyncSession,
    redis_store: RedisStore,
) -> dict[str, Any]:
    """Atomically accept a dispatch offer with zero double assignment and zero over-capacity.

    Lock ordering (deadlock-free): orders -> riders -> dispatch_offers.
    Backed by DB constraints:
      - UNIQUE(order_id) on order_assignments
      - CHECK(active_orders <= capacity) on riders
      - WHERE rider_id IS NULL guard on orders update
    """
    # Step 1: Non-locking lookup to discover order_id
    offer_meta = await session.execute(
        select(DispatchOffer.order_id, DispatchOffer.rider_id).where(
            DispatchOffer.id == offer_id,
            DispatchOffer.rider_id == rider_id,
        )
    )
    row = offer_meta.first()
    if row is None:
        raise AppError(404, "OFFER_NOT_FOUND", "Dispatch offer not found for this rider")
    order_id = row[0]

    # Step 2: Acquire locks in strict global order: order -> rider -> offer
    order = await session.scalar(
        select(Order).where(Order.id == order_id).with_for_update()
    )
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found")

    rider = await session.scalar(
        select(Rider).where(Rider.id == rider_id).with_for_update()
    )
    if rider is None:
        raise AppError(404, "RIDER_NOT_FOUND", "Rider not found")

    offer = await session.scalar(
        select(DispatchOffer)
        .where(DispatchOffer.id == offer_id, DispatchOffer.rider_id == rider_id)
        .with_for_update()
    )
    if offer is None:
        raise AppError(404, "OFFER_NOT_FOUND", "Dispatch offer not found for this rider")

    db_now = await _db_now(session)

    if offer.status != OfferStatus.PENDING.value:
        offer_status = offer.status
        await session.rollback()
        code = "OFFER_EXPIRED" if offer_status == OfferStatus.EXPIRED.value else "OFFER_NOT_PENDING"
        raise AppError(
            409,
            code,
            f"Offer is no longer pending (current status: {offer_status})",
            details={"offer_status": offer_status},
        )

    # Check 30-second offer timeout using DB clock
    if offer.expires_at <= db_now:
        offer.status = OfferStatus.EXPIRED.value
        offer.responded_at = db_now
        await session.commit()
        if order.status == OrderStatus.READY.value and order.rider_id is None:
            await redis_store.enqueue_dispatch(str(order.id), reason="offer_expired_on_accept")
        raise AppError(
            409,
            "OFFER_EXPIRED",
            "This offer has expired and has been forwarded to another rider",
            details={"expired_at": offer.expires_at.isoformat()},
        )

    if order.status != OrderStatus.READY.value:
        offer.status = OfferStatus.SUPERSEDED.value
        offer.responded_at = db_now
        await session.commit()
        raise AppError(
            409,
            "ORDER_NOT_READY",
            f"Order is no longer assignable (status: {order.status})",
            details={"order_status": order.status},
        )

    if order.rider_id is not None:
        offer.status = OfferStatus.SUPERSEDED.value
        offer.responded_at = db_now
        await session.commit()
        raise AppError(
            409,
            "ORDER_ALREADY_ASSIGNED",
            "Order has already been assigned to another rider",
        )

    if rider.active_orders >= rider.capacity:
        offer.status = OfferStatus.REJECTED.value
        offer.responded_at = db_now
        await session.commit()
        await redis_store.enqueue_dispatch(str(order.id), reason="rider_at_capacity")
        raise AppError(
            409,
            "RIDER_AT_CAPACITY",
            "Rider has reached maximum concurrent order capacity",
            details={"active_orders": rider.active_orders, "capacity": rider.capacity},
        )

    # Insert hard unique assignment record + update order, rider, and offers atomically
    assignment = OrderAssignment(
        order_id=order.id,
        rider_id=rider.id,
        offer_id=offer.id,
        is_batched=offer.is_batched,
        assigned_at=db_now,
    )
    session.add(assignment)

    order.rider_id = rider.id
    order.assigned_at = db_now
    order.is_batched = offer.is_batched
    if offer.is_batched and offer.batch_order_id is not None:
        batch_partner = await session.scalar(
            select(Order).where(Order.id == offer.batch_order_id)
        )
        group_id = (batch_partner.batch_group_id if batch_partner else None) or uuid.uuid4()
        order.batch_group_id = group_id
        if batch_partner is not None and batch_partner.batch_group_id is None:
            batch_partner.batch_group_id = group_id
            batch_partner.is_batched = True
    order.version += 1

    rider.active_orders += 1

    offer.status = OfferStatus.ACCEPTED.value
    offer.responded_at = db_now

    await session.execute(
        update(DispatchOffer)
        .where(
            DispatchOffer.order_id == order.id,
            DispatchOffer.id != offer.id,
            DispatchOffer.status == OfferStatus.PENDING.value,
        )
        .values(status=OfferStatus.SUPERSEDED.value, responded_at=db_now)
    )

    try:
        await session.commit()
    except IntegrityError as exc:
        await session.rollback()
        raise AppError(
            409,
            "ASSIGNMENT_CONFLICT",
            "Concurrent assignment conflict; order already assigned or rider at capacity",
        ) from exc

    await session.refresh(order)
    await session.refresh(rider)

    await redis_store.set_rider_load(str(rider.id), rider.active_orders, rider.capacity)
    await redis_store.clear_zone_demand(order.pickup_lat, order.pickup_lng, str(order.id))
    snapshot = await publish_status_update(
        order,
        redis_store,
        event_type="rider_assigned",
        extra={
            "offer_id": str(offer.id),
            "rider_active_orders": rider.active_orders,
            "rider_capacity": rider.capacity,
            "is_batched": order.is_batched,
        },
    )

    return {
        "status": "accepted",
        "offer_id": str(offer.id),
        "order_id": str(order.id),
        "rider_id": str(rider.id),
        "rider_active_orders": rider.active_orders,
        "rider_capacity": rider.capacity,
        "is_batched": order.is_batched,
        "eta_seconds": snapshot.get("eta_seconds"),
    }


async def reject_offer(
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
    session: AsyncSession,
    redis_store: RedisStore,
) -> dict[str, Any]:
    offer = await session.scalar(
        select(DispatchOffer)
        .where(DispatchOffer.id == offer_id, DispatchOffer.rider_id == rider_id)
        .with_for_update()
    )
    if offer is None:
        raise AppError(404, "OFFER_NOT_FOUND", "Dispatch offer not found for this rider")
    if offer.status != OfferStatus.PENDING.value:
        raise AppError(409, "OFFER_NOT_PENDING", f"Offer is already {offer.status}")

    db_now = await _db_now(session)
    offer.status = OfferStatus.REJECTED.value
    offer.responded_at = db_now
    order_id = offer.order_id
    await session.commit()

    await redis_store.enqueue_dispatch(str(order_id), reason="offer_rejected")
    return {"status": "rejected", "offer_id": str(offer_id), "order_id": str(order_id)}


async def expire_overdue_offers(
    session: AsyncSession,
    redis_store: RedisStore,
) -> int:
    """Atomically expire timed-out PENDING offers using SKIP LOCKED and enqueue redispatch."""
    result = await session.execute(
        text(
            """
            WITH expired AS (
                SELECT id, order_id
                FROM dispatch_offers
                WHERE status = 'PENDING' AND expires_at <= now()
                FOR UPDATE SKIP LOCKED
            )
            UPDATE dispatch_offers d
            SET status = 'EXPIRED', responded_at = now()
            FROM expired
            WHERE d.id = expired.id
            RETURNING d.id, d.order_id
            """
        )
    )
    rows = result.all()
    if not rows:
        await session.commit()
        return 0
    await session.commit()

    for offer_id, order_id in rows:
        await redis_store.enqueue_dispatch(str(order_id), reason="offer_timeout")
        await redis_store.publish_order_event(
            str(order_id),
            "offer_expired",
            {"order_id": str(order_id), "offer_id": str(offer_id)},
        )
    return len(rows)
