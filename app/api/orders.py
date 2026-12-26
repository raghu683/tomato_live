import asyncio
import hashlib
import json
import uuid
from decimal import Decimal
from typing import Any

from fastapi import APIRouter, Depends, Header, Request, status
from fastapi.responses import JSONResponse, StreamingResponse
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import (
    AuthActor,
    get_current_actor,
    get_redis_store,
    get_stream_actor,
    require_roles,
)
from app.api.schemas import CreateOrderRequest, UpdateOrderStatusRequest
from app.core.errors import AppError
from app.db.models import (
    DispatchOffer,
    IdempotencyKey,
    OfferStatus,
    Order,
    OrderStatus,
    OrderStatusHistory,
    Restaurant,
    Rider,
    UserRole,
    utcnow,
)
from app.db.redis_store import ORDER_TRACK_CHANNEL_PREFIX, RedisStore
from app.db.session import get_db
from app.services.state_machine import validate_transition
from app.services.tracking import build_tracking_snapshot, publish_status_update

router = APIRouter(prefix="/api/orders", tags=["Orders"])


def _canonical_hash(payload: dict[str, Any]) -> str:
    encoded = json.dumps(payload, sort_keys=True, default=str, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _serialize_order(
    order: Order,
    history: list[OrderStatusHistory] | None = None,
    tracking: dict[str, Any] | None = None,
) -> dict[str, Any]:
    data: dict[str, Any] = {
        "id": str(order.id),
        "customer_id": str(order.customer_id),
        "restaurant_id": str(order.restaurant_id),
        "rider_id": str(order.rider_id) if order.rider_id else None,
        "status": order.status,
        "payment_status": order.payment_status,
        "total": float(order.total),
        "surge_multiplier": order.surge_multiplier,
        "is_batched": order.is_batched,
        "batch_group_id": str(order.batch_group_id) if order.batch_group_id else None,
        "items": order.items or [],
        "pickup": {"lat": order.pickup_lat, "lng": order.pickup_lng},
        "dropoff": {"lat": order.dropoff_lat, "lng": order.dropoff_lng},
        "delivery_address": order.delivery_address,
        "notes": order.notes,
        "prep_time_minutes": order.prep_time_minutes,
        "eta_seconds": tracking.get("eta_seconds") if tracking else None,
        "rider_location": tracking.get("rider_location") if tracking else None,
        "created_at": order.created_at.isoformat(),
        "updated_at": order.updated_at.isoformat(),
        "paid_at": order.paid_at.isoformat() if order.paid_at else None,
        "accepted_at": order.accepted_at.isoformat() if order.accepted_at else None,
        "ready_at": order.ready_at.isoformat() if order.ready_at else None,
        "assigned_at": order.assigned_at.isoformat() if order.assigned_at else None,
        "picked_up_at": order.picked_up_at.isoformat() if order.picked_up_at else None,
        "delivered_at": order.delivered_at.isoformat() if order.delivered_at else None,
        "cancelled_at": order.cancelled_at.isoformat() if order.cancelled_at else None,
        "cancel_reason": order.cancel_reason,
    }
    if history is not None:
        data["status_history"] = [
            {
                "from_status": h.from_status,
                "to_status": h.to_status,
                "actor_id": h.actor_id,
                "actor_role": h.actor_role,
                "reason": h.reason,
                "created_at": h.created_at.isoformat(),
            }
            for h in history
        ]
    return data


def _authorize_order_view(order: Order, actor: AuthActor) -> None:
    if actor.role == UserRole.ADMIN.value:
        return
    if actor.role == UserRole.CUSTOMER.value and order.customer_id == actor.user_id:
        return
    if actor.role == UserRole.RESTAURANT.value and order.restaurant_id == actor.restaurant_id:
        return
    if actor.role == UserRole.RIDER.value and order.rider_id == actor.rider_id:
        return
    raise AppError(403, "FORBIDDEN", "You do not have permission to access this order")


@router.post("", status_code=status.HTTP_201_CREATED)
async def create_order(
    payload: CreateOrderRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    actor: AuthActor = Depends(require_roles(UserRole.CUSTOMER, UserRole.ADMIN)),
    session: AsyncSession = Depends(get_db),
    redis_store: RedisStore = Depends(get_redis_store),
) -> JSONResponse:
    """Create a new order idempotently using the Idempotency-Key header."""
    if not idempotency_key or not idempotency_key.strip():
        raise AppError(
            400,
            "MISSING_IDEMPOTENCY_KEY",
            "Idempotency-Key header is required when creating an order",
        )
    idem_key = idempotency_key.strip()
    actor_str = str(actor.user_id)
    req_hash = _canonical_hash(payload.model_dump(mode="json"))

    # Check if idempotency key already exists for this actor
    existing_idem = await session.scalar(
        select(IdempotencyKey).where(
            IdempotencyKey.actor_id == actor_str,
            IdempotencyKey.key == idem_key,
        )
    )
    if existing_idem is not None:
        if existing_idem.request_hash != req_hash:
            raise AppError(
                409,
                "IDEMPOTENCY_KEY_REUSED",
                "Idempotency-Key was already used with a different request payload",
            )
        return JSONResponse(
            status_code=existing_idem.response_status,
            content=existing_idem.response_body,
            headers={"X-Idempotency-Replayed": "true"},
        )

    restaurant = await session.scalar(
        select(Restaurant).where(Restaurant.id == payload.restaurant_id)
    )
    if restaurant is None:
        raise AppError(404, "RESTAURANT_NOT_FOUND", f"Restaurant {payload.restaurant_id} not found")

    # Resolve dropoff coordinates from either dropoff object or flat fields
    if payload.dropoff is not None:
        drop_lat, drop_lng = payload.dropoff.lat, payload.dropoff.lng
    elif payload.dropoff_lat is not None and payload.dropoff_lng is not None:
        drop_lat, drop_lng = payload.dropoff_lat, payload.dropoff_lng
    else:
        drop_lat = restaurant.lat + 0.01
        drop_lng = restaurant.lng + 0.01

    items_list = [
        {"name": item.name, "quantity": item.quantity, "price": float(item.price)}
        for item in payload.items
    ]
    if payload.total is not None:
        total = Decimal(str(payload.total)).quantize(Decimal("0.01"))
    elif payload.items:
        total = sum(
            (Decimal(str(item.price)) * item.quantity for item in payload.items),
            start=Decimal("0.00"),
        ).quantize(Decimal("0.01"))
    else:
        raise AppError(
            422,
            "MISSING_ORDER_TOTAL",
            "Provide either 'total' or at least one item in 'items'",
        )

    surge_info = await redis_store.compute_surge_multiplier(restaurant.lat, restaurant.lng)
    now = utcnow()
    order = Order(
        customer_id=actor.user_id,
        restaurant_id=restaurant.id,
        status=OrderStatus.PLACED.value,
        items=items_list,
        total=total,
        surge_multiplier=surge_info["surge_multiplier"],
        pickup_lat=restaurant.lat,
        pickup_lng=restaurant.lng,
        dropoff_lat=drop_lat,
        dropoff_lng=drop_lng,
        delivery_address=payload.delivery_address,
        notes=payload.notes,
        prep_time_minutes=payload.prep_time_minutes,
        created_at=now,
        updated_at=now,
    )
    session.add(order)
    await session.flush()

    hist = OrderStatusHistory(
        order_id=order.id,
        from_status=None,
        to_status=OrderStatus.PLACED.value,
        actor_id=actor_str,
        actor_role=actor.role,
        reason="order_created",
        created_at=now,
    )
    session.add(hist)

    tracking = await build_tracking_snapshot(order, redis_store)
    response_body = _serialize_order(order, history=[hist], tracking=tracking)

    idem_row = IdempotencyKey(
        actor_id=actor_str,
        key=idem_key,
        request_hash=req_hash,
        response_status=status.HTTP_201_CREATED,
        response_body=response_body,
        created_at=now,
    )
    session.add(idem_row)

    try:
        await session.commit()
    except IntegrityError:
        # Handle concurrent duplicate POST /api/orders with same Idempotency-Key
        await session.rollback()
        existing_idem = await session.scalar(
            select(IdempotencyKey).where(
                IdempotencyKey.actor_id == actor_str,
                IdempotencyKey.key == idem_key,
            )
        )
        if existing_idem is not None:
            if existing_idem.request_hash != req_hash:
                raise AppError(
                    409,
                    "IDEMPOTENCY_KEY_REUSED",
                    "Idempotency-Key was already used with a different request payload",
                )
            return JSONResponse(
                status_code=existing_idem.response_status,
                content=existing_idem.response_body,
                headers={"X-Idempotency-Replayed": "true"},
            )
        raise

    await redis_store.publish_order_event(str(order.id), "order_created", tracking)
    return JSONResponse(status_code=status.HTTP_201_CREATED, content=response_body)


@router.get("/{order_id}")
async def get_order(
    order_id: uuid.UUID,
    actor: AuthActor = Depends(get_current_actor),
    session: AsyncSession = Depends(get_db),
    redis_store: RedisStore = Depends(get_redis_store),
) -> dict[str, Any]:
    order = await session.scalar(select(Order).where(Order.id == order_id))
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order {order_id} not found")
    _authorize_order_view(order, actor)

    history_res = await session.execute(
        select(OrderStatusHistory)
        .where(OrderStatusHistory.order_id == order.id)
        .order_by(OrderStatusHistory.created_at.asc())
    )
    history = list(history_res.scalars().all())
    tracking = await build_tracking_snapshot(order, redis_store)
    return _serialize_order(order, history=history, tracking=tracking)


@router.post("/{order_id}/status")
async def update_order_status(
    order_id: uuid.UUID,
    payload: UpdateOrderStatusRequest,
    actor: AuthActor = Depends(get_current_actor),
    session: AsyncSession = Depends(get_db),
    redis_store: RedisStore = Depends(get_redis_store),
) -> dict[str, Any]:
    """Transition an order along the legal state machine.

    When transitioning ACCEPTED -> READY, enqueues dispatch onto Redis queue
    (never runs dispatch inline inside this HTTP request).
    """
    order = await session.scalar(select(Order).where(Order.id == order_id).with_for_update())
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order {order_id} not found")

    # Resource-level ownership check
    if actor.role == UserRole.CUSTOMER.value and order.customer_id != actor.user_id:
        raise AppError(403, "FORBIDDEN", "Customers can only update their own orders")
    if actor.role == UserRole.RESTAURANT.value and order.restaurant_id != actor.restaurant_id:
        raise AppError(403, "FORBIDDEN", "Restaurants can only update their own orders")
    if actor.role == UserRole.RIDER.value and order.rider_id != actor.rider_id:
        raise AppError(403, "FORBIDDEN", "Only the assigned rider can update this order")

    target_str = payload.status.strip().upper()
    current, target = validate_transition(
        current_status=order.status,
        target_status=target_str,
        role=actor.role,
        payment_status=order.payment_status,
    )

    now = utcnow()
    order.status = target.value
    order.updated_at = now
    order.version += 1
    if payload.prep_time_minutes is not None:
        order.prep_time_minutes = payload.prep_time_minutes

    rider_to_sync: tuple[str, int, int] | None = None
    enqueue_dispatch_flag = False
    demand_action: str | None = None

    if target == OrderStatus.ACCEPTED:
        order.accepted_at = now
    elif target == OrderStatus.READY:
        order.ready_at = now
        enqueue_dispatch_flag = True
        demand_action = "record"
    elif target == OrderStatus.PICKED_UP:
        order.picked_up_at = now
        demand_action = "clear"
    elif target == OrderStatus.DELIVERED:
        order.delivered_at = now
        demand_action = "clear"
        if order.rider_id is not None:
            rider = await session.scalar(select(Rider).where(Rider.id == order.rider_id).with_for_update())
            if rider is not None and rider.active_orders > 0:
                rider.active_orders -= 1
                rider_to_sync = (str(rider.id), rider.active_orders, rider.capacity)
    elif target == OrderStatus.CANCELLED:
        order.cancelled_at = now
        order.cancel_reason = payload.reason
        demand_action = "clear"
        # Supersede any pending dispatch offers
        pending_offers_res = await session.execute(
            select(DispatchOffer).where(
                DispatchOffer.order_id == order.id,
                DispatchOffer.status == OfferStatus.PENDING.value,
            )
        )
        for po in pending_offers_res.scalars().all():
            po.status = OfferStatus.SUPERSEDED.value
            po.responded_at = now
        # Free assigned rider capacity if order was already assigned
        if order.rider_id is not None:
            rider = await session.scalar(select(Rider).where(Rider.id == order.rider_id).with_for_update())
            if rider is not None and rider.active_orders > 0:
                rider.active_orders -= 1
                rider_to_sync = (str(rider.id), rider.active_orders, rider.capacity)

    hist = OrderStatusHistory(
        order_id=order.id,
        from_status=current.value,
        to_status=target.value,
        actor_id=str(actor.user_id),
        actor_role=actor.role,
        reason=payload.reason,
        created_at=now,
    )
    session.add(hist)

    await session.commit()
    await session.refresh(order)

    if rider_to_sync is not None:
        await redis_store.set_rider_load(*rider_to_sync)
    if demand_action == "record":
        await redis_store.record_zone_demand(order.pickup_lat, order.pickup_lng, str(order.id))
    elif demand_action == "clear":
        await redis_store.clear_zone_demand(order.pickup_lat, order.pickup_lng, str(order.id))

    # Async dispatch queue handoff (NEVER inline inside HTTP request)
    if enqueue_dispatch_flag and order.rider_id is None:
        await redis_store.enqueue_dispatch(str(order.id), reason="order_ready")

    tracking = await publish_status_update(order, redis_store, event_type="status_changed")

    history_res = await session.execute(
        select(OrderStatusHistory)
        .where(OrderStatusHistory.order_id == order.id)
        .order_by(OrderStatusHistory.created_at.asc())
    )
    return _serialize_order(order, history=list(history_res.scalars().all()), tracking=tracking)


@router.get("/{order_id}/track")
async def track_order_sse(
    order_id: uuid.UUID,
    request: Request,
    actor: AuthActor = Depends(get_stream_actor),
    session: AsyncSession = Depends(get_db),
    redis_store: RedisStore = Depends(get_redis_store),
) -> StreamingResponse:
    """Server-Sent Events (SSE) stream pushing live status, rider coordinates, and ETA updates."""
    order = await session.scalar(select(Order).where(Order.id == order_id))
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order {order_id} not found")
    _authorize_order_view(order, actor)

    initial_snapshot = await build_tracking_snapshot(order, redis_store)
    channel = f"{ORDER_TRACK_CHANNEL_PREFIX}{order_id}"

    async def event_generator():
        # Emit initial snapshot immediately upon subscription
        initial_msg = json.dumps(
            {"event": "snapshot", "order_id": str(order_id), "data": initial_snapshot}
        )
        yield f"event: snapshot\ndata: {initial_msg}\n\n"

        pubsub = redis_store.client.pubsub()
        await pubsub.subscribe(channel)
        loop = asyncio.get_running_loop()
        last_keepalive = loop.time()
        try:
            while True:
                if await request.is_disconnected():
                    break
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.5)
                if msg is not None and msg.get("type") == "message":
                    raw_data = msg["data"]
                    try:
                        parsed = json.loads(raw_data)
                        ev_name = parsed.get("event", "update")
                    except json.JSONDecodeError:
                        ev_name = "update"
                    yield f"event: {ev_name}\ndata: {raw_data}\n\n"
                    last_keepalive = loop.time()
                elif loop.time() - last_keepalive >= 15.0:
                    yield ": keepalive\n\n"
                    last_keepalive = loop.time()
                else:
                    await asyncio.sleep(0.05)
        finally:
            await pubsub.unsubscribe(channel)
            await pubsub.aclose()

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
