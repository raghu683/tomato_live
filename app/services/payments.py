import json
import uuid
from decimal import Decimal, InvalidOperation
from typing import Any

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.errors import AppError
from app.core.security import verify_webhook_signature
from app.db.models import Order, PaymentEvent, PaymentStatus, utcnow
from app.db.redis_store import RedisStore
from app.services.tracking import publish_status_update


async def process_payment_webhook(
    raw_body: bytes,
    signature_header: str | None,
    session: AsyncSession,
    redis_store: RedisStore,
) -> dict[str, Any]:
    """Verify HMAC-SHA256 webhook signature, reject replays, and process idempotently (M6)."""
    settings = get_settings()

    if not signature_header:
        raise AppError(
            401,
            "MISSING_WEBHOOK_SIGNATURE",
            "Missing X-Signature header",
        )

    is_valid, err_code = verify_webhook_signature(
        secret=settings.payment_webhook_secret,
        raw_body=raw_body,
        signature_header=signature_header,
        tolerance_seconds=settings.payment_webhook_tolerance_seconds,
    )
    if not is_valid:
        raise AppError(
            401,
            err_code,
            "Webhook signature verification failed",
            details={"reason": err_code},
        )

    try:
        payload = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise AppError(400, "INVALID_JSON", "Webhook body must be valid JSON") from exc

    if not isinstance(payload, dict):
        raise AppError(400, "INVALID_PAYLOAD", "Webhook payload must be a JSON object")

    event_id = payload.get("id")
    event_type = payload.get("type")
    data = payload.get("data") or {}
    if not event_id or not event_type or not isinstance(data, dict):
        raise AppError(
            422,
            "INVALID_WEBHOOK_PAYLOAD",
            "Webhook payload requires 'id', 'type', and object 'data'",
        )

    order_id_raw = data.get("order_id")
    amount_raw = data.get("amount")
    if not order_id_raw:
        raise AppError(422, "MISSING_ORDER_ID", "Webhook data.order_id is required")

    try:
        order_uuid = uuid.UUID(str(order_id_raw))
    except ValueError as exc:
        raise AppError(422, "INVALID_ORDER_ID", f"Invalid order_id: {order_id_raw}") from exc

    try:
        amount = Decimal(str(amount_raw)) if amount_raw is not None else Decimal("0.00")
    except (InvalidOperation, ValueError) as exc:
        raise AppError(422, "INVALID_AMOUNT", f"Invalid payment amount: {amount_raw}") from exc

    # Fast-path idempotency check
    existing_event = await session.scalar(
        select(PaymentEvent).where(PaymentEvent.event_id == str(event_id))
    )
    if existing_event is not None:
        return {
            "status": "duplicate",
            "event_id": str(event_id),
            "order_id": str(order_uuid),
            "message": "Webhook event already processed",
        }

    # Lock order row to serialize concurrent webhook deliveries for the same order
    order = await session.scalar(select(Order).where(Order.id == order_uuid).with_for_update())
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order {order_uuid} not found")

    if event_type == "payment.succeeded":
        expected_total = Decimal(str(order.total)).quantize(Decimal("0.01"))
        received_total = amount.quantize(Decimal("0.01"))
        if abs(expected_total - received_total) > Decimal("0.01"):
            raise AppError(
                422,
                "AMOUNT_MISMATCH",
                "Payment amount does not match order total",
                details={
                    "expected": str(expected_total),
                    "received": str(received_total),
                },
            )

    event = PaymentEvent(
        event_id=str(event_id),
        event_type=str(event_type),
        order_id=order.id,
        amount=amount,
        raw_payload=payload,
    )
    session.add(event)

    try:
        await session.flush()
    except IntegrityError:
        await session.rollback()
        return {
            "status": "duplicate",
            "event_id": str(event_id),
            "order_id": str(order_uuid),
            "message": "Webhook event already processed",
        }

    if event_type == "payment.succeeded":
        if order.payment_status != PaymentStatus.SUCCEEDED.value:
            order.payment_status = PaymentStatus.SUCCEEDED.value
            order.payment_event_id = str(event_id)
            order.paid_at = utcnow()
            order.version += 1
    elif event_type == "payment.failed":
        if order.payment_status != PaymentStatus.SUCCEEDED.value:
            order.payment_status = PaymentStatus.FAILED.value
            order.payment_event_id = str(event_id)
            order.version += 1
    elif event_type == "payment.refunded":
        order.payment_status = PaymentStatus.REFUNDED.value
        order.version += 1

    await session.commit()
    await session.refresh(order)

    await publish_status_update(
        order,
        redis_store,
        event_type="payment_updated",
        extra={"payment_event_type": str(event_type)},
    )

    return {
        "status": "processed",
        "event_id": str(event_id),
        "event_type": str(event_type),
        "order_id": str(order.id),
        "payment_status": order.payment_status,
    }
