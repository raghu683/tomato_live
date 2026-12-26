import json
import uuid
from datetime import datetime, timezone
from typing import Any

import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.errors import AppError
from app.core.geo import compute_order_eta_seconds
from app.db.models import (
    DispatchOffer,
    OfferStatus,
    Order,
    OrderStatus,
    OrderStatusHistory,
    PaymentStatus,
    UserRole,
)
from app.db.redis_store import RedisStore


def _seconds_since(ts: datetime | None, now: datetime) -> float | None:
    if ts is None:
        return None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return max(0.0, round((now - ts).total_seconds(), 1))


# ---------------------------------------------------------------------------
# Explicit grounded tools invoked by the AI support agent (never guesses!)
# ---------------------------------------------------------------------------


async def tool_get_order_details(order_id: uuid.UUID, session: AsyncSession) -> dict[str, Any] | None:
    order = await session.scalar(select(Order).where(Order.id == order_id))
    if order is None:
        return None
    history_res = await session.execute(
        select(OrderStatusHistory)
        .where(OrderStatusHistory.order_id == order_id)
        .order_by(OrderStatusHistory.created_at.asc())
    )
    history = [
        {
            "from_status": h.from_status,
            "to_status": h.to_status,
            "actor_role": h.actor_role,
            "reason": h.reason,
            "created_at": h.created_at.isoformat(),
        }
        for h in history_res.scalars().all()
    ]
    return {
        "order_id": str(order.id),
        "customer_id": str(order.customer_id),
        "restaurant_id": str(order.restaurant_id),
        "rider_id": str(order.rider_id) if order.rider_id else None,
        "status": order.status,
        "payment_status": order.payment_status,
        "total": str(order.total),
        "surge_multiplier": order.surge_multiplier,
        "is_batched": order.is_batched,
        "prep_time_minutes": order.prep_time_minutes,
        "pickup": {"lat": order.pickup_lat, "lng": order.pickup_lng},
        "dropoff": {"lat": order.dropoff_lat, "lng": order.dropoff_lng},
        "created_at": order.created_at.isoformat(),
        "paid_at": order.paid_at.isoformat() if order.paid_at else None,
        "accepted_at": order.accepted_at.isoformat() if order.accepted_at else None,
        "ready_at": order.ready_at.isoformat() if order.ready_at else None,
        "assigned_at": order.assigned_at.isoformat() if order.assigned_at else None,
        "picked_up_at": order.picked_up_at.isoformat() if order.picked_up_at else None,
        "delivered_at": order.delivered_at.isoformat() if order.delivered_at else None,
        "cancelled_at": order.cancelled_at.isoformat() if order.cancelled_at else None,
        "cancel_reason": order.cancel_reason,
        "status_history": history,
    }


async def tool_get_dispatch_history(order_id: uuid.UUID, session: AsyncSession) -> dict[str, Any]:
    res = await session.execute(
        select(DispatchOffer)
        .where(DispatchOffer.order_id == order_id)
        .order_by(DispatchOffer.created_at.asc())
    )
    offers = res.scalars().all()
    return {
        "total_offers": len(offers),
        "expired_count": sum(1 for o in offers if o.status == OfferStatus.EXPIRED.value),
        "rejected_count": sum(1 for o in offers if o.status == OfferStatus.REJECTED.value),
        "pending_count": sum(1 for o in offers if o.status == OfferStatus.PENDING.value),
        "accepted_count": sum(1 for o in offers if o.status == OfferStatus.ACCEPTED.value),
        "offers": [
            {
                "offer_id": str(o.id),
                "rider_id": str(o.rider_id),
                "status": o.status,
                "attempt": o.attempt,
                "distance_km": o.distance_km,
                "surge_multiplier": o.surge_multiplier,
                "is_batched": o.is_batched,
                "created_at": o.created_at.isoformat(),
                "expires_at": o.expires_at.isoformat(),
            }
            for o in offers
        ],
    }


async def tool_get_rider_live_location(
    rider_id: str | None,
    order_details: dict[str, Any],
    redis_store: RedisStore,
) -> dict[str, Any]:
    settings = get_settings()
    if not rider_id:
        return {"assigned": False, "rider_location": None, "eta_seconds": None}

    loc = await redis_store.get_rider_location(rider_id)
    eta = compute_order_eta_seconds(
        order_status=order_details["status"],
        pickup_lat=order_details["pickup"]["lat"],
        pickup_lng=order_details["pickup"]["lng"],
        dropoff_lat=order_details["dropoff"]["lat"],
        dropoff_lng=order_details["dropoff"]["lng"],
        rider_lat=loc["lat"] if loc else None,
        rider_lng=loc["lng"] if loc else None,
        default_speed_kmh=settings.default_rider_speed_kmh,
        prep_buffer_seconds=order_details["prep_time_minutes"] * 60,
    )
    return {
        "assigned": True,
        "rider_id": rider_id,
        "online": loc["online"] if loc else False,
        "last_seen_age_seconds": loc["age_seconds"] if loc else None,
        "rider_location": (
            {"lat": loc["lat"], "lng": loc["lng"]} if loc else None
        ),
        "eta_seconds": eta,
    }


def tool_classify_delay_reason(
    order: Order,
    dispatch_info: dict[str, Any],
    rider_info: dict[str, Any],
    now: datetime | None = None,
) -> dict[str, Any]:
    """Deterministic delay reason classifier for Ops & Support grounded in DB timestamps."""
    current = now or datetime.now(timezone.utc)
    status = order.status

    if status == OrderStatus.CANCELLED.value:
        return {
            "category": "CANCELLED",
            "severity": "info",
            "summary": f"Order was cancelled ({order.cancel_reason or 'no reason specified'}).",
            "ops_action": "No fulfillment action required; verify refund if payment succeeded.",
            "elapsed_seconds": _seconds_since(order.created_at, current),
        }

    if status == OrderStatus.DELIVERED.value:
        total_sec = _seconds_since(order.created_at, order.delivered_at or current)
        return {
            "category": "DELIVERED",
            "severity": "info",
            "summary": f"Order has been delivered in {int(round((total_sec or 0) / 60))} minute(s).",
            "ops_action": "None required.",
            "elapsed_seconds": total_sec,
        }

    if status == OrderStatus.PLACED.value:
        age = _seconds_since(order.created_at, current) or 0.0
        if order.payment_status != PaymentStatus.SUCCEEDED.value:
            return {
                "category": "PAYMENT_PENDING",
                "severity": "medium" if age > 120 else "low",
                "summary": f"Waiting for payment confirmation (payment_status={order.payment_status}).",
                "ops_action": "Check payment gateway webhook delivery.",
                "elapsed_seconds": age,
            }
        return {
            "category": "RESTAURANT_ACCEPT_DELAY" if age > 180 else "ON_TIME",
            "severity": "medium" if age > 180 else "low",
            "summary": (
                f"Payment succeeded; waiting for restaurant acceptance ({int(age)}s elapsed)."
            ),
            "ops_action": "Ping restaurant tablet if unaccepted past 3 minutes." if age > 180 else "Normal wait.",
            "elapsed_seconds": age,
        }

    if status == OrderStatus.ACCEPTED.value:
        prep_age = _seconds_since(order.accepted_at or order.created_at, current) or 0.0
        expected_prep = order.prep_time_minutes * 60
        if prep_age > expected_prep:
            return {
                "category": "RESTAURANT_PREP_DELAY",
                "severity": "high" if prep_age > expected_prep * 1.5 else "medium",
                "summary": f"Kitchen preparation exceeded {order.prep_time_minutes} min estimate ({int(prep_age)}s elapsed).",
                "ops_action": "Contact restaurant to update prep ETA.",
                "elapsed_seconds": prep_age,
            }
        return {
            "category": "ON_TIME",
            "severity": "low",
            "summary": f"Restaurant is preparing the order ({int(prep_age)}s of {expected_prep}s target).",
            "ops_action": "Monitor kitchen readiness.",
            "elapsed_seconds": prep_age,
        }

    if status == OrderStatus.READY.value:
        ready_age = _seconds_since(order.ready_at or order.updated_at, current) or 0.0
        if order.rider_id is None:
            if dispatch_info["expired_count"] >= 2 or dispatch_info["rejected_count"] >= 2:
                return {
                    "category": "OFFER_TIMEOUT_CHURN",
                    "severity": "high",
                    "summary": (
                        f"Order is READY but {dispatch_info['expired_count']} offer(s) expired and "
                        f"{dispatch_info['rejected_count']} were rejected across {dispatch_info['total_offers']} attempt(s)."
                    ),
                    "ops_action": "Increase surge incentive or expand dispatch radius.",
                    "elapsed_seconds": ready_age,
                }
            if ready_age > 60:
                return {
                    "category": "DISPATCH_NO_RIDER",
                    "severity": "high",
                    "summary": f"Order has been READY for {int(ready_age)}s with no assigned rider yet.",
                    "ops_action": "Check online rider supply in zone and expand search radius.",
                    "elapsed_seconds": ready_age,
                }
            return {
                "category": "DISPATCH_IN_PROGRESS",
                "severity": "low",
                "summary": f"Order is READY; dispatch is offering it to nearby riders ({dispatch_info['total_offers']} offer(s) sent).",
                "ops_action": "Await rider acceptance.",
                "elapsed_seconds": ready_age,
            }

        assigned_age = _seconds_since(order.assigned_at, current) or 0.0
        if rider_info.get("online") is False:
            return {
                "category": "RIDER_OFFLINE",
                "severity": "high",
                "summary": f"Assigned rider {order.rider_id} appears offline (no recent heartbeat).",
                "ops_action": "Verify rider connectivity or consider manual reassignment.",
                "elapsed_seconds": assigned_age,
            }
        if assigned_age > 300:
            return {
                "category": "PICKUP_DELAY",
                "severity": "medium",
                "summary": f"Rider assigned {int(assigned_age)}s ago but has not picked up the order yet.",
                "ops_action": "Check rider distance to restaurant / traffic.",
                "elapsed_seconds": assigned_age,
            }
        return {
            "category": "ON_TIME",
            "severity": "low",
            "summary": "Rider is assigned and heading to the restaurant for pickup.",
            "ops_action": "None required.",
            "elapsed_seconds": assigned_age,
        }

    # PICKED_UP
    transit_age = _seconds_since(order.picked_up_at, current) or 0.0
    if rider_info.get("online") is False:
        return {
            "category": "RIDER_OFFLINE",
            "severity": "high",
            "summary": "Rider has picked up the order but their GPS signal is currently offline.",
            "ops_action": "Call rider to confirm delivery progress.",
            "elapsed_seconds": transit_age,
        }
    if transit_age > 1800:
        return {
            "category": "IN_TRANSIT_SLOW",
            "severity": "medium",
            "summary": f"Order has been in transit for {int(round(transit_age / 60))} minutes.",
            "ops_action": "Check traffic or batched route detour.",
            "elapsed_seconds": transit_age,
        }
    return {
        "category": "ON_TIME",
        "severity": "low",
        "summary": "Order is picked up and on the way to the customer.",
        "ops_action": "None required.",
        "elapsed_seconds": transit_age,
    }


def _synthesize_grounded_answer(
    question: str,
    order_details: dict[str, Any],
    dispatch_info: dict[str, Any],
    rider_info: dict[str, Any],
    delay: dict[str, Any],
) -> str:
    """Strictly grounded natural-language response built solely from tool outputs."""
    status = order_details["status"]
    order_id = order_details["order_id"]
    eta_sec = rider_info.get("eta_seconds")
    eta_phrase = (
        f"Estimated delivery time is about {max(1, round(eta_sec / 60))} minute(s) ({eta_sec}s)."
        if eta_sec is not None and status not in ("DELIVERED", "CANCELLED")
        else ""
    )

    q_lower = question.lower()
    asking_why_late = any(k in q_lower for k in ("late", "delay", "slow", "why", "taking long", "stuck"))

    if asking_why_late:
        parts = [
            f"Order {order_id} is currently {status} (payment: {order_details['payment_status']}).",
            f"Delay reason: {delay['category']} — {delay['summary']}",
        ]
        if eta_phrase:
            parts.append(eta_phrase)
        return " ".join(parts)

    # Default "where is my order?" grounded response
    if status == "PLACED":
        pay_note = (
            "Payment is confirmed and we are waiting for the restaurant to accept."
            if order_details["payment_status"] == "SUCCEEDED"
            else f"Payment status is {order_details['payment_status']}."
        )
        return f"Order {order_id} is currently PLACED. {pay_note} {eta_phrase}".strip()
    if status == "ACCEPTED":
        return f"Order {order_id} is ACCEPTED and being prepared by the restaurant. {delay['summary']} {eta_phrase}".strip()
    if status == "READY":
        if rider_info.get("assigned"):
            loc = rider_info.get("rider_location")
            loc_str = (
                f" Last rider position: ({loc['lat']:.4f}, {loc['lng']:.4f}), online={rider_info.get('online')}."
                if loc
                else ""
            )
            return f"Order {order_id} is READY and assigned to rider {rider_info['rider_id']}.{loc_str} {eta_phrase}".strip()
        return (
            f"Order {order_id} is READY and awaiting rider assignment "
            f"({dispatch_info['total_offers']} offer(s) sent, {dispatch_info['expired_count']} expired). "
            f"{delay['summary']}"
        )
    if status == "PICKED_UP":
        loc = rider_info.get("rider_location")
        loc_str = (
            f" Rider is at ({loc['lat']:.4f}, {loc['lng']:.4f}) (online={rider_info.get('online')})."
            if loc
            else " Rider live location is not currently available."
        )
        return f"Order {order_id} is PICKED_UP and on the way.{loc_str} {eta_phrase}".strip()
    if status == "DELIVERED":
        return f"Order {order_id} has been DELIVERED. {delay['summary']}"
    if status == "CANCELLED":
        return f"Order {order_id} is CANCELLED. {delay['summary']}"
    return f"Order {order_id} status is {status}."


async def _optional_llm_synthesize(
    question: str,
    tool_outputs: dict[str, Any],
) -> tuple[str | None, str]:
    """Optionally call OpenAI / Gemini to paraphrase strictly from verified tool outputs."""
    settings = get_settings()
    system_prompt = (
        "You are Tomato Live's order support assistant. Answer the user's question ONLY using the "
        "verified JSON tool outputs provided. Never invent a status, rider location, ETA, or delay reason. "
        "Quote the exact order status from the tool data."
    )
    user_content = json.dumps({"question": question, "tool_outputs": tool_outputs})

    if settings.openai_api_key:
        try:
            async with httpx.AsyncClient(timeout=8.0) as client:
                resp = await client.post(
                    "https://api.openai.com/v1/chat/completions",
                    headers={"Authorization": f"Bearer {settings.openai_api_key}"},
                    json={
                        "model": settings.openai_model,
                        "temperature": 0.0,
                        "messages": [
                            {"role": "system", "content": system_prompt},
                            {"role": "user", "content": user_content},
                        ],
                    },
                )
                if resp.status_code == 200:
                    text = resp.json()["choices"][0]["message"]["content"].strip()
                    # Grounding guard: must mention the real status literally
                    real_status = tool_outputs["order_details"]["status"]
                    if real_status in text:
                        return text, f"openai:{settings.openai_model}"
        except Exception:
            pass

    if settings.gemini_api_key:
        try:
            url = (
                f"https://generativelanguage.googleapis.com/v1beta/models/"
                f"{settings.gemini_model}:generateContent?key={settings.gemini_api_key}"
            )
            async with httpx.AsyncClient(timeout=8.0) as client:
                resp = await client.post(
                    url,
                    json={
                        "contents": [
                            {"role": "user", "parts": [{"text": f"{system_prompt}\n\n{user_content}"}]}
                        ],
                        "generationConfig": {"temperature": 0.0},
                    },
                )
                if resp.status_code == 200:
                    text = resp.json()["candidates"][0]["content"]["parts"][0]["text"].strip()
                    real_status = tool_outputs["order_details"]["status"]
                    if real_status in text:
                        return text, f"gemini:{settings.gemini_model}"
        except Exception:
            pass

    return None, "deterministic_grounded"


async def answer_support_question(
    question: str,
    order_id: uuid.UUID,
    actor_id: str,
    actor_role: str,
    session: AsyncSession,
    redis_store: RedisStore,
) -> dict[str, Any]:
    """Execute real tool calls against Postgres/Redis and produce a grounded support answer (M7)."""
    order = await session.scalar(select(Order).where(Order.id == order_id))
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order {order_id} was not found")

    # Authorization: customers may only query their own orders
    if actor_role == UserRole.CUSTOMER.value and str(order.customer_id) != actor_id:
        raise AppError(403, "FORBIDDEN", "You can only ask support about your own orders")

    tool_calls: list[dict[str, Any]] = []

    order_details = await tool_get_order_details(order_id, session)
    tool_calls.append(
        {"tool": "get_order_details", "args": {"order_id": str(order_id)}, "result": order_details}
    )

    dispatch_info = await tool_get_dispatch_history(order_id, session)
    tool_calls.append(
        {"tool": "get_dispatch_history", "args": {"order_id": str(order_id)}, "result": dispatch_info}
    )

    rider_info = await tool_get_rider_live_location(order_details["rider_id"], order_details, redis_store)
    tool_calls.append(
        {
            "tool": "get_rider_live_location",
            "args": {"rider_id": order_details["rider_id"]},
            "result": rider_info,
        }
    )

    delay_classification = tool_classify_delay_reason(order, dispatch_info, rider_info)
    tool_calls.append(
        {
            "tool": "classify_delay_reason",
            "args": {"order_id": str(order_id)},
            "result": delay_classification,
        }
    )

    tool_outputs = {
        "order_details": order_details,
        "dispatch_history": dispatch_info,
        "rider_live_location": rider_info,
        "delay_classification": delay_classification,
    }

    llm_answer, llm_mode = await _optional_llm_synthesize(question, tool_outputs)
    answer = llm_answer or _synthesize_grounded_answer(
        question, order_details, dispatch_info, rider_info, delay_classification
    )

    return {
        "answer": answer,
        "order_id": str(order.id),
        "status": order.status,
        "payment_status": order.payment_status,
        "eta_seconds": rider_info.get("eta_seconds"),
        "delay_classification": delay_classification,
        "grounded": True,
        "llm_mode": llm_mode,
        "tool_calls": tool_calls,
    }
