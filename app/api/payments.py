from typing import Any

from fastapi import APIRouter, Depends, Header, Request
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_redis_store
from app.db.redis_store import RedisStore
from app.db.session import get_db
from app.services.payments import process_payment_webhook

router = APIRouter(prefix="/api/payments", tags=["Payments"])


@router.post("/webhook")
async def payment_webhook(
    request: Request,
    x_signature: str | None = Header(default=None, alias="X-Signature"),
    session: AsyncSession = Depends(get_db),
    redis_store: RedisStore = Depends(get_redis_store),
) -> dict[str, Any]:
    """Receive signed payment webhook events from mock payment provider.

    Expects header: X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>
    """
    raw_body = await request.body()
    return await process_payment_webhook(
        raw_body=raw_body,
        signature_header=x_signature,
        session=session,
        redis_store=redis_store,
    )
