import uuid
from dataclasses import dataclass
from typing import Callable

import jwt
from fastapi import Depends, Query, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.core.errors import AppError
from app.core.security import decode_access_token
from app.db.models import UserRole
from app.db.redis_store import RedisStore

bearer_scheme = HTTPBearer(auto_error=False)


@dataclass
class AuthActor:
    user_id: uuid.UUID
    role: str
    rider_id: uuid.UUID | None = None
    restaurant_id: uuid.UUID | None = None


def get_redis_store(request: Request) -> RedisStore:
    store = getattr(request.app.state, "redis_store", None)
    if store is None:
        raise AppError(503, "REDIS_UNAVAILABLE", "Redis store is not initialized")
    return store


def _parse_token_to_actor(token: str) -> AuthActor:
    try:
        payload = decode_access_token(token)
    except jwt.ExpiredSignatureError as exc:
        raise AppError(401, "TOKEN_EXPIRED", "Authentication token has expired") from exc
    except jwt.InvalidTokenError as exc:
        raise AppError(401, "INVALID_TOKEN", "Authentication token is invalid") from exc

    sub = payload.get("sub")
    role = payload.get("role")
    if not sub or not role:
        raise AppError(401, "INVALID_TOKEN", "Authentication token is missing required claims")

    try:
        user_uuid = uuid.UUID(str(sub))
    except ValueError as exc:
        raise AppError(401, "INVALID_TOKEN", "Invalid token subject identifier") from exc

    rider_id = uuid.UUID(str(payload["rider_id"])) if payload.get("rider_id") else None
    restaurant_id = (
        uuid.UUID(str(payload["restaurant_id"])) if payload.get("restaurant_id") else None
    )
    return AuthActor(user_id=user_uuid, role=str(role), rider_id=rider_id, restaurant_id=restaurant_id)


async def get_current_actor(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
) -> AuthActor:
    if credentials is None or not credentials.credentials:
        raise AppError(401, "AUTHENTICATION_REQUIRED", "Missing Bearer authorization token")
    return _parse_token_to_actor(credentials.credentials)


async def get_stream_actor(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    token: str | None = Query(default=None, description="JWT token for EventSource clients"),
) -> AuthActor:
    raw = credentials.credentials if (credentials and credentials.credentials) else token
    if not raw:
        raise AppError(401, "AUTHENTICATION_REQUIRED", "Missing Bearer token or ?token query parameter")
    return _parse_token_to_actor(raw)


def require_roles(*allowed_roles: UserRole) -> Callable:
    allowed = {r.value for r in allowed_roles}

    async def _checker(actor: AuthActor = Depends(get_current_actor)) -> AuthActor:
        if actor.role not in allowed:
            raise AppError(
                403,
                "FORBIDDEN",
                f"Role '{actor.role}' is not authorized to access this resource",
                details={"required_roles": sorted(allowed)},
            )
        return actor

    return _checker
