import time
import uuid
from fastapi import Request
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import Response

from app.core.config import get_settings
from app.core.errors import error_response


_SLIDING_WINDOW_LUA = """
local key = KEYS[1]
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]

redis.call('ZREMRANGEBYSCORE', key, 0, now - window)
local count = redis.call('ZCARD', key)
if count >= limit then
    local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
    local retry_after = window
    if oldest[2] then
        retry_after = math.max(1, math.ceil((tonumber(oldest[2]) + window) - now))
    end
    return {0, 0, retry_after}
end
redis.call('ZADD', key, now, member)
redis.call('EXPIRE', key, math.ceil(window) + 5)
return {1, limit - count - 1, 0}
"""


class RateLimitMiddleware(BaseHTTPMiddleware):
    """Redis sliding-window rate limiter with fail-open safety if Redis hiccups."""

    EXEMPT_PATHS = {"/health", "/docs", "/redoc", "/openapi.json"}

    async def dispatch(self, request: Request, call_next) -> Response:
        request_id = request.headers.get("X-Request-ID") or uuid.uuid4().hex
        request.state.request_id = request_id

        settings = get_settings()
        path = request.url.path

        if (
            not settings.rate_limit_enabled
            or path in self.EXEMPT_PATHS
            or path.startswith("/api/eval/")
            or path == "/api/payments/webhook"
            or path.endswith("/track")
        ):
            response = await call_next(request)
            response.headers["X-Request-ID"] = request_id
            return response

        redis_client = getattr(request.app.state, "redis", None)
        if redis_client is None:
            response = await call_next(request)
            response.headers["X-Request-ID"] = request_id
            return response

        client_ip = request.client.host if request.client else "unknown"
        is_location = path.endswith("/location")
        limit = (
            settings.rate_limit_location_per_minute
            if is_location
            else settings.rate_limit_default_per_minute
        )
        bucket = "loc" if is_location else "api"
        auth_header = request.headers.get("Authorization", "")
        identity = client_ip
        if auth_header.startswith("Bearer "):
            identity = f"tok:{auth_header[-16:]}"

        key = f"rl:{bucket}:{identity}"
        now = time.time()
        window = 60.0

        try:
            allowed, remaining, retry_after = await redis_client.eval(
                _SLIDING_WINDOW_LUA, 1, key, now, window, limit, f"{now}:{uuid.uuid4().hex[:8]}"
            )
        except Exception:
            response = await call_next(request)
            response.headers["X-Request-ID"] = request_id
            return response

        if int(allowed) == 0:
            return error_response(
                request=request,
                status_code=429,
                code="RATE_LIMITED",
                message="Too many requests. Please slow down and retry.",
                details={"limit_per_minute": limit, "retry_after_seconds": int(retry_after)},
                headers={
                    "Retry-After": str(int(retry_after)),
                    "X-RateLimit-Limit": str(limit),
                    "X-RateLimit-Remaining": "0",
                    "X-Request-ID": request_id,
                },
            )

        response = await call_next(request)
        response.headers["X-Request-ID"] = request_id
        response.headers["X-RateLimit-Limit"] = str(limit)
        response.headers["X-RateLimit-Remaining"] = str(int(remaining))
        return response
