import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import text

from app.api import auth, eval_hooks, orders, payments, riders, support
from app.core.config import get_settings
from app.core.errors import register_exception_handlers
from app.core.rate_limit import RateLimitMiddleware
from app.db.redis_store import RedisStore, create_redis_client
from app.db.session import close_db, get_engine, init_db
from app.worker.dispatch_worker import DispatchWorker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("tomato.api")


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    await init_db()

    redis_client = create_redis_client()
    redis_store = RedisStore(redis_client)
    app.state.redis = redis_client
    app.state.redis_store = redis_store

    worker: DispatchWorker | None = None
    if settings.run_embedded_worker:
        worker = DispatchWorker(redis_store)
        await worker.start_background_tasks()
        app.state.dispatch_worker = worker
        logger.info("Embedded async dispatch worker started")

    yield

    if worker is not None:
        await worker.stop_background_tasks()
    await redis_client.aclose()
    await close_db()


def create_app() -> FastAPI:
    settings = get_settings()
    app = FastAPI(
        title=settings.app_name,
        version="1.0.0",
        description=(
            "High-concurrency order dispatch, Redis GEO rider tracking, real-time SSE ETA updates, "
            "signed HMAC payment webhooks, and grounded AI support backend."
        ),
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
        lifespan=lifespan,
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.add_middleware(RateLimitMiddleware)
    register_exception_handlers(app)

    app.include_router(auth.router)
    app.include_router(orders.router)
    app.include_router(riders.router)
    app.include_router(payments.router)
    app.include_router(support.router)
    app.include_router(eval_hooks.router)

    @app.get("/health", tags=["Health"])
    async def health() -> dict:
        db_ok = False
        redis_ok = False
        queue_depth = -1
        try:
            async with get_engine().connect() as conn:
                await conn.execute(text("SELECT 1"))
                db_ok = True
        except Exception:
            pass
        try:
            store: RedisStore = app.state.redis_store
            await store.client.ping()
            redis_ok = True
            queue_depth = await store.queue_depth()
        except Exception:
            pass

        return {
            "status": "ok" if (db_ok and redis_ok) else "degraded",
            "database": db_ok,
            "redis": redis_ok,
            "dispatch_queue_depth": queue_depth,
            "eval_hooks_enabled": settings.enable_eval_hooks,
            "embedded_worker": settings.run_embedded_worker,
        }

    return app


app = create_app()
