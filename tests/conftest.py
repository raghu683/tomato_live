import os
import uuid

os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://tomato:tomato@127.0.0.1:5432/tomato_live")
os.environ.setdefault("REDIS_URL", "redis://127.0.0.1:6379/0")
os.environ.setdefault("ENABLE_EVAL_HOOKS", "true")
os.environ.setdefault("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test")
os.environ.setdefault("RUN_EMBEDDED_WORKER", "false")
os.environ.setdefault("RATE_LIMIT_ENABLED", "true")
os.environ.setdefault("RATE_LIMIT_DEFAULT_PER_MINUTE", "1000")
os.environ.setdefault("RATE_LIMIT_LOCATION_PER_MINUTE", "2000")

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text

from app.core.config import get_settings
from app.core.security import sign_webhook_payload
from app.db.redis_store import RedisStore, create_redis_client
from app.db.session import close_db, get_engine, get_session_factory, init_db
from app.main import create_app


@pytest_asyncio.fixture(scope="session", autouse=True)
async def setup_database():
    get_settings.cache_clear()
    await init_db()
    yield
    await close_db()


@pytest_asyncio.fixture(autouse=True)
async def clean_state():
    """Isolate every test by resetting Redis and truncating Postgres tables."""
    redis_client = create_redis_client()
    await redis_client.flushdb()
    await redis_client.aclose()

    async with get_engine().begin() as conn:
        await conn.execute(
            text(
                "TRUNCATE TABLE order_assignments, dispatch_offers, order_status_history, "
                "payment_events, idempotency_keys, orders, riders, restaurants, users CASCADE"
            )
        )
    yield


@pytest_asyncio.fixture
async def redis_store():
    client = create_redis_client()
    store = RedisStore(client)
    yield store
    await client.aclose()


@pytest_asyncio.fixture
async def app_instance(redis_store):
    app = create_app()
    app.state.redis = redis_store.client
    app.state.redis_store = redis_store
    yield app


@pytest_asyncio.fixture
async def client(app_instance):
    transport = ASGITransport(app=app_instance)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac


@pytest_asyncio.fixture
async def db_session():
    factory = get_session_factory()
    async with factory() as session:
        yield session


def make_webhook_request(order_id: str, amount: float, event_id: str | None = None, event_type: str = "payment.succeeded", ts: int | None = None, secret: str = "whsec_aiopen_r2_test"):
    import json

    body = json.dumps(
        {
            "id": event_id or f"evt_{uuid.uuid4().hex}",
            "type": event_type,
            "data": {"order_id": order_id, "amount": amount},
        }
    ).encode("utf-8")
    sig = sign_webhook_payload(secret, body, timestamp=ts)
    return body, {"Content-Type": "application/json", "X-Signature": sig}


async def provision_actors(client: AsyncClient, riders: int = 2, restaurants: int = 1, customers: int = 1, capacity: int = 2, lat: float = 12.9716, lng: float = 77.5946):
    resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": riders,
            "restaurants": restaurants,
            "customers": customers,
            "near": {"lat": lat, "lng": lng},
            "rider_capacity": capacity,
        },
    )
    assert resp.status_code == 200, resp.text
    return resp.json()


async def create_paid_order(client: AsyncClient, customer_token: str, restaurant_id: str, total: float = 25.0, dropoff: dict | None = None, idem_key: str | None = None):
    payload = {
        "restaurant_id": restaurant_id,
        "items": [{"name": "Margherita Pizza", "quantity": 1, "price": total}],
        "dropoff": dropoff or {"lat": 12.9816, "lng": 77.6046},
    }
    resp = await client.post(
        "/api/orders",
        headers={
            "Authorization": f"Bearer {customer_token}",
            "Idempotency-Key": idem_key or f"idem-{uuid.uuid4().hex}",
        },
        json=payload,
    )
    assert resp.status_code == 201, resp.text
    order = resp.json()
    body, wh_headers = make_webhook_request(order["id"], order["total"])
    wh = await client.post("/api/payments/webhook", content=body, headers=wh_headers)
    assert wh.status_code == 200, wh.text
    return order
