import random
import uuid

from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_redis_store
from app.api.schemas import (
    EvalActorsRequest,
    EvalActorsResponse,
    EvalRiderActor,
    EvalSimpleActor,
)
from app.core.config import get_settings
from app.core.errors import AppError
from app.core.security import create_access_token, hash_password
from app.db.models import Restaurant, Rider, User, UserRole, utcnow
from app.db.redis_store import RedisStore
from app.db.session import get_db

router = APIRouter(prefix="/api/eval", tags=["Eval Hooks"])


@router.post("/actors", response_model=EvalActorsResponse)
async def create_eval_actors(
    payload: EvalActorsRequest,
    session: AsyncSession = Depends(get_db),
    redis_store: RedisStore = Depends(get_redis_store),
) -> EvalActorsResponse:
    """Automated evaluation hook to provision riders, restaurants, and customers near a point.

    Gated by ENABLE_EVAL_HOOKS environment flag.
    """
    settings = get_settings()
    if not settings.enable_eval_hooks:
        raise AppError(404, "NOT_FOUND", "Evaluation hooks are disabled on this deployment")

    batch_tag = uuid.uuid4().hex[:8]
    # Precompute password hash once for fast bulk actor creation (100+ riders in <50ms)
    shared_pw_hash = hash_password(f"eval-{batch_tag}")
    now = utcnow()

    rider_actors: list[EvalRiderActor] = []
    restaurant_actors: list[EvalSimpleActor] = []
    customer_actors: list[EvalSimpleActor] = []
    riders_to_seed: list[tuple[str, float, float, int]] = []

    for i in range(payload.riders):
        lat = payload.near.lat + random.uniform(-0.008, 0.008)
        lng = payload.near.lng + random.uniform(-0.008, 0.008)
        user = User(
            email=f"eval-rider-{batch_tag}-{i}@tomato.test",
            name=f"Eval Rider {i}",
            role=UserRole.RIDER.value,
            password_hash=shared_pw_hash,
        )
        session.add(user)
        await session.flush()

        rider = Rider(
            user_id=user.id,
            name=f"Eval Rider {i}",
            capacity=payload.rider_capacity,
            active_orders=0,
            is_online=True,
            last_lat=lat,
            last_lng=lng,
            last_seen_at=now,
        )
        session.add(rider)
        await session.flush()

        token = create_access_token(
            subject=str(user.id),
            role=UserRole.RIDER.value,
            extra_claims={"rider_id": str(rider.id)},
        )
        rider_actors.append(EvalRiderActor(id=str(rider.id), token=token, capacity=rider.capacity))
        riders_to_seed.append((str(rider.id), lat, lng, rider.capacity))

    for i in range(payload.restaurants):
        lat = payload.near.lat + random.uniform(-0.004, 0.004)
        lng = payload.near.lng + random.uniform(-0.004, 0.004)
        user = User(
            email=f"eval-rest-{batch_tag}-{i}@tomato.test",
            name=f"Eval Restaurant {i}",
            role=UserRole.RESTAURANT.value,
            password_hash=shared_pw_hash,
        )
        session.add(user)
        await session.flush()

        rest = Restaurant(
            user_id=user.id,
            name=f"Eval Kitchen {i}",
            lat=lat,
            lng=lng,
            is_open=True,
        )
        session.add(rest)
        await session.flush()

        token = create_access_token(
            subject=str(user.id),
            role=UserRole.RESTAURANT.value,
            extra_claims={"restaurant_id": str(rest.id)},
        )
        restaurant_actors.append(EvalSimpleActor(id=str(rest.id), token=token))

    for i in range(payload.customers):
        user = User(
            email=f"eval-cust-{batch_tag}-{i}@tomato.test",
            name=f"Eval Customer {i}",
            role=UserRole.CUSTOMER.value,
            password_hash=shared_pw_hash,
        )
        session.add(user)
        await session.flush()

        token = create_access_token(
            subject=str(user.id),
            role=UserRole.CUSTOMER.value,
        )
        customer_actors.append(EvalSimpleActor(id=str(user.id), token=token))

    await session.commit()

    # Seed eval riders directly into Redis GEO + heartbeat so they are immediately dispatchable
    for rid, lat, lng, cap in riders_to_seed:
        await redis_store.update_rider_location(
            rider_id=rid,
            lat=lat,
            lng=lng,
            capacity=cap,
            active_orders=0,
        )

    return EvalActorsResponse(
        riders=rider_actors,
        restaurants=restaurant_actors,
        customers=customer_actors,
    )
