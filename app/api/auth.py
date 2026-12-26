import uuid

from fastapi import APIRouter, Depends, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import AuthActor, get_current_actor
from app.api.schemas import AuthResponse, LoginRequest, RegisterRequest
from app.core.errors import AppError
from app.core.security import create_access_token, hash_password, verify_password
from app.db.models import Restaurant, Rider, User, UserRole
from app.db.session import get_db

router = APIRouter(prefix="/api/auth", tags=["Auth"])


@router.post("/register", response_model=AuthResponse, status_code=status.HTTP_201_CREATED)
async def register(payload: RegisterRequest, session: AsyncSession = Depends(get_db)) -> AuthResponse:
    email = payload.email.strip().lower()
    existing = await session.scalar(select(User).where(User.email == email))
    if existing is not None:
        raise AppError(409, "EMAIL_ALREADY_EXISTS", "An account with this email already exists")

    user = User(
        email=email,
        name=payload.name.strip(),
        role=payload.role.value,
        password_hash=hash_password(payload.password),
    )
    session.add(user)
    await session.flush()

    rider_id: uuid.UUID | None = None
    restaurant_id: uuid.UUID | None = None
    extra_claims: dict[str, str] = {}

    if payload.role == UserRole.RESTAURANT:
        rest = Restaurant(
            user_id=user.id,
            name=(payload.restaurant_name or payload.name).strip(),
            lat=payload.lat if payload.lat is not None else 12.9716,
            lng=payload.lng if payload.lng is not None else 77.5946,
        )
        session.add(rest)
        await session.flush()
        restaurant_id = rest.id
        extra_claims["restaurant_id"] = str(rest.id)
    elif payload.role == UserRole.RIDER:
        rider = Rider(
            user_id=user.id,
            name=payload.name.strip(),
            capacity=payload.rider_capacity,
            active_orders=0,
            is_online=False,
        )
        session.add(rider)
        await session.flush()
        rider_id = rider.id
        extra_claims["rider_id"] = str(rider.id)

    await session.commit()

    token = create_access_token(subject=str(user.id), role=user.role, extra_claims=extra_claims)
    return AuthResponse(
        access_token=token,
        user_id=user.id,
        role=user.role,
        email=user.email,
        name=user.name,
        rider_id=rider_id,
        restaurant_id=restaurant_id,
    )


@router.post("/login", response_model=AuthResponse)
async def login(payload: LoginRequest, session: AsyncSession = Depends(get_db)) -> AuthResponse:
    email = payload.email.strip().lower()
    user = await session.scalar(select(User).where(User.email == email))
    if user is None or not verify_password(payload.password, user.password_hash):
        raise AppError(401, "INVALID_CREDENTIALS", "Invalid email or password")

    rider_id: uuid.UUID | None = None
    restaurant_id: uuid.UUID | None = None
    extra_claims: dict[str, str] = {}

    if user.role == UserRole.RIDER.value:
        rider = await session.scalar(select(Rider).where(Rider.user_id == user.id))
        if rider:
            rider_id = rider.id
            extra_claims["rider_id"] = str(rider.id)
    elif user.role == UserRole.RESTAURANT.value:
        rest = await session.scalar(select(Restaurant).where(Restaurant.user_id == user.id))
        if rest:
            restaurant_id = rest.id
            extra_claims["restaurant_id"] = str(rest.id)

    token = create_access_token(subject=str(user.id), role=user.role, extra_claims=extra_claims)
    return AuthResponse(
        access_token=token,
        user_id=user.id,
        role=user.role,
        email=user.email,
        name=user.name,
        rider_id=rider_id,
        restaurant_id=restaurant_id,
    )


@router.get("/me")
async def me(
    actor: AuthActor = Depends(get_current_actor),
    session: AsyncSession = Depends(get_db),
) -> dict:
    user = await session.scalar(select(User).where(User.id == actor.user_id))
    if user is None:
        raise AppError(404, "USER_NOT_FOUND", "User not found")
    return {
        "user_id": str(user.id),
        "email": user.email,
        "name": user.name,
        "role": user.role,
        "rider_id": str(actor.rider_id) if actor.rider_id else None,
        "restaurant_id": str(actor.restaurant_id) if actor.restaurant_id else None,
    }
