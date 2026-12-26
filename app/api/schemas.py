from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from pydantic import BaseModel, Field, field_validator

from app.db.models import UserRole


# --- Auth ---

class RegisterRequest(BaseModel):
    email: str = Field(..., min_length=3, max_length=255)
    name: str = Field(..., min_length=1, max_length=120)
    password: str = Field(..., min_length=6, max_length=128)
    role: UserRole = Field(default=UserRole.CUSTOMER)
    # Optional role-specific fields
    lat: float | None = Field(default=None, ge=-90, le=90)
    lng: float | None = Field(default=None, ge=-180, le=180)
    restaurant_name: str | None = Field(default=None, max_length=160)
    rider_capacity: int = Field(default=2, ge=1, le=10)


class LoginRequest(BaseModel):
    email: str
    password: str


class AuthResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    user_id: UUID
    role: str
    email: str
    name: str
    rider_id: UUID | None = None
    restaurant_id: UUID | None = None


# --- Orders ---

class OrderItem(BaseModel):
    name: str = Field(..., min_length=1, max_length=120)
    quantity: int = Field(default=1, ge=1, le=50)
    price: Decimal = Field(..., ge=0)


class LatLng(BaseModel):
    lat: float = Field(..., ge=-90, le=90)
    lng: float = Field(..., ge=-180, le=180)


class CreateOrderRequest(BaseModel):
    restaurant_id: UUID
    items: list[OrderItem] = Field(default_factory=list)
    total: Decimal | None = Field(default=None, ge=0)
    dropoff_lat: float | None = Field(default=None, ge=-90, le=90)
    dropoff_lng: float | None = Field(default=None, ge=-180, le=180)
    dropoff: LatLng | None = None
    delivery_address: str | None = Field(default=None, max_length=300)
    notes: str | None = Field(default=None, max_length=500)
    prep_time_minutes: int = Field(default=10, ge=1, le=120)

    @field_validator("items")
    @classmethod
    def check_items_limit(cls, v: list[OrderItem]) -> list[OrderItem]:
        if len(v) > 100:
            raise ValueError("Order cannot contain more than 100 line items")
        return v


class UpdateOrderStatusRequest(BaseModel):
    status: str = Field(..., min_length=1, max_length=30)
    reason: str | None = Field(default=None, max_length=255)
    prep_time_minutes: int | None = Field(default=None, ge=1, le=120)


class OrderResponse(BaseModel):
    id: UUID
    customer_id: UUID
    restaurant_id: UUID
    rider_id: UUID | None = None
    status: str
    payment_status: str
    total: float
    surge_multiplier: float = 1.0
    is_batched: bool = False
    batch_group_id: UUID | None = None
    items: list[dict[str, Any]]
    pickup: LatLng
    dropoff: LatLng
    delivery_address: str | None = None
    notes: str | None = None
    prep_time_minutes: int
    eta_seconds: int | None = None
    rider_location: dict[str, Any] | None = None
    created_at: datetime
    updated_at: datetime
    paid_at: datetime | None = None
    accepted_at: datetime | None = None
    ready_at: datetime | None = None
    assigned_at: datetime | None = None
    picked_up_at: datetime | None = None
    delivered_at: datetime | None = None
    cancelled_at: datetime | None = None
    cancel_reason: str | None = None
    status_history: list[dict[str, Any]] = Field(default_factory=list)


# --- Riders ---

class RiderLocationRequest(BaseModel):
    lat: float = Field(..., ge=-90, le=90)
    lng: float = Field(..., ge=-180, le=180)
    heading: float | None = Field(default=None, ge=0, lt=360)
    speed_mps: float | None = Field(default=None, ge=0, le=60)


class OfferItem(BaseModel):
    offer_id: UUID
    order_id: UUID
    status: str
    attempt: int
    distance_km: float
    surge_multiplier: float
    is_batched: bool
    expires_at: datetime


class RiderOffersResponse(BaseModel):
    offers: list[OfferItem]


# --- Support & Eval ---

class SupportAskRequest(BaseModel):
    order_id: UUID
    question: str = Field(..., min_length=1, max_length=1000)


class EvalActorsRequest(BaseModel):
    riders: int = Field(default=0, ge=0, le=500)
    restaurants: int = Field(default=0, ge=0, le=100)
    customers: int = Field(default=0, ge=0, le=500)
    near: LatLng
    rider_capacity: int = Field(default=2, ge=1, le=10)


class EvalRiderActor(BaseModel):
    id: str
    token: str
    capacity: int


class EvalSimpleActor(BaseModel):
    id: str
    token: str


class EvalActorsResponse(BaseModel):
    riders: list[EvalRiderActor]
    restaurants: list[EvalSimpleActor]
    customers: list[EvalSimpleActor]
