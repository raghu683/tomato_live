from app.core.errors import AppError
from app.db.models import OrderStatus, PaymentStatus, UserRole

# Explicit legal transition graph (M2)
ALLOWED_TRANSITIONS: dict[OrderStatus, set[OrderStatus]] = {
    OrderStatus.PLACED: {OrderStatus.ACCEPTED, OrderStatus.CANCELLED},
    OrderStatus.ACCEPTED: {OrderStatus.READY, OrderStatus.CANCELLED},
    OrderStatus.READY: {OrderStatus.PICKED_UP, OrderStatus.CANCELLED},
    OrderStatus.PICKED_UP: {OrderStatus.DELIVERED},
    OrderStatus.DELIVERED: set(),
    OrderStatus.CANCELLED: set(),
}

# Which roles may perform each target transition
TRANSITION_ROLES: dict[tuple[OrderStatus, OrderStatus], set[UserRole]] = {
    (OrderStatus.PLACED, OrderStatus.ACCEPTED): {UserRole.RESTAURANT, UserRole.ADMIN},
    (OrderStatus.PLACED, OrderStatus.CANCELLED): {
        UserRole.CUSTOMER,
        UserRole.RESTAURANT,
        UserRole.ADMIN,
    },
    (OrderStatus.ACCEPTED, OrderStatus.READY): {UserRole.RESTAURANT, UserRole.ADMIN},
    (OrderStatus.ACCEPTED, OrderStatus.CANCELLED): {
        UserRole.CUSTOMER,
        UserRole.RESTAURANT,
        UserRole.ADMIN,
    },
    (OrderStatus.READY, OrderStatus.PICKED_UP): {UserRole.RIDER, UserRole.ADMIN},
    (OrderStatus.READY, OrderStatus.CANCELLED): {UserRole.RESTAURANT, UserRole.ADMIN},
    (OrderStatus.PICKED_UP, OrderStatus.DELIVERED): {UserRole.RIDER, UserRole.ADMIN},
}


def validate_transition(
    current_status: str,
    target_status: str,
    role: str,
    payment_status: str,
) -> tuple[OrderStatus, OrderStatus]:
    try:
        current = OrderStatus(current_status)
    except ValueError as exc:
        raise AppError(409, "INVALID_CURRENT_STATUS", f"Unknown order status: {current_status}") from exc

    try:
        target = OrderStatus(target_status)
    except ValueError as exc:
        raise AppError(
            422,
            "INVALID_TARGET_STATUS",
            f"Unsupported target status: {target_status}",
            details={"allowed_statuses": [s.value for s in OrderStatus]},
        ) from exc

    if current == target:
        raise AppError(
            409,
            "INVALID_STATE_TRANSITION",
            f"Order is already in status {current.value}",
            details={"from": current.value, "to": target.value},
        )

    allowed = ALLOWED_TRANSITIONS.get(current, set())
    if target not in allowed:
        raise AppError(
            409,
            "INVALID_STATE_TRANSITION",
            f"Cannot transition order from {current.value} to {target.value}",
            details={
                "from": current.value,
                "to": target.value,
                "allowed_next": sorted(s.value for s in allowed),
            },
        )

    try:
        user_role = UserRole(role)
    except ValueError as exc:
        raise AppError(403, "FORBIDDEN", f"Invalid role: {role}") from exc

    allowed_roles = TRANSITION_ROLES.get((current, target), set())
    if user_role not in allowed_roles:
        raise AppError(
            403,
            "FORBIDDEN",
            f"Role '{role}' is not permitted to transition order from {current.value} to {target.value}",
            details={"allowed_roles": sorted(r.value for r in allowed_roles)},
        )

    # M6: Payment must succeed before a restaurant can accept the order
    if target == OrderStatus.ACCEPTED and payment_status != PaymentStatus.SUCCEEDED.value:
        raise AppError(
            409,
            "PAYMENT_REQUIRED",
            "Order cannot be accepted before payment has succeeded",
            details={"payment_status": payment_status},
        )

    return current, target
