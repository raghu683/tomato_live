import math


EARTH_RADIUS_KM = 6371.0088


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Great-circle distance between two lat/lng coordinates in kilometers."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lng2 - lng1)
    a = (
        math.sin(dphi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    )
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))
    return EARTH_RADIUS_KM * c


def bearing_degrees(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Initial compass bearing from point 1 to point 2 in degrees [0, 360)."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dlambda = math.radians(lng2 - lng1)
    x = math.sin(dlambda) * math.cos(phi2)
    y = math.cos(phi1) * math.sin(phi2) - math.sin(phi1) * math.cos(phi2) * math.cos(
        dlambda
    )
    return (math.degrees(math.atan2(x, y)) + 360.0) % 360.0


def angular_diff_degrees(a: float, b: float) -> float:
    diff = abs(a - b) % 360.0
    return 360.0 - diff if diff > 180.0 else diff


def estimate_eta_seconds(
    distance_km: float,
    speed_kmh: float = 24.0,
    pickup_buffer_seconds: int = 0,
    min_seconds: int = 30,
) -> int:
    """Estimate travel time in seconds using urban road-factor multiplier (1.28x straight line)."""
    road_km = max(0.0, distance_km) * 1.28
    effective_speed = max(speed_kmh, 8.0)
    travel_seconds = (road_km / effective_speed) * 3600.0
    return max(min_seconds, int(round(travel_seconds + pickup_buffer_seconds)))


def compute_order_eta_seconds(
    order_status: str,
    pickup_lat: float,
    pickup_lng: float,
    dropoff_lat: float,
    dropoff_lng: float,
    rider_lat: float | None,
    rider_lng: float | None,
    default_speed_kmh: float = 24.0,
    prep_buffer_seconds: int = 300,
) -> int | None:
    """Compute sensible ETA seconds from current order status and live rider position."""
    if order_status in ("DELIVERED", "CANCELLED"):
        return 0

    pickup_to_dropoff_km = haversine_km(pickup_lat, pickup_lng, dropoff_lat, dropoff_lng)

    if order_status == "PLACED":
        return estimate_eta_seconds(
            pickup_to_dropoff_km,
            default_speed_kmh,
            pickup_buffer_seconds=prep_buffer_seconds + 240,
        )

    if order_status == "ACCEPTED":
        return estimate_eta_seconds(
            pickup_to_dropoff_km,
            default_speed_kmh,
            pickup_buffer_seconds=prep_buffer_seconds + 120,
        )

    if order_status == "READY":
        if rider_lat is not None and rider_lng is not None:
            rider_to_pickup = haversine_km(rider_lat, rider_lng, pickup_lat, pickup_lng)
            return estimate_eta_seconds(
                rider_to_pickup + pickup_to_dropoff_km,
                default_speed_kmh,
                pickup_buffer_seconds=90,
            )
        return estimate_eta_seconds(
            pickup_to_dropoff_km,
            default_speed_kmh,
            pickup_buffer_seconds=180,
        )

    if order_status == "PICKED_UP":
        if rider_lat is not None and rider_lng is not None:
            rider_to_dropoff = haversine_km(rider_lat, rider_lng, dropoff_lat, dropoff_lng)
            return estimate_eta_seconds(
                rider_to_dropoff, default_speed_kmh, pickup_buffer_seconds=30
            )
        return estimate_eta_seconds(
            pickup_to_dropoff_km, default_speed_kmh, pickup_buffer_seconds=30
        )

    return None


def is_batch_compatible(
    existing_pickup: tuple[float, float],
    existing_dropoff: tuple[float, float],
    new_pickup: tuple[float, float],
    new_dropoff: tuple[float, float],
    pickup_radius_km: float = 1.5,
    max_detour_km: float = 2.5,
) -> tuple[bool, float]:
    """Check whether two orders can be batched efficiently onto one rider route.

    Returns (compatible, extra_detour_km).
    """
    pickup_gap = haversine_km(
        existing_pickup[0], existing_pickup[1], new_pickup[0], new_pickup[1]
    )
    if pickup_gap > pickup_radius_km:
        return False, round(pickup_gap, 3)

    d1_direct = haversine_km(
        existing_pickup[0], existing_pickup[1], existing_dropoff[0], existing_dropoff[1]
    )
    # Route option A: P1 -> P2 -> D1 -> D2
    route_a = (
        pickup_gap
        + haversine_km(new_pickup[0], new_pickup[1], existing_dropoff[0], existing_dropoff[1])
        + haversine_km(existing_dropoff[0], existing_dropoff[1], new_dropoff[0], new_dropoff[1])
    )
    # Route option B: P1 -> P2 -> D2 -> D1
    route_b = (
        pickup_gap
        + haversine_km(new_pickup[0], new_pickup[1], new_dropoff[0], new_dropoff[1])
        + haversine_km(new_dropoff[0], new_dropoff[1], existing_dropoff[0], existing_dropoff[1])
    )
    d2_direct = haversine_km(new_pickup[0], new_pickup[1], new_dropoff[0], new_dropoff[1])
    best_combined = min(route_a, route_b)
    # Detour is extra distance over serving the longer leg plus pickup gap
    detour = max(0.0, best_combined - max(d1_direct, d2_direct))
    return detour <= max_detour_km, round(detour, 3)


def zone_key(lat: float, lng: float, precision_deg: float = 0.05) -> str:
    """Coarse ~5km spatial grid bucket for surge demand/supply tracking."""
    lat_bucket = int(math.floor(lat / precision_deg))
    lng_bucket = int(math.floor(lng / precision_deg))
    return f"z:{lat_bucket}:{lng_bucket}"
