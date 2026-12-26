import pytest


@pytest.mark.asyncio
async def test_register_login_me_and_roles(client):
    reg = await client.post(
        "/api/auth/register",
        json={
            "email": "alice@example.com",
            "name": "Alice",
            "password": "password123",
            "role": "customer",
        },
    )
    assert reg.status_code == 201
    data = reg.json()
    assert data["role"] == "customer"
    token = data["access_token"]

    me = await client.get("/api/auth/me", headers={"Authorization": f"Bearer {token}"})
    assert me.status_code == 200
    assert me.json()["email"] == "alice@example.com"

    # Duplicate email returns consistent error envelope
    dup = await client.post(
        "/api/auth/register",
        json={
            "email": "alice@example.com",
            "name": "Alice Dup",
            "password": "password123",
            "role": "customer",
        },
    )
    assert dup.status_code == 409
    err = dup.json()["error"]
    assert err["code"] == "EMAIL_ALREADY_EXISTS"
    assert "message" in err
    assert "request_id" in err

    # Login works
    login = await client.post(
        "/api/auth/login",
        json={"email": "alice@example.com", "password": "password123"},
    )
    assert login.status_code == 200
    assert login.json()["user_id"] == data["user_id"]

    # Bad password fails with consistent format
    bad = await client.post(
        "/api/auth/login",
        json={"email": "alice@example.com", "password": "wrong"},
    )
    assert bad.status_code == 401
    assert bad.json()["error"]["code"] == "INVALID_CREDENTIALS"


@pytest.mark.asyncio
async def test_consistent_error_format_for_auth_and_validation(client):
    # Unauthenticated request
    r = await client.get("/api/auth/me")
    assert r.status_code == 401
    assert set(r.json()["error"].keys()) >= {"code", "message", "details", "request_id"}

    # Invalid JWT
    r2 = await client.get("/api/auth/me", headers={"Authorization": "Bearer not.a.jwt"})
    assert r2.status_code == 401
    assert r2.json()["error"]["code"] == "INVALID_TOKEN"

    # Validation error (missing required fields)
    r3 = await client.post("/api/auth/register", json={"email": "x"})
    assert r3.status_code == 422
    assert r3.json()["error"]["code"] == "VALIDATION_ERROR"
    assert isinstance(r3.json()["error"]["details"]["errors"], list)


@pytest.mark.asyncio
async def test_openapi_docs_and_eval_actors_contract(client):
    docs = await client.get("/docs")
    assert docs.status_code == 200
    spec = await client.get("/openapi.json")
    assert spec.status_code == 200
    paths = spec.json()["paths"]
    for expected in [
        "/api/orders",
        "/api/orders/{order_id}",
        "/api/orders/{order_id}/status",
        "/api/orders/{order_id}/track",
        "/api/riders/{rider_id}/location",
        "/api/riders/{rider_id}/offers",
        "/api/riders/{rider_id}/offers/{offer_id}/accept",
        "/api/payments/webhook",
        "/api/support/ask",
        "/api/eval/actors",
    ]:
        assert expected in paths, f"Missing path {expected}"

    # Verify exact eval/actors contract
    ev = await client.post(
        "/api/eval/actors",
        json={
            "riders": 3,
            "restaurants": 2,
            "customers": 2,
            "near": {"lat": 12.97, "lng": 77.59},
            "rider_capacity": 3,
        },
    )
    assert ev.status_code == 200
    body = ev.json()
    assert len(body["riders"]) == 3
    assert len(body["restaurants"]) == 2
    assert len(body["customers"]) == 2
    for r in body["riders"]:
        assert set(r.keys()) == {"id", "token", "capacity"}
        assert r["capacity"] == 3
    for rest in body["restaurants"]:
        assert set(rest.keys()) == {"id", "token"}
    for cust in body["customers"]:
        assert set(cust.keys()) == {"id", "token"}
