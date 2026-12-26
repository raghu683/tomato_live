import hashlib
import hmac
import secrets
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import jwt

from app.core.config import get_settings


def hash_password(password: str) -> str:
    """Hash a password with scrypt using a per-user random salt."""
    salt = secrets.token_bytes(16)
    derived = hashlib.scrypt(
        password.encode("utf-8"),
        salt=salt,
        n=2**14,
        r=8,
        p=1,
        dklen=32,
    )
    return f"scrypt${salt.hex()}${derived.hex()}"


def verify_password(password: str, stored_hash: str) -> bool:
    try:
        algo, salt_hex, hash_hex = stored_hash.split("$", 2)
        if algo != "scrypt":
            return False
        salt = bytes.fromhex(salt_hex)
        expected = bytes.fromhex(hash_hex)
    except ValueError:
        return False

    derived = hashlib.scrypt(
        password.encode("utf-8"),
        salt=salt,
        n=2**14,
        r=8,
        p=1,
        dklen=32,
    )
    return hmac.compare_digest(derived, expected)


def create_access_token(
    subject: str,
    role: str,
    extra_claims: dict[str, Any] | None = None,
    expires_minutes: int | None = None,
) -> str:
    settings = get_settings()
    now = datetime.now(timezone.utc)
    ttl = expires_minutes if expires_minutes is not None else settings.jwt_expire_minutes
    payload: dict[str, Any] = {
        "sub": str(subject),
        "role": role,
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(minutes=ttl)).timestamp()),
    }
    if extra_claims:
        payload.update(extra_claims)
    return jwt.encode(payload, settings.secret_key, algorithm=settings.jwt_algorithm)


def decode_access_token(token: str) -> dict[str, Any]:
    settings = get_settings()
    return jwt.decode(token, settings.secret_key, algorithms=[settings.jwt_algorithm])


def sign_webhook_payload(secret: str, raw_body: bytes, timestamp: int | None = None) -> str:
    """Compute X-Signature header value: t=<unix>,v1=<hex HMAC-SHA256(secret, '<t>.<raw>')>."""
    ts = int(time.time()) if timestamp is None else int(timestamp)
    signed_content = f"{ts}.".encode("utf-8") + raw_body
    digest = hmac.new(secret.encode("utf-8"), signed_content, hashlib.sha256).hexdigest()
    return f"t={ts},v1={digest}"


def parse_signature_header(header: str) -> tuple[int, list[str]] | None:
    """Parse X-Signature header formatted as t=<unix>,v1=<hex>."""
    if not header:
        return None
    timestamp: int | None = None
    signatures: list[str] = []
    for part in header.split(","):
        part = part.strip()
        if "=" not in part:
            continue
        key, val = part.split("=", 1)
        key = key.strip()
        val = val.strip()
        if key == "t":
            try:
                timestamp = int(val)
            except ValueError:
                return None
        elif key == "v1" and val:
            signatures.append(val.lower())
    if timestamp is None or not signatures:
        return None
    return timestamp, signatures


def verify_webhook_signature(
    secret: str,
    raw_body: bytes,
    signature_header: str,
    tolerance_seconds: int = 300,
    now_ts: int | None = None,
) -> tuple[bool, str]:
    """Verify HMAC-SHA256 webhook signature and replay window.

    Returns (is_valid, error_code).
    """
    parsed = parse_signature_header(signature_header)
    if parsed is None:
        return False, "MALFORMED_WEBHOOK_SIGNATURE"

    ts, candidate_sigs = parsed
    current = int(time.time()) if now_ts is None else int(now_ts)
    if abs(current - ts) > tolerance_seconds:
        return False, "WEBHOOK_TIMESTAMP_OUT_OF_RANGE"

    signed_content = f"{ts}.".encode("utf-8") + raw_body
    expected_sig = hmac.new(
        secret.encode("utf-8"), signed_content, hashlib.sha256
    ).hexdigest()

    for candidate in candidate_sigs:
        if hmac.compare_digest(expected_sig, candidate):
            return True, ""

    return False, "INVALID_WEBHOOK_SIGNATURE"
