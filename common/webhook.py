import hmac
import json
import time
import uuid
from hashlib import sha256
from typing import Any


WEBHOOK_VERSION = "v1"
SIGNATURE_PREFIX = "sha256="
REQUIRED_HEADERS = (
    "X-Webhook-Signature",
    "X-Webhook-Timestamp",
    "X-Request-ID",
    "X-Webhook-Version",
    "X-Delivery-Attempt",
)


def canonical_json_bytes(value: Any) -> bytes:
    return json.dumps(value, separators=(",", ":"), sort_keys=True).encode("utf-8")


def sign_payload(secret_key: str, payload: bytes) -> str:
    digest = hmac.new(secret_key.encode("utf-8"), msg=payload, digestmod=sha256).hexdigest()
    return f"{SIGNATURE_PREFIX}{digest}"


def build_headers(
    *,
    secret_key: str,
    payload: bytes,
    request_id: str,
    attempt: int,
    timestamp: int | None = None,
    version: str = WEBHOOK_VERSION,
) -> dict[str, str]:
    ts = int(time.time()) if timestamp is None else timestamp
    return {
        "X-Request-ID": request_id,
        "X-Webhook-Timestamp": str(ts),
        "X-Delivery-Attempt": str(attempt),
        "X-Webhook-Version": version,
        "X-Webhook-Signature": sign_payload(secret_key, payload),
        "Content-Type": "application/json",
    }


def is_uuid4(value: str) -> bool:
    try:
        parsed = uuid.UUID(value, version=4)
    except ValueError:
        return False
    return str(parsed) == value


def verify_signature(secret_key: str, payload: bytes, received_signature: str) -> bool:
    expected = sign_payload(secret_key, payload)
    return hmac.compare_digest(expected, received_signature)


def timestamp_is_fresh(timestamp: int, tolerance_seconds: int, now: int | None = None) -> bool:
    current = int(time.time()) if now is None else now
    return abs(current - timestamp) <= tolerance_seconds
