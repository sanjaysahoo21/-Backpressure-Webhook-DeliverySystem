import time
import uuid

from common.webhook import build_headers, is_uuid4, sign_payload, timestamp_is_fresh, verify_signature


def test_sign_payload_uses_sha256_prefix_and_verifies() -> None:
    payload = b'{"event":"created"}'
    signature = sign_payload("secret", payload)

    assert signature.startswith("sha256=")
    assert verify_signature("secret", payload, signature)
    assert not verify_signature("secret", b'{"event":"changed"}', signature)


def test_build_headers_contains_required_values() -> None:
    request_id = str(uuid.uuid4())
    headers = build_headers(
        secret_key="secret",
        payload=b"{}",
        request_id=request_id,
        attempt=3,
        timestamp=123,
    )

    assert headers["X-Request-ID"] == request_id
    assert headers["X-Webhook-Timestamp"] == "123"
    assert headers["X-Delivery-Attempt"] == "3"
    assert headers["X-Webhook-Version"] == "v1"
    assert headers["X-Webhook-Signature"].startswith("sha256=")


def test_timestamp_window_and_uuid4_validation() -> None:
    now = int(time.time())

    assert timestamp_is_fresh(now, tolerance_seconds=300, now=now)
    assert not timestamp_is_fresh(now - 600, tolerance_seconds=300, now=now)
    assert is_uuid4(str(uuid.uuid4()))
    assert not is_uuid4(str(uuid.uuid1()))
