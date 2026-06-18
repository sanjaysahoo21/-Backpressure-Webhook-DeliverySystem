import os
import time
import uuid

import httpx

from common.webhook import build_headers


ADMIN_URL = os.getenv("ADMIN_URL", "http://localhost:8002")
SUBSCRIBER_URL = os.getenv("SUBSCRIBER_URL", "http://localhost:8003/webhook")
SUBSCRIBER_INTERNAL_URL = os.getenv("SUBSCRIBER_INTERNAL_URL", "http://subscriber-simulator:8000/webhook")


def register_attack_subscriber(client: httpx.Client) -> tuple[str, str]:
    response = client.post(f"{ADMIN_URL}/subscribers", json={"url": SUBSCRIBER_INTERNAL_URL})
    response.raise_for_status()
    data = response.json()
    return data["subscriber_id"], data["secret_key"]


def reset_simulator(client: httpx.Client) -> None:
    try:
        client.post(
            SUBSCRIBER_URL.replace("/webhook", "/config"),
            json={"latency_ms": 0, "failure_rate": 0.0, "failure_status": 503, "forced_status": None},
            timeout=5,
        )
    except httpx.HTTPError:
        pass


def signed_headers(secret: str, subscriber_id: str, body: bytes, **overrides: object) -> dict[str, str]:
    headers = build_headers(
        secret_key=secret,
        payload=body,
        request_id=str(overrides.get("request_id") or uuid.uuid4()),
        attempt=int(overrides.get("attempt") or 1),
        timestamp=int(overrides.get("timestamp") or time.time()),
        version=str(overrides.get("version") or "v1"),
    )
    headers["X-Subscriber-ID"] = subscriber_id
    return headers


def expect(name: str, actual: int, allowed: set[int]) -> None:
    print(f"{name}: status={actual} expected={sorted(allowed)}")
    if actual not in allowed:
        raise AssertionError(f"{name} returned {actual}, expected one of {sorted(allowed)}")


def main() -> None:
    with httpx.Client(timeout=20) as client:
        subscriber_id, secret = register_attack_subscriber(client)
        reset_simulator(client)

        original = b'{"attack":"tamper","ok":true}'
        tampered = b'{"attack":"tamper","ok":false}'
        response = client.post(SUBSCRIBER_URL, content=tampered, headers=signed_headers(secret, subscriber_id, original))
        expect("tampered body", response.status_code, {401, 403})

        stale_body = b'{"attack":"replay"}'
        response = client.post(
            SUBSCRIBER_URL,
            content=stale_body,
            headers=signed_headers(secret, subscriber_id, stale_body, timestamp=int(time.time()) - 600),
        )
        expect("stale timestamp", response.status_code, {400})

        missing_sig_body = b'{"attack":"missing-signature"}'
        headers = signed_headers(secret, subscriber_id, missing_sig_body)
        headers.pop("X-Webhook-Signature")
        response = client.post(SUBSCRIBER_URL, content=missing_sig_body, headers=headers)
        expect("missing signature", response.status_code, {401, 403})

        wrong_version_body = b'{"attack":"wrong-version"}'
        response = client.post(
            SUBSCRIBER_URL,
            content=wrong_version_body,
            headers=signed_headers(secret, subscriber_id, wrong_version_body, version="v2"),
        )
        expect("wrong version", response.status_code, {400})

        flood_body = b'{"attack":"id-flood"}'
        request_id = str(uuid.uuid4())
        flood_headers = signed_headers(secret, subscriber_id, flood_body, request_id=request_id)
        statuses = [
            client.post(SUBSCRIBER_URL, content=flood_body, headers=flood_headers).status_code
            for _ in range(1000)
        ]
        first, rest = statuses[0], statuses[1:]
        print(f"id flood: first={first} duplicates_ok={all(status == 200 for status in rest)} total={len(statuses)}")
        if first != 200 or any(status != 200 for status in rest):
            raise AssertionError("id flood did not return 200 for first and duplicate requests")

    print("all attacks produced expected responses")


if __name__ == "__main__":
    main()
