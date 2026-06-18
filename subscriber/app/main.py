import json
import os
import random
import time
import asyncio
from contextlib import asynccontextmanager
from pathlib import Path

import redis.asyncio as redis
import uvicorn
from fastapi import FastAPI, HTTPException, Request, status
from pydantic import BaseModel, Field

from common.config import getenv, getenv_float, getenv_int, redis_url
from common.redis_keys import IDEMPOTENCY_KEY, SUBSCRIBERS_KEY
from common.webhook import REQUIRED_HEADERS, WEBHOOK_VERSION, timestamp_is_fresh, verify_signature


class SimulatorConfig(BaseModel):
    latency_ms: int = Field(ge=0, default=0)
    failure_rate: float = Field(ge=0.0, le=1.0, default=0.0)
    failure_status: int = Field(ge=400, le=599, default=503)
    forced_status: int | None = Field(default=None, ge=200, le=599)


redis_client: redis.Redis | None = None
config = SimulatorConfig(
    latency_ms=getenv_int("SUBSCRIBER_LATENCY_MS", 20),
    failure_rate=getenv_float("SUBSCRIBER_FAILURE_RATE", 0.0),
    failure_status=getenv_int("SUBSCRIBER_FAILURE_STATUS", 503),
    forced_status=None,
)
log_path = Path(getenv("PROCESSED_LOG_PATH", "/data/processed_events.log"))


@asynccontextmanager
async def lifespan(app: FastAPI):
    global redis_client
    redis_client = redis.from_url(redis_url(), decode_responses=True)
    await redis_client.ping()
    log_path.parent.mkdir(parents=True, exist_ok=True)
    yield
    await redis_client.aclose()


app = FastAPI(title="Webhook Subscriber Simulator", lifespan=lifespan)


async def _lookup_secret(subscriber_id: str | None) -> str | None:
    if subscriber_id and redis_client is not None:
        raw = await redis_client.hget(SUBSCRIBERS_KEY, subscriber_id)
        if raw:
            return json.loads(raw)["secret_key"]
    return os.getenv("SUBSCRIBER_SECRET_KEY")


async def _verify_request(request: Request, body: bytes) -> tuple[str, str]:
    missing = [name for name in REQUIRED_HEADERS if name not in request.headers]
    if "X-Webhook-Signature" in missing:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="missing signature")
    if missing:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=f"missing headers: {missing}")

    if request.headers["X-Webhook-Version"] != WEBHOOK_VERSION:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="unsupported webhook version")

    try:
        timestamp = int(request.headers["X-Webhook-Timestamp"])
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="invalid timestamp") from exc

    tolerance_seconds = getenv_int("WEBHOOK_TIMESTAMP_TOLERANCE_SECONDS", 300)
    if not timestamp_is_fresh(timestamp, tolerance_seconds):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="stale timestamp")

    subscriber_id = request.headers.get("X-Subscriber-ID")
    secret_key = await _lookup_secret(subscriber_id)
    if not secret_key:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="unknown subscriber secret")

    if not verify_signature(secret_key, body, request.headers["X-Webhook-Signature"]):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="invalid signature")

    return subscriber_id or "env-secret-subscriber", request.headers["X-Request-ID"]


async def _maybe_fail() -> int | None:
    if config.latency_ms:
        await asyncio.sleep(config.latency_ms / 1000)
    if config.forced_status is not None and config.forced_status >= 400:
        return config.forced_status
    if random.random() < config.failure_rate:
        return config.failure_status
    return None


@app.get("/health")
async def health() -> dict[str, str]:
    if redis_client is None:
        raise HTTPException(status_code=503, detail="redis not initialized")
    await redis_client.ping()
    return {"status": "ok"}


@app.get("/config", response_model=SimulatorConfig)
async def get_config() -> SimulatorConfig:
    return config


@app.post("/config", response_model=SimulatorConfig)
async def update_config(update: SimulatorConfig) -> SimulatorConfig:
    global config
    config = update
    return config


@app.post("/webhook")
async def receive_webhook(request: Request) -> dict[str, str | bool]:
    if redis_client is None:
        raise HTTPException(status_code=503, detail="redis not initialized")

    body = await request.body()
    subscriber_id, request_id = await _verify_request(request, body)

    failure_status = await _maybe_fail()
    if failure_status is not None:
        raise HTTPException(status_code=failure_status, detail="simulated subscriber failure")

    idempotency_key = IDEMPOTENCY_KEY.format(request_id=request_id)
    first_seen = await redis_client.set(idempotency_key, "1", ex=86400, nx=True)
    if not first_seen:
        return {"status": "duplicate", "processed": False, "request_id": request_id}

    with log_path.open("a", encoding="utf-8") as handle:
        handle.write(
            json.dumps(
                {
                    "ts": int(time.time()),
                    "subscriber_id": subscriber_id,
                    "request_id": request_id,
                    "body": body.decode("utf-8"),
                },
                separators=(",", ":"),
                sort_keys=True,
            )
            + "\n"
        )
    return {"status": "processed", "processed": True, "request_id": request_id}


if __name__ == "__main__":
    uvicorn.run("app.main:app", host="0.0.0.0", port=8000, log_level="info")
