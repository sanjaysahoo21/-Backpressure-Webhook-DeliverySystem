import json
import secrets
import time
import uuid
from contextlib import asynccontextmanager

import redis.asyncio as redis
import uvicorn
from fastapi import FastAPI, HTTPException, status
from pydantic import AnyHttpUrl, BaseModel

from common.config import getenv, getenv_bool, redis_url
from common.redis_keys import SUBSCRIBERS_KEY


class SubscriberCreate(BaseModel):
    url: AnyHttpUrl


class Subscriber(BaseModel):
    subscriber_id: str
    url: str
    secret_key: str
    created_at: int


redis_client: redis.Redis | None = None


async def _find_by_url(url: str) -> Subscriber | None:
    assert redis_client is not None
    raw_items = await redis_client.hgetall(SUBSCRIBERS_KEY)
    for raw in raw_items.values():
        item = Subscriber.model_validate(json.loads(raw))
        if item.url == url:
            return item
    return None


async def _create_subscriber(url: str) -> Subscriber:
    assert redis_client is not None
    existing = await _find_by_url(url)
    if existing is not None:
        return existing
    subscriber = Subscriber(
        subscriber_id=str(uuid.uuid4()),
        url=url,
        secret_key=secrets.token_urlsafe(32),
        created_at=int(time.time()),
    )
    await redis_client.hset(SUBSCRIBERS_KEY, subscriber.subscriber_id, subscriber.model_dump_json())
    return subscriber


async def _seed_default_subscribers() -> None:
    if not getenv_bool("REGISTER_DEFAULT_SUBSCRIBERS", True):
        return
    raw_urls = getenv("DEFAULT_SUBSCRIBER_URLS", "http://subscriber-simulator:8000/webhook")
    for raw_url in raw_urls.split(","):
        url = raw_url.strip()
        if url:
            await _create_subscriber(url)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global redis_client
    redis_client = redis.from_url(redis_url(), decode_responses=True)
    await redis_client.ping()
    await _seed_default_subscribers()
    yield
    await redis_client.aclose()


app = FastAPI(title="Webhook Admin API", lifespan=lifespan)


@app.get("/health")
async def health() -> dict[str, str]:
    if redis_client is None:
        raise HTTPException(status_code=503, detail="redis not initialized")
    await redis_client.ping()
    return {"status": "ok"}


@app.post("/subscribers", response_model=Subscriber, status_code=status.HTTP_201_CREATED)
async def register_subscriber(request: SubscriberCreate) -> Subscriber:
    return await _create_subscriber(str(request.url))


@app.get("/subscribers", response_model=list[Subscriber])
async def list_subscribers() -> list[Subscriber]:
    if redis_client is None:
        raise HTTPException(status_code=503, detail="redis not initialized")
    raw_items = await redis_client.hgetall(SUBSCRIBERS_KEY)
    return [Subscriber.model_validate(json.loads(raw)) for raw in raw_items.values()]


@app.delete("/subscribers/{subscriber_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_subscriber(subscriber_id: str) -> None:
    if redis_client is None:
        raise HTTPException(status_code=503, detail="redis not initialized")
    deleted = await redis_client.hdel(SUBSCRIBERS_KEY, subscriber_id)
    if deleted == 0:
        raise HTTPException(status_code=404, detail="subscriber not found")


if __name__ == "__main__":
    uvicorn.run("app.main:app", host="0.0.0.0", port=8000, log_level="info")
