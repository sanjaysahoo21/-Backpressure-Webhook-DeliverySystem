import json
from contextlib import asynccontextmanager
from typing import Any, Literal

import redis.asyncio as redis
import uvicorn
from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel, Field

from common.config import redis_url
from common.redis_keys import STREAM_NAME


class EventIn(BaseModel):
    event_type: str = Field(min_length=1)
    payload: dict[str, Any]
    priority: Literal["critical", "normal"] = "normal"


class EventCreated(BaseModel):
    stream: str
    message_id: str


redis_client: redis.Redis | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global redis_client
    redis_client = redis.from_url(redis_url(), decode_responses=True)
    await redis_client.ping()
    yield
    await redis_client.aclose()


app = FastAPI(title="Webhook Event Producer", lifespan=lifespan)


@app.get("/health")
async def health() -> dict[str, str]:
    if redis_client is None:
        raise HTTPException(status_code=503, detail="redis not initialized")
    await redis_client.ping()
    return {"status": "ok"}


@app.post("/events", response_model=EventCreated, status_code=status.HTTP_201_CREATED)
async def create_event(event: EventIn) -> EventCreated:
    if redis_client is None:
        raise HTTPException(status_code=503, detail="redis not initialized")
    encoded = json.dumps(event.model_dump(), separators=(",", ":"), sort_keys=True)
    message_id = await redis_client.xadd(STREAM_NAME, {"event": encoded})
    return EventCreated(stream=STREAM_NAME, message_id=message_id)


if __name__ == "__main__":
    uvicorn.run("app.main:app", host="0.0.0.0", port=8000, log_level="info")
