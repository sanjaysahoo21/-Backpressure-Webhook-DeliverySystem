import asyncio
import csv
import json
import logging
import os
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

import httpx
import redis.asyncio as redis
import uvicorn
from fastapi import FastAPI, HTTPException
from redis.exceptions import ResponseError

from common.config import getenv, getenv_float, getenv_int, redis_url
from common.redis_keys import (
    DEAD_LETTER_STREAM,
    DELIVERED_KEY,
    DELIVERY_ATTEMPT_KEY,
    DELIVERY_REQUEST_KEY,
    STREAM_NAME,
    SUBSCRIBERS_KEY,
)
from common.webhook import build_headers


Strategy = Literal["rate_limiting", "admission_control", "load_shedding"]
VALID_STRATEGIES = {"rate_limiting", "admission_control", "load_shedding"}


@dataclass
class DeliveryTask:
    stream_id: str
    payload: dict[str, Any]
    payload_bytes: bytes
    subscriber: dict[str, Any]


@dataclass
class SubscriberState:
    subscriber_id: str
    url: str
    queue: asyncio.Queue[DeliveryTask] = field(default_factory=asyncio.Queue)
    tokens: float = 0.0
    last_refill: float = field(default_factory=time.monotonic)
    consecutive_failures: int = 0
    shedding: bool = False
    worker: asyncio.Task | None = None


@dataclass
class EventState:
    total: int
    completed: int = 0


class Dispatcher:
    def __init__(self) -> None:
        raw_strategy = getenv("BACKPRESSURE_STRATEGY", "rate_limiting")
        if raw_strategy not in VALID_STRATEGIES:
            raise ValueError(f"unsupported BACKPRESSURE_STRATEGY={raw_strategy}")

        self.strategy: Strategy = raw_strategy  # type: ignore[assignment]
        self.group = getenv("CONSUMER_GROUP", "webhook_dispatchers")
        self.consumer = getenv("CONSUMER_NAME", f"dispatcher-{uuid.uuid4()}")
        self.batch_size = getenv_int("DISPATCH_BATCH_SIZE", 10)
        self.max_attempts = getenv_int("MAX_DELIVERY_ATTEMPTS", 5)
        self.pending_idle_ms = getenv_int("PENDING_IDLE_MS", 30000)
        self.retry_base_seconds = getenv_float("RETRY_BASE_SECONDS", 0.5)
        self.rate_limit_capacity = getenv_float("RATE_LIMIT_CAPACITY", 20.0)
        self.rate_limit_refill_per_second = getenv_float("RATE_LIMIT_REFILL_PER_SECOND", 5.0)
        self.high_water_mark = getenv_int("ADMISSION_HIGH_WATER_MARK", 100)
        self.low_water_mark = getenv_int("ADMISSION_LOW_WATER_MARK", 30)
        self.failure_threshold = getenv_int("LOAD_SHEDDING_FAILURE_THRESHOLD", 3)
        self.log_interval_seconds = getenv_float("QUEUE_LOG_INTERVAL_SECONDS", 2.0)
        self.queue_log_path = Path(getenv("QUEUE_LOG_PATH", "/data/dispatcher_queue_depths.csv"))

        self.redis: redis.Redis | None = None
        self.http: httpx.AsyncClient | None = None
        self.subscribers: dict[str, SubscriberState] = {}
        self.event_states: dict[str, EventState] = {}
        self.admission_paused = False
        self.running = True
        self.ready = False

    async def start(self) -> None:
        logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")
        self.redis = redis.from_url(redis_url(), decode_responses=True)
        await self.redis.ping()
        self.http = httpx.AsyncClient(timeout=httpx.Timeout(10.0, connect=3.0))
        await self._ensure_consumer_group()
        self.queue_log_path.parent.mkdir(parents=True, exist_ok=True)
        self._ensure_queue_log_header()
        asyncio.create_task(self._log_queue_depths())
        self.ready = True
        logging.info("dispatcher started strategy=%s consumer=%s", self.strategy, self.consumer)

        try:
            while self.running:
                await self._refresh_subscribers()
                await self._recover_pending_messages()
                if self._should_pause_for_admission_control():
                    await asyncio.sleep(0.2)
                    continue
                await self._read_new_messages()
                await asyncio.sleep(0)
        finally:
            if self.http is not None:
                await self.http.aclose()
            if self.redis is not None:
                await self.redis.aclose()

    async def _ensure_consumer_group(self) -> None:
        assert self.redis is not None
        try:
            await self.redis.xgroup_create(STREAM_NAME, self.group, id="0", mkstream=True)
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def _refresh_subscribers(self) -> None:
        assert self.redis is not None
        raw_items = await self.redis.hgetall(SUBSCRIBERS_KEY)
        active_ids = set()
        for subscriber_id, raw in raw_items.items():
            subscriber = json.loads(raw)
            active_ids.add(subscriber_id)
            if subscriber_id not in self.subscribers:
                self._create_subscriber_state(subscriber)
            else:
                self.subscribers[subscriber_id].url = subscriber["url"]

        for subscriber_id in list(self.subscribers):
            if subscriber_id not in active_ids:
                logging.info("subscriber removed id=%s", subscriber_id)
                state = self.subscribers.pop(subscriber_id)
                if state.worker is not None:
                    state.worker.cancel()

    def _create_subscriber_state(self, subscriber: dict[str, Any]) -> SubscriberState:
        state = SubscriberState(
            subscriber_id=subscriber["subscriber_id"],
            url=subscriber["url"],
            tokens=self.rate_limit_capacity,
        )
        state.worker = asyncio.create_task(self._subscriber_worker(state))
        self.subscribers[state.subscriber_id] = state
        logging.info("registered subscriber worker id=%s url=%s", state.subscriber_id, state.url)
        return state

    async def _read_new_messages(self) -> None:
        assert self.redis is not None
        response = await self.redis.xreadgroup(
            self.group,
            self.consumer,
            streams={STREAM_NAME: ">"},
            count=self.batch_size,
            block=1000,
        )
        await self._handle_stream_response(response)

    async def _recover_pending_messages(self) -> None:
        assert self.redis is not None
        try:
            response = await self.redis.xautoclaim(
                STREAM_NAME,
                self.group,
                self.consumer,
                min_idle_time=self.pending_idle_ms,
                start_id="0-0",
                count=self.batch_size,
            )
        except ResponseError:
            return

        messages = response[1] if len(response) > 1 else []
        if messages:
            logging.warning("recovered pending messages count=%s", len(messages))
            await self._handle_messages(messages)

    async def _handle_stream_response(self, response: list[Any]) -> None:
        for _stream_name, messages in response:
            await self._handle_messages(messages)

    async def _handle_messages(self, messages: list[Any]) -> None:
        for stream_id, fields in messages:
            if stream_id in self.event_states:
                continue
            await self._enqueue_event(stream_id, fields)

    async def _enqueue_event(self, stream_id: str, fields: dict[str, str]) -> None:
        assert self.redis is not None
        raw_event = fields.get("event")
        if raw_event is None:
            await self.redis.xack(STREAM_NAME, self.group, stream_id)
            return

        try:
            payload = json.loads(raw_event)
        except json.JSONDecodeError:
            await self.redis.xadd(DEAD_LETTER_STREAM, {"stream_id": stream_id, "reason": "invalid_json"})
            await self.redis.xack(STREAM_NAME, self.group, stream_id)
            return

        subscribers = await self.redis.hgetall(SUBSCRIBERS_KEY)
        tasks: list[DeliveryTask] = []
        for subscriber_id, raw_subscriber in subscribers.items():
            if await self.redis.exists(DELIVERED_KEY.format(stream_id=stream_id, subscriber_id=subscriber_id)):
                continue

            state = self.subscribers.get(subscriber_id)
            subscriber = json.loads(raw_subscriber)
            if state is None:
                state = self._create_subscriber_state(subscriber)
            if self.strategy == "load_shedding" and state and state.shedding and payload.get("priority") != "critical":
                await self.redis.xadd(
                    DEAD_LETTER_STREAM,
                    {
                        "stream_id": stream_id,
                        "subscriber_id": subscriber_id,
                        "reason": "load_shed_normal_priority",
                    },
                )
                logging.warning("load_shedding dropped stream_id=%s subscriber_id=%s", stream_id, subscriber_id)
                continue

            tasks.append(
                DeliveryTask(
                    stream_id=stream_id,
                    payload=payload,
                    payload_bytes=raw_event.encode("utf-8"),
                    subscriber=subscriber,
                )
            )

        if not tasks:
            await self.redis.xack(STREAM_NAME, self.group, stream_id)
            return

        self.event_states[stream_id] = EventState(total=len(tasks))
        for task in tasks:
            state = self.subscribers.get(task.subscriber["subscriber_id"])
            if state is not None:
                await state.queue.put(task)

    async def _subscriber_worker(self, state: SubscriberState) -> None:
        while True:
            task = await state.queue.get()
            try:
                if self.strategy == "rate_limiting":
                    await self._wait_for_token(state)
                await self._deliver(task, state)
            finally:
                state.queue.task_done()

    async def _wait_for_token(self, state: SubscriberState) -> None:
        while True:
            self._refill_tokens(state)
            if state.tokens >= 1:
                state.tokens -= 1
                return
            logging.info("rate_limiting delayed subscriber_id=%s queue_depth=%s", state.subscriber_id, state.queue.qsize())
            await asyncio.sleep(0.2)

    def _refill_tokens(self, state: SubscriberState) -> None:
        now = time.monotonic()
        elapsed = now - state.last_refill
        state.tokens = min(
            self.rate_limit_capacity,
            state.tokens + elapsed * self.rate_limit_refill_per_second,
        )
        state.last_refill = now

    async def _deliver(self, task: DeliveryTask, state: SubscriberState) -> None:
        assert self.redis is not None
        assert self.http is not None
        subscriber_id = task.subscriber["subscriber_id"]
        request_id = await self._request_id_for(task.stream_id, subscriber_id)
        attempt_key = DELIVERY_ATTEMPT_KEY.format(stream_id=task.stream_id, subscriber_id=subscriber_id)
        attempt = await self.redis.incr(attempt_key)
        await self.redis.expire(attempt_key, 604800)

        headers = build_headers(
            secret_key=task.subscriber["secret_key"],
            payload=task.payload_bytes,
            request_id=request_id,
            attempt=attempt,
        )
        headers["X-Subscriber-ID"] = subscriber_id

        try:
            response = await self.http.post(task.subscriber["url"], content=task.payload_bytes, headers=headers)
        except httpx.HTTPError as exc:
            logging.warning("delivery exception stream_id=%s subscriber_id=%s error=%s", task.stream_id, subscriber_id, exc)
            await self._retry_or_dead_letter(task, state, attempt, "http_exception")
            return

        if 200 <= response.status_code < 300:
            state.consecutive_failures = 0
            state.shedding = False
            await self.redis.set(
                DELIVERED_KEY.format(stream_id=task.stream_id, subscriber_id=subscriber_id),
                "1",
                ex=604800,
            )
            await self._mark_event_complete(task.stream_id)
            return

        if response.status_code == 429 or response.status_code >= 500:
            state.consecutive_failures += 1
            if self.strategy == "load_shedding" and state.consecutive_failures >= self.failure_threshold:
                state.shedding = True
                logging.warning("load_shedding active subscriber_id=%s failures=%s", subscriber_id, state.consecutive_failures)
            await self._retry_or_dead_letter(task, state, attempt, f"status_{response.status_code}")
            return

        await self.redis.xadd(
            DEAD_LETTER_STREAM,
            {
                "stream_id": task.stream_id,
                "subscriber_id": subscriber_id,
                "reason": f"permanent_status_{response.status_code}",
                "body": response.text[:500],
            },
        )
        await self._mark_event_complete(task.stream_id)

    async def _request_id_for(self, stream_id: str, subscriber_id: str) -> str:
        assert self.redis is not None
        key = DELIVERY_REQUEST_KEY.format(stream_id=stream_id, subscriber_id=subscriber_id)
        existing = await self.redis.get(key)
        if existing:
            return existing
        request_id = str(uuid.uuid4())
        was_set = await self.redis.set(key, request_id, ex=604800, nx=True)
        if was_set:
            return request_id
        return await self.redis.get(key)

    async def _retry_or_dead_letter(
        self,
        task: DeliveryTask,
        state: SubscriberState,
        attempt: int,
        reason: str,
    ) -> None:
        assert self.redis is not None
        subscriber_id = task.subscriber["subscriber_id"]
        if attempt >= self.max_attempts:
            await self.redis.xadd(
                DEAD_LETTER_STREAM,
                {
                    "stream_id": task.stream_id,
                    "subscriber_id": subscriber_id,
                    "reason": f"max_attempts_{reason}",
                },
            )
            await self._mark_event_complete(task.stream_id)
            return

        delay = min(30.0, self.retry_base_seconds * (2 ** max(0, attempt - 1)))
        logging.info(
            "retry scheduled stream_id=%s subscriber_id=%s attempt=%s delay=%.2fs reason=%s",
            task.stream_id,
            subscriber_id,
            attempt + 1,
            delay,
            reason,
        )
        await asyncio.sleep(delay)
        await state.queue.put(task)

    async def _mark_event_complete(self, stream_id: str) -> None:
        assert self.redis is not None
        state = self.event_states.get(stream_id)
        if state is None:
            return
        state.completed += 1
        if state.completed >= state.total:
            await self.redis.xack(STREAM_NAME, self.group, stream_id)
            self.event_states.pop(stream_id, None)
            logging.info("acked stream_id=%s", stream_id)

    def _should_pause_for_admission_control(self) -> bool:
        if self.strategy != "admission_control" or not self.subscribers:
            return False

        max_depth = max(state.queue.qsize() for state in self.subscribers.values())
        if self.admission_paused:
            if max_depth <= self.low_water_mark:
                self.admission_paused = False
                logging.info("admission_control resumed max_queue_depth=%s", max_depth)
        elif max_depth >= self.high_water_mark:
            self.admission_paused = True
            logging.warning("admission_control paused max_queue_depth=%s", max_depth)
        return self.admission_paused

    def _ensure_queue_log_header(self) -> None:
        if self.queue_log_path.exists():
            return
        with self.queue_log_path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow(["ts", "strategy", "subscriber_id", "queue_depth", "tokens", "shedding", "failures"])

    async def _log_queue_depths(self) -> None:
        while True:
            await asyncio.sleep(self.log_interval_seconds)
            with self.queue_log_path.open("a", newline="", encoding="utf-8") as handle:
                writer = csv.writer(handle)
                for state in self.subscribers.values():
                    writer.writerow(
                        [
                            int(time.time()),
                            self.strategy,
                            state.subscriber_id,
                            state.queue.qsize(),
                            round(state.tokens, 3),
                            int(state.shedding),
                            state.consecutive_failures,
                        ]
                    )


dispatcher = Dispatcher()
health_app = FastAPI(title="Webhook Dispatcher Health")


@health_app.get("/health")
async def health() -> dict[str, Any]:
    if not dispatcher.ready or dispatcher.redis is None:
        raise HTTPException(status_code=503, detail="dispatcher not ready")
    await dispatcher.redis.ping()
    return {
        "status": "ok",
        "strategy": dispatcher.strategy,
        "admission_paused": dispatcher.admission_paused,
        "subscribers": {
            subscriber_id: {
                "queue_depth": state.queue.qsize(),
                "shedding": state.shedding,
                "failures": state.consecutive_failures,
            }
            for subscriber_id, state in dispatcher.subscribers.items()
        },
    }


async def run_health_server() -> None:
    config = uvicorn.Config(health_app, host="0.0.0.0", port=8000, log_level="warning")
    server = uvicorn.Server(config)
    await server.serve()


async def main() -> None:
    asyncio.create_task(run_health_server())
    await dispatcher.start()


if __name__ == "__main__":
    asyncio.run(main())
