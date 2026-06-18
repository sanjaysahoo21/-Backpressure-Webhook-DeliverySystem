import argparse
import asyncio
import random
import time
import uuid

import httpx


async def send_event(client: httpx.AsyncClient, producer_url: str, critical_ratio: float) -> int:
    priority = "critical" if random.random() < critical_ratio else "normal"
    payload = {
        "event_type": "order.created",
        "priority": priority,
        "payload": {
            "order_id": str(uuid.uuid4()),
            "amount": round(random.uniform(10, 500), 2),
        },
    }
    response = await client.post(f"{producer_url}/events", json=payload)
    return response.status_code


async def run(args: argparse.Namespace) -> None:
    interval = 1 / args.rate
    deadline = time.monotonic() + args.duration
    sent = 0
    failures = 0
    async with httpx.AsyncClient(timeout=10) as client:
        while time.monotonic() < deadline:
            started = time.monotonic()
            status = await send_event(client, args.producer_url, args.critical_ratio)
            sent += 1
            if status != 201:
                failures += 1
            await asyncio.sleep(max(0, interval - (time.monotonic() - started)))
    print(f"sent={sent} failures={failures} duration={args.duration}s rate={args.rate}/s")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Send sustained traffic to the event producer.")
    parser.add_argument("--producer-url", default="http://localhost:8001")
    parser.add_argument("--duration", type=int, default=60)
    parser.add_argument("--rate", type=float, default=50)
    parser.add_argument("--critical-ratio", type=float, default=0.1)
    return parser.parse_args()


if __name__ == "__main__":
    asyncio.run(run(parse_args()))
