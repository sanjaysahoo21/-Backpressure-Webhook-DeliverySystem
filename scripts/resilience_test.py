import argparse
import subprocess
import time
import uuid

import httpx


def post_event(client: httpx.Client, producer_url: str, index: int) -> str:
    response = client.post(
        f"{producer_url}/events",
        json={
            "event_type": "resilience.test",
            "priority": "critical",
            "payload": {"test_run": str(uuid.uuid4()), "index": index},
        },
    )
    response.raise_for_status()
    return response.json()["message_id"]


def main() -> None:
    parser = argparse.ArgumentParser(description="Crash the dispatcher while events are in flight.")
    parser.add_argument("--producer-url", default="http://localhost:8001")
    parser.add_argument("--compose-file", default="docker-compose.yml")
    parser.add_argument("--wait-after-kill", type=int, default=20)
    args = parser.parse_args()

    with httpx.Client(timeout=10) as client:
        message_ids = [post_event(client, args.producer_url, index) for index in range(10)]
    print(f"published={message_ids}")
    time.sleep(1)
    subprocess.run(["docker", "compose", "-f", args.compose_file, "kill", "dispatcher"], check=True)
    print("dispatcher killed; compose restart policy should bring it back")
    time.sleep(args.wait_after_kill)
    subprocess.run(["docker", "compose", "-f", args.compose_file, "ps", "dispatcher"], check=True)
    print("check ./data/subscriber-*/processed_events.log and Redis pending entries for final proof")


if __name__ == "__main__":
    main()
