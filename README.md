# Backpressure-Aware Webhook Delivery System

A production-grade webhook delivery system built with **FastAPI**, **Redis Streams**, **HMAC-SHA256 signatures**, **idempotency guarantees**, and **three configurable backpressure strategies**. It dispatches events from a Redis Stream to registered subscriber endpoints with full retry, security, and crash-recovery support.

---

## Table of Contents

- [Architecture](#architecture)
- [Services & Ports](#services--ports)
- [Quick Start](#quick-start)
- [API Reference & Copy-Paste Endpoints](#api-reference--copy-paste-endpoints)
  - [Event Producer](#event-producer--localhost8001)
  - [Admin API](#admin-api--localhost8002)
  - [Subscriber Simulator](#subscriber-simulator--localhost8003)
  - [Dispatcher Health](#dispatcher-health--localhost8004)
  - [Redis Direct](#redis-direct-inspection)
- [Backpressure Strategies](#backpressure-strategies)
- [Security Model](#security-model)
- [Idempotency](#idempotency)
- [Crash Recovery](#crash-recovery)
- [Testing](#testing)
- [Redis Key Reference](#redis-key-reference)
- [Environment Variables](#environment-variables)
- [Project Structure](#project-structure)

---

## Architecture

```
External Client
     │
     ▼ POST /events
┌──────────────┐      XADD       ┌────────────────────┐
│ Event        │ ──────────────► │  Redis Stream      │
│ Producer     │                 │  webhook_events    │
│ :8001        │                 └────────────────────┘
└──────────────┘                          │
                                          │ XREADGROUP
┌──────────────┐                          ▼
│ Admin API    │  ──subscribers──► ┌────────────┐
│ :8002        │  ◄─secret key──   │ Dispatcher │
└──────────────┘                   │            │
                                   │ Signs POST │
                                   │ with HMAC  │
                                   └─────┬──────┘
                                         │ POST /webhook
                              ┌──────────▼───────────────┐
                              │ Subscriber Simulator(s)  │
                              │ :8003 (fast, 20ms)       │
                              │ :8005 (medium, 200ms)    │
                              │ :8006 (slow, 1000ms+10%) │
                              └──────────────────────────┘
```

**Key Patterns:**
- **Redis Streams** — persistent, consumer-group-backed queue; no event is lost on dispatcher crash
- **HMAC-SHA256** — every delivery is cryptographically signed; subscribers reject forged/tampered requests
- **Idempotency** — `X-Request-ID` is stable across retries; subscribers deduplicate with Redis `SET NX`
- **Backpressure** — rate limiting (token bucket), admission control (HWM/LWM), or load shedding (priority drop)

---

## Services & Ports

| Service | Local Port | Description |
|---|---|---|
| `event-producer` | **8001** | Accepts events, publishes to Redis Stream |
| `admin-api` | **8002** | Manages subscriber registrations |
| `subscriber-simulator` | **8003** | Fast subscriber (20 ms latency, 0% error) |
| `dispatcher` | **8004** | Health endpoint for the dispatcher worker |
| `subscriber-medium` | **8005** | Medium subscriber (200 ms, 2% error) |
| `subscriber-slow` | **8006** | Slow subscriber (1000 ms, 10% error) |
| `redis` | **6379** | Redis instance |

---

## Quick Start

```bash
# 1. Clone and enter the project
git clone <repo-url>
cd backpressure-webhook-system

# 2. Copy environment config
cp .env.example .env

# 3. Start all services (builds images automatically)
docker compose up --build

# Or run detached
docker compose up --build -d
```

All services define health checks. The dispatcher only starts after Redis, admin-api, and all three subscriber instances are healthy.

---

## API Reference & Copy-Paste Endpoints

### Event Producer — `localhost:8001`

#### `GET /health` — Health check
```bash
curl http://localhost:8001/health
```
Expected: `{"status":"ok"}`

---

#### `POST /events` — Publish a new event
```bash
curl -i -X POST http://localhost:8001/events \
  -H "Content-Type: application/json" \
  -d '{
    "event_type": "order.created",
    "payload": { "order_id": "xyz-123", "amount": 99.99 },
    "priority": "critical"
  }'
```
Expected response (`201 Created`):
```json
{ "stream": "webhook_events", "message_id": "1718700000000-0" }
```

**Fields:**
| Field | Type | Required | Values |
|---|---|---|---|
| `event_type` | string | ✅ | Any non-empty string |
| `payload` | object | ✅ | Any JSON object |
| `priority` | string | ❌ | `"critical"` or `"normal"` (default: `"normal"`) |

---

#### Batch — send multiple events quickly
```bash
for i in 1 2 3 4 5; do
  curl -s -X POST http://localhost:8001/events \
    -H "Content-Type: application/json" \
    -d "{\"event_type\":\"order.created\",\"payload\":{\"order_id\":\"order-$i\"},\"priority\":\"normal\"}" \
  && echo ""
done
```

---

### Admin API — `localhost:8002`

#### `GET /health` — Health check
```bash
curl http://localhost:8002/health
```

---

#### `POST /subscribers` — Register a new subscriber
```bash
curl -i -X POST http://localhost:8002/subscribers \
  -H "Content-Type: application/json" \
  -d '{ "url": "http://subscriber-simulator:8000/webhook" }'
```
Expected response (`201 Created`):
```json
{
  "subscriber_id": "a1b2c3d4-...",
  "url": "http://subscriber-simulator:8000/webhook",
  "secret_key": "abc123...",
  "created_at": 1718700000
}
```
> **Note:** The `secret_key` is auto-generated and stored in Redis. Save it if you need to sign requests manually.

---

#### `GET /subscribers` — List all registered subscribers
```bash
curl http://localhost:8002/subscribers
```
Expected: JSON array of subscriber objects.

---

#### `DELETE /subscribers/{subscriber_id}` — Remove a subscriber
```bash
# Replace <subscriber_id> with the actual ID from the list
curl -i -X DELETE http://localhost:8002/subscribers/<subscriber_id>
```
Expected: `204 No Content`

---

### Subscriber Simulator — `localhost:8003`

> The simulator accepts real webhook deliveries from the dispatcher and exposes a `/config` endpoint to dynamically change its behaviour for testing.

#### `GET /health` — Health check
```bash
curl http://localhost:8003/health
```

---

#### `GET /config` — View current simulator configuration
```bash
curl http://localhost:8003/config
```
```json
{ "latency_ms": 20, "failure_rate": 0.0, "failure_status": 503, "forced_status": null }
```

---

#### `POST /config` — Update simulator behaviour
```bash
# Make the simulator fail 30% of the time with 429
curl -X POST http://localhost:8003/config \
  -H "Content-Type: application/json" \
  -d '{ "latency_ms": 100, "failure_rate": 0.3, "failure_status": 429, "forced_status": null }'
```

```bash
# Force every request to return 503 (test load shedding)
curl -X POST http://localhost:8003/config \
  -H "Content-Type: application/json" \
  -d '{ "latency_ms": 0, "failure_rate": 0.0, "failure_status": 503, "forced_status": 503 }'
```

```bash
# Reset to healthy defaults
curl -X POST http://localhost:8003/config \
  -H "Content-Type: application/json" \
  -d '{ "latency_ms": 20, "failure_rate": 0.0, "failure_status": 503, "forced_status": null }'
```

**Config fields:**
| Field | Type | Description |
|---|---|---|
| `latency_ms` | int ≥ 0 | Artificial response delay in milliseconds |
| `failure_rate` | float 0–1 | Probability of returning an error status |
| `failure_status` | int 400–599 | HTTP status code used for random failures |
| `forced_status` | int or null | If set, every request returns this status regardless |

---

#### `POST /webhook` — Direct webhook endpoint (normally called by dispatcher)

The dispatcher hits this automatically. You can send a manually signed request for testing:
```bash
# This requires building the HMAC signature manually — use attack.py or the dispatcher instead.
# The endpoint will return:
#   401 — missing or invalid signature
#   400 — stale timestamp or wrong version
#   200 — processed (first time)  or  {"status":"duplicate"} (same X-Request-ID again)
```

> The same `/webhook` endpoint exists on port **8005** (subscriber-medium) and **8006** (subscriber-slow).

---

### Dispatcher Health — `localhost:8004`

#### `GET /health` — Dispatcher state & queue depths
```bash
curl http://localhost:8004/health
```
```json
{
  "status": "ok",
  "strategy": "rate_limiting",
  "admission_paused": false,
  "subscribers": {
    "a1b2c3d4-...": {
      "queue_depth": 3,
      "shedding": false,
      "failures": 0
    }
  }
}
```

---

### Redis Direct Inspection

```bash
# List all stream messages
docker compose exec redis redis-cli XRANGE webhook_events - +

# Count messages in stream
docker compose exec redis redis-cli XLEN webhook_events

# View pending (unacknowledged) messages
docker compose exec redis redis-cli XPENDING webhook_events webhook_dispatchers

# List all registered subscribers
docker compose exec redis redis-cli HGETALL webhook_subscribers

# View dead-letter stream
docker compose exec redis redis-cli XRANGE webhook_dead_letters - +

# Check idempotency keys
docker compose exec redis redis-cli KEYS "idempotency:*"

# Check delivery done markers
docker compose exec redis redis-cli KEYS "delivery_done:*"
```

---

## Backpressure Strategies

Set `BACKPRESSURE_STRATEGY` in your `.env` file or as an environment variable before starting:

```bash
# Rate Limiting (default) — token bucket per subscriber
BACKPRESSURE_STRATEGY=rate_limiting docker compose up --build

# Admission Control — pauses stream consumption at high-water mark
BACKPRESSURE_STRATEGY=admission_control docker compose up --build

# Load Shedding — drops normal-priority events when subscriber is failing
BACKPRESSURE_STRATEGY=load_shedding docker compose up --build
```

| Strategy | Behaviour | Best For |
|---|---|---|
| `rate_limiting` | Token bucket per subscriber. Delivery waits when tokens run out. Refills at `RATE_LIMIT_REFILL_PER_SECOND`. | Subscribers with known request quotas |
| `admission_control` | Stops reading from Redis Stream when any subscriber queue exceeds `ADMISSION_HIGH_WATER_MARK`. Resumes below `ADMISSION_LOW_WATER_MARK`. | When durability matters more than immediate processing |
| `load_shedding` | After `LOAD_SHEDDING_FAILURE_THRESHOLD` consecutive failures, drops `normal` priority events to the dead-letter stream. Critical events always proceed. | When critical events must survive severe overload |

See [RESULTS.md](RESULTS.md) for queue-depth plots and written analysis of each strategy.

---

## Security Model

Every webhook delivery includes five signed headers:

| Header | Description |
|---|---|
| `X-Webhook-Signature` | `sha256=<hmac-hex>` — HMAC-SHA256 over the raw request body |
| `X-Webhook-Timestamp` | Unix timestamp of the dispatch attempt |
| `X-Request-ID` | UUIDv4, stable across retries for the same event |
| `X-Webhook-Version` | Schema version — currently `v1` |
| `X-Delivery-Attempt` | Integer counter starting at 1, incremented on each retry |

The subscriber validates in order:
1. All 5 headers present → else `401`
2. `X-Webhook-Version == v1` → else `400`
3. `X-Webhook-Timestamp` within ±5 min → else `400` (replay attack prevention)
4. Recompute HMAC and compare with `hmac.compare_digest()` → else `401`
5. Check `X-Request-ID` idempotency → deduplicate silently

See [SECURITY.md](SECURITY.md) for the full attack test results.

---

## Idempotency

The dispatcher generates a single `X-Request-ID` (UUIDv4) per event-subscriber pair and stores it in Redis. The same ID is reused across all retries. The subscriber uses `SET NX EX 86400` to record seen IDs — duplicate deliveries return `200 OK` instantly without re-running business logic.

---

## Crash Recovery

The dispatcher uses a **Redis consumer group** (`webhook_dispatchers`) and only acknowledges a message (`XACK`) after all deliveries for that event are complete, shed, or dead-lettered. On restart it calls `XAUTOCLAIM` to reclaim messages that were in-flight when it crashed. Because `X-Request-ID` is Redis-backed, redeliveries after a crash are safely deduplicated by the subscriber.

```bash
# Simulate a dispatcher crash
python scripts/resilience_test.py

# After restart, check pending messages
docker compose exec redis redis-cli XPENDING webhook_events webhook_dispatchers
```

---

## Testing

### Run Unit Tests
```bash
# From project root (requires Python env with dependencies)
pip install -r requirements.txt
pytest
```

### Security Attack Test
```bash
# Requires services running on localhost
python attack.py
```
Tests 5 attack vectors: tampered body, stale timestamp replay, missing signature, wrong version, and 1000-request ID flood. See [SECURITY.md](SECURITY.md).

### Load Test
```bash
# Send 50 events/sec for 60 seconds
python scripts/load_test.py --duration 60 --rate 50

# Custom options
python scripts/load_test.py \
  --producer-url http://localhost:8001 \
  --duration 120 \
  --rate 100 \
  --critical-ratio 0.2
```

### Generate Queue-Depth Plots
```bash
# From live load test output
python scripts/plot_results.py \
  --input data/dispatcher/dispatcher_queue_depths.csv \
  --output-dir results

# From bundled sample data
python scripts/plot_results.py \
  --input results/sample_queue_depths.csv \
  --output-dir results
```

### Resilience Test (Crash Recovery)
```bash
python scripts/resilience_test.py
```

---

## Redis Key Reference

| Key | Type | TTL | Purpose |
|---|---|---|---|
| `webhook_events` | Stream | — | Primary event queue |
| `webhook_dead_letters` | Stream | — | Failed / shed deliveries |
| `webhook_subscribers` | Hash | — | Subscriber registrations (id → JSON) |
| `delivery_request:{stream_id}:{subscriber_id}` | String | 7 days | Stable `X-Request-ID` per event+subscriber |
| `delivery_attempt:{stream_id}:{subscriber_id}` | String | 7 days | Retry counter per event+subscriber |
| `delivery_done:{stream_id}:{subscriber_id}` | String | 7 days | Delivery completion marker |
| `idempotency:{request_id}` | String | 24 h | Subscriber-side duplicate prevention |

---

## Environment Variables

Copy `.env.example` to `.env` and adjust as needed:

| Variable | Default | Description |
|---|---|---|
| `REDIS_HOST` | `redis` | Redis hostname |
| `REDIS_PORT` | `6379` | Redis port |
| `REDIS_DB` | `0` | Redis database number |
| `BACKPRESSURE_STRATEGY` | `rate_limiting` | `rate_limiting` / `admission_control` / `load_shedding` |
| `CONSUMER_GROUP` | `webhook_dispatchers` | Redis consumer group name |
| `CONSUMER_NAME` | `dispatcher-1` | Unique consumer name (auto-generated with UUID if blank) |
| `DISPATCH_BATCH_SIZE` | `10` | Messages read from stream per loop iteration |
| `MAX_DELIVERY_ATTEMPTS` | `5` | Max retries before dead-lettering |
| `PENDING_IDLE_MS` | `30000` | ms before pending messages are reclaimed after crash |
| `RETRY_BASE_SECONDS` | `0.5` | Base delay for exponential backoff |
| `RATE_LIMIT_CAPACITY` | `20` | Token bucket max capacity |
| `RATE_LIMIT_REFILL_PER_SECOND` | `5` | Token refill rate |
| `ADMISSION_HIGH_WATER_MARK` | `100` | Queue depth to pause stream consumption |
| `ADMISSION_LOW_WATER_MARK` | `30` | Queue depth to resume stream consumption |
| `LOAD_SHEDDING_FAILURE_THRESHOLD` | `3` | Consecutive failures before entering shedding mode |
| `REGISTER_DEFAULT_SUBSCRIBERS` | `true` | Auto-register default subscribers on admin startup |
| `DEFAULT_SUBSCRIBER_URLS` | *(3 simulator URLs)* | Comma-separated subscriber URLs to seed |
| `WEBHOOK_TIMESTAMP_TOLERANCE_SECONDS` | `300` | Max age of `X-Webhook-Timestamp` (5 min) |
| `QUEUE_LOG_INTERVAL_SECONDS` | `2` | How often dispatcher logs queue depths to CSV |
| `QUEUE_LOG_PATH` | `/data/dispatcher_queue_depths.csv` | Path for queue depth log |
| `PROCESSED_LOG_PATH` | `/data/processed_events.log` | Path for subscriber processed-event log |
| `SUBSCRIBER_LATENCY_MS` | `20` | Artificial response delay for simulator |
| `SUBSCRIBER_FAILURE_RATE` | `0.0` | Random failure probability (0.0–1.0) |
| `SUBSCRIBER_FAILURE_STATUS` | `503` | HTTP status code for random failures |
| `LOG_LEVEL` | `INFO` | Python logging level |

---

## Project Structure

```
backpressure-webhook-system/
├── producer/
│   ├── Dockerfile
│   └── app/main.py           # POST /events → XADD to webhook_events stream
├── admin/
│   ├── Dockerfile
│   └── app/main.py           # CRUD /subscribers stored in Redis Hash
├── dispatcher/
│   ├── Dockerfile
│   └── app/main.py           # Stream consumer + backpressure + delivery + retries
├── subscriber/
│   ├── Dockerfile
│   └── app/main.py           # Signature verification + idempotency + configurable simulator
├── common/
│   ├── config.py             # Env var helpers, redis_url()
│   ├── redis_keys.py         # Centralised Redis key constants
│   └── webhook.py            # HMAC signing, header building, verification helpers
├── scripts/
│   ├── load_test.py          # Sustained traffic generator
│   ├── plot_results.py       # Matplotlib queue-depth plots from CSV
│   └── resilience_test.py    # Crash-and-recover test
├── results/
│   ├── sample_queue_depths.csv
│   ├── rate_limiting_queue_depth.png
│   ├── admission_control_queue_depth.png
│   └── load_shedding_queue_depth.png
├── tests/
│   └── test_webhook_signing.py
├── attack.py                 # 5-scenario security attack script
├── docker-compose.yml
├── Dockerfile                # Shared base (kept for reference)
├── requirements.txt
├── pyproject.toml
├── .env.example
├── RESULTS.md                # Backpressure analysis with embedded plots
└── SECURITY.md               # Security verification results
```
