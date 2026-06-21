# Webhook Delivery Service

An asynchronous, **at-least-once**, fan-out webhook delivery system. Producers
POST events; the service fans each event out to every matching subscriber
endpoint and delivers it over HTTP with retries, exponential backoff, HMAC
signing, and crash recovery.

## Design in one breath

- **Never skip** an event; **tolerate duplicates** (subscribers dedupe on `Webhook-Id`).
- **Postgres is the source of truth and the retry scheduler** — it owns `next_attempt_at` and status, and survives broker loss.
- **Redis Streams is the dispatch queue** — a consumer group gives at-least-once dispatch with crash reclaim (`XAUTOCLAIM`); it carries only work that is due *right now*.
- Five independently-scaled processes: ingestion API, fan-out worker, scheduler (poller), delivery worker, reaper.

## Layout

```
api/main.py          FastAPI ingestion, endpoints, subscriptions, retry policy, manual retry + read views
api/static/index.html  Web UI (self-contained: events, subscriptions, drill-down, retry, publish, register)
workers/fanout.py    events -> deliveries (one row per matching endpoint)
workers/scheduler.py CLAIM_DUE -> mark 'inflight' -> XADD delivery ids onto Redis
workers/delivery.py  consume from Redis -> load -> sign -> POST -> record -> XACK
workers/reaper.py    reset stale 'inflight' deliveries (durable backstop)
bus/stream.py        Redis Streams helpers (group, publish, read, claim, ack)
core/                config, wildcard matching, HMAC signing, retry/backoff policy
db/                  pool, SQL queries, migrations, migration runner
examples/            subscriber.py (self-registering listener), publisher.py (event pusher)
tests/               unit tests for matching, backoff, signing
```

## How to run

### One command (recommended)

```bash
docker compose up --build -d
```

Brings up Postgres + Redis, runs the schema migration once (a one-shot `migrate`
service everything else waits on), then starts all five app roles plus an example
subscriber. Open the console at **http://localhost:8000/ui/**.

```bash
docker compose logs -f              # tail all logs
docker compose logs -f subscriber   # watch webhook deliveries arrive
docker compose up --scale delivery=4 -d  # run more delivery workers
docker compose down                 # stop (keeps data)
docker compose down -v              # stop and wipe all data (fresh start)
```

### Run locally without Docker

```bash
# 1. Python deps (3.11+ recommended)
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

# 2. Postgres + Redis only
docker compose up -d db redis

# 3. Config + schema
cp .env.example .env          # adjust if needed; vars are prefixed WH_
python -m db.migrate

# 4. Run the five roles (separate terminals)
uvicorn api.main:app --reload --port 8000   # ingestion + Web UI
python -m workers.fanout                     # 1–N fan-out workers
python -m workers.scheduler                  # 1 scheduler (single instance / leader-elected)
python -m workers.delivery                   # N delivery workers
python -m workers.reaper                     # 1 reaper
```

### Example utilities (host machine)

With the stack running (`docker compose up -d`):

```bash
# Subscriber: self-registers for user.* and prints + verifies deliveries.
python3 examples/subscriber.py --secret demo-secret

# Publisher (another terminal): push an event in.
python3 examples/publisher.py --type user.created --payload '{"user_id": 7}'
```

> The subscriber is also included as a Docker service (`subscriber`) so the full
> loop works with a single `docker compose up`. It registers against
> `http://api:8000` and advertises `http://subscriber:9000/webhook` as its
> callback URL so the delivery worker can reach it over the compose network.

## What works

| Feature | Status |
|---|---|
| Event ingestion with idempotency (`ON CONFLICT DO NOTHING` + re-fetch) | ✅ |
| Fan-out: one delivery row per matching active endpoint | ✅ |
| Wildcard pattern matching (`*` = one segment, `#` = zero or more trailing) | ✅ |
| Redis Streams dispatch with consumer group (at-least-once) | ✅ |
| HMAC-SHA256 signing (`Webhook-Signature: t=<ts>,v1=<hex>`) | ✅ |
| Retry with exponential / linear / fixed backoff, per-endpoint override | ✅ |
| Crash recovery — Redis `XAUTOCLAIM` fast path (60 s) | ✅ |
| Crash recovery — Postgres reaper backstop (10 min) | ✅ |
| Idempotent endpoint registration (`UNIQUE INDEX` + `ON CONFLICT`) | ✅ |
| Manual retry for `failed` / `exhausted` deliveries | ✅ |
| Web UI — browse events, subscriptions, drill-down, retry | ✅ |
| Web UI — publish events and register endpoints from the dashboard | ✅ |
| Unit tests — matching, backoff, signing | ✅ |
| Single-command Docker Compose stack | ✅ |

## What's incomplete

- **No API authentication** — any caller can ingest events or register endpoints
  for any tenant. There is no token, API key, or tenant-scoping on the HTTP layer.
- **No integration tests** — only unit tests exist. Scenarios like concurrent
  fan-out, crash recovery, and dispatch reclaim are not automated.
- **No pagination on subscriptions** — `GET /v1/endpoints` returns all rows. Fine
  at small scale; needs a `limit`/`offset` at hundreds of endpoints.

## What I'd improve with more time

- **Kafka in front of ingestion** — put Kafka (or a similar durable log) as the
  ingestion buffer so accept-rate is fully decoupled from fan-out-rate. Right now
  Postgres + Redis carry both the write pressure and the dispatch queue; a flooding
  producer can back up the fan-out worker and slow the whole pipeline. With Kafka,
  the API writes to a topic and returns immediately; fan-out consumers read at
  whatever pace Postgres can sustain, with full replay if a worker falls behind.

- **Move attempt logs off Postgres** — `delivery_attempts` is append-only and
  high-volume but only read for debugging. Writing it synchronously in the delivery
  worker adds latency to every attempt and puts IOPS pressure on the same Postgres
  instance that owns the hot scheduling state. A batched async writer (buffer in
  memory, flush every N rows or T seconds) or an off-load to ClickHouse keeps only
  live status in Postgres and moves the cold audit log somewhere built for it.

- **Per-tenant/endpoint dispatch partitioning** — the current single Redis stream
  (`wh:dispatch`) means one flooding subscriber (or a slow endpoint with a huge
  retry backlog) competes for the same delivery worker pool as everyone else.
  Partitioning the stream by tenant or endpoint (or using a separate priority queue
  per tier) gives noisy-neighbor isolation so one bad actor can't starve the rest.

- **Scheduler HA via leader election** — the scheduler is a single instance today;
  if it dies, no new deliveries are dispatched until it restarts. Adding leader
  election (Postgres advisory lock or a Redis `SET NX PX` heartbeat) lets multiple
  replicas run safely — only one holds the lock and runs `CLAIM_DUE`, the others
  stand by and take over within seconds on failure. The `FOR UPDATE SKIP LOCKED`
  plus the delivery worker's status gate already absorb brief overlaps during
  handover.

- **Circuit-breaking and endpoint health** — today the service retries into the
  void until `max_attempts` is exhausted. A circuit breaker would track the error
  rate per endpoint over a rolling window; after a sustained failure threshold it
  auto-disables the endpoint (flips status to `paused`), notifies the owner, and
  re-enables it after a cooldown. This prevents the retry queue from filling with
  guaranteed-to-fail attempts and gives the subscriber owner actionable signal
  rather than silent dead-letter accumulation.

- **Authentication & tenant isolation** — API keys per tenant; ingestion and
  subscription endpoints scoped so tenants can only see and manage their own data.

- **Integration test suite** — pytest fixtures that spin up Postgres + Redis
  (testcontainers) and exercise the full loop: ingest → fan-out → schedule →
  deliver → verify attempt records. Cover concurrent registration races and crash
  recovery.

- **Observability** — Prometheus metrics (events ingested, deliveries attempted,
  latency histogram, retry depth distribution) and structured JSON logging with
  trace IDs so a single event can be followed end-to-end through all five workers.

- **Dead-letter inspection in the UI** — a dedicated view for `exhausted`
  deliveries with bulk retry, instead of having to find them inside individual
  event drawers.

## Web UI

Served at **`http://localhost:8000/ui/`** (`/` redirects there). No build step,
no external CDNs — a single self-contained HTML file.

- **Browse recent events** — newest-first, per-event delivery status counts, paging.
- **List subscriptions** — every endpoint with its patterns, status, retry policy, and delivery count.
- **Drill into delivery attempts** — click an event → see its payload and each
  delivery; expand a delivery for its full attempt history (HTTP status, error, latency, time).
- **Manually retry** a `failed`/`exhausted` delivery.
- **Publish an event** directly from the dashboard (Events tab → `+ Publish Event`).
- **Register an endpoint** directly from the dashboard (Subscriptions tab → `+ Register Endpoint`).

Optional auto-refresh (5 s) keeps the views live.

## API

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/v1/events` | Ingest an event. Requires `Idempotency-Key` header. Returns `202`. |
| `POST` | `/v1/endpoints` | Register a subscriber endpoint (url, secret, patterns). Idempotent: same tenant+url+patterns returns `200` + the existing id; a new endpoint returns `201`. Enforced by a `UNIQUE (tenant_id, url, subscribed_types)` index + `ON CONFLICT`, so it's race-safe. |
| `POST` | `/v1/endpoints/{id}/subscriptions` | Add subscription patterns to an endpoint. |
| `PUT`  | `/v1/endpoints/{id}/retry-policy` | Set a per-endpoint retry-policy override. |
| `POST` | `/v1/deliveries/{id}/retry` | Manually requeue a `failed`/`exhausted` delivery. |
| `GET`  | `/v1/deliveries/{id}` | Inspect a delivery's status. |
| `GET`  | `/v1/deliveries/{id}/attempts` | Attempt history for a delivery (UI drill-down). |
| `GET`  | `/v1/endpoints` | List subscriptions (UI feed). |
| `GET`  | `/v1/events?limit=&offset=` | Browse recent events with status counts (UI feed). |
| `GET`  | `/v1/events/{id}` | Event detail + its deliveries (UI drill-in). |
| `GET`  | `/health` | Liveness. |

### Example

```bash
# Register an endpoint subscribed to all order events
curl -sX POST localhost:8000/v1/endpoints -H 'content-type: application/json' -d '{
  "tenant_id": "00000000-0000-0000-0000-000000000001",
  "url": "https://example.com/hook",
  "secret": "shhh",
  "patterns": ["orders.#"]
}'

# Ingest an event
curl -sX POST localhost:8000/v1/events \
  -H 'content-type: application/json' -H 'idempotency-key: order-42-created' -d '{
  "event_type": "orders.created.eu",
  "payload": {"order_id": 42}
}'
```

## Event-type matching

Event types are dot-delimited (`orders.created.eu`). Subscription patterns use
**trailing wildcards only**:

- `*` matches exactly one segment — `orders.*` matches `orders.created`, not `orders.created.eu`.
- `#` matches zero or more trailing segments — `orders.#` matches `orders`, `orders.created`, `orders.created.eu`.

`orders.*.eu` is rejected (wildcard not trailing).

## Signing

Each delivery carries `Webhook-Signature: t=<ts>,v1=<hmac-sha256>` over
`"<ts>." + body`, keyed by the endpoint's shared secret. Subscribers recompute
it and reject stale timestamps (replay guard). See `core/signing.py` for a
reference verifier.

## Retry policy

System-wide default comes from `WH_*` env vars; each endpoint may override a
subset (`strategy`, `base_s`, `factor`, `cap_s`, `jitter_s`, `max_attempts`) via
`PUT /v1/endpoints/{id}/retry-policy`. Strategies: `exponential`, `linear`,
`fixed`. On exhausting `max_attempts` a delivery becomes `exhausted`
(dead-letter) and is only retried via the manual retry endpoint.

## Dispatch & recovery

The **scheduler** is the only process that runs `CLAIM_DUE`: it marks due rows
`inflight` and `XADD`s their IDs onto the Redis stream (`wh:dispatch`). Delivery
workers consume from the `delivery` consumer group, re-load authoritative state
from Postgres, **gate on `status == 'inflight'`**, send, then `XACK`.

Two reclaim layers, by design:

1. **Redis `XAUTOCLAIM`** (fast path) — a worker that crashes between
   `XREADGROUP` and `XACK` leaves an unacked entry; a peer adopts it after
   `WH_REDIS_CLAIM_IDLE_MS` and re-sends.
2. **Postgres reaper** (durable backstop) — only matters if Redis itself loses
   the message (e.g. restart without persistence). It flips `inflight` rows
   older than `WH_INFLIGHT_LEASE_S` back to `failed` so the scheduler
   re-publishes them. Keep the lease *longer* than the Redis idle window.

Recovery always reads from **Postgres, never Redis**: the stream is rebuilt from
`next_attempt_at`/status, not the reverse. `succeeded`/`exhausted` are never
auto-resent. Run the scheduler as a single instance (or leader-elected) to avoid
double-publishing; a brief double-up is absorbed by the consumer group plus the
status gate.

## Tests

```bash
pytest                 # unit tests (no DB/Redis needed): matching, backoff, signing
```

Integration scenarios (idempotent ingest, multi-pattern dedup, crash safety,
dispatch reclaim, concurrency, recovery) require a running Postgres + Redis.
