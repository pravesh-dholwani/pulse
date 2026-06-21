# Architecture

An asynchronous, **at-least-once**, fan-out webhook delivery system. The design
splits responsibility into five independently-scaled processes coordinated through
**Postgres (source of truth)** and **Redis Streams (dispatch queue)**.

## Guiding principles

- **Never skip an event; tolerate duplicates.** Subscribers dedupe on the `Webhook-Id` header.
- **Postgres is the source of truth and the retry scheduler.** It owns `next_attempt_at` and `status`. Everything can be rebuilt from it; nothing depends on Redis surviving.
- **Redis is a dispatch buffer, not a system of record.** It carries only delivery IDs that are due *right now*. If Redis is wiped, the scheduler rebuilds the stream from Postgres.
- **Each stage is a separate process** so they scale and fail independently.

---

## Component map

```
                         ┌──────────────┐
   producer ──POST──────▶│  API (ingest)│──INSERT event──┐
                         └──────────────┘                │
                                                         ▼
                                                  ┌──────────────┐
                                                  │   Postgres   │
                                                  │  events      │
                                                  │  endpoints   │
                                                  │  deliveries  │
                                                  │  attempts    │
                                                  └──────────────┘
                                                   ▲  ▲   ▲   ▲
                  claim unfanned events  ──────────┘  │   │   │
                  ┌──────────────┐                    │   │   │
                  │   fan-out    │──INSERT deliveries──┘   │   │
                  └──────────────┘                        │   │
                                                          │   │
                  claim DUE deliveries ───────────────────┘   │
                  ┌──────────────┐                            │
                  │  scheduler   │──mark inflight, XADD id──┐  │
                  └──────────────┘                          │  │
                                                            ▼  │
                                                   ┌──────────────┐
                                                   │ Redis Stream │
                                                   │  wh:dispatch │
                                                   └──────────────┘
                                                            │
                       XREADGROUP / XAUTOCLAIM              │
                  ┌──────────────┐                          │
                  │  delivery    │◀─────────────────────────┘
                  │  worker(s)   │──load job, sign, POST──▶ subscriber
                  └──────────────┘──record attempt + status, XACK──┐
                                                                    │
                  reset stale 'inflight'                            │
                  ┌──────────────┐                                  │
                  │   reaper     │──────────────────────────────────┘
                  └──────────────┘   (durable backstop)
```

---

## Worker responsibilities (one-liners)

| Process | One-liner |
|---|---|
| **API** (`api/main.py`) | Ingests events (idempotent on `Idempotency-Key`), manages endpoints/subscriptions/retry-policy, serves the read views + Web UI, and accepts manual retries. |
| **Fan-out** (`workers/fanout.py`) | Claims un-fanned events and expands each into one `deliveries` row per matching active endpoint. Runs **once per event**. |
| **Scheduler** (`workers/scheduler.py`) | The only process that runs `CLAIM_DUE`: marks due deliveries `inflight` and `XADD`s their IDs onto the Redis stream. Runs **once per attempt**. |
| **Delivery worker** (`workers/delivery.py`) | Consumes IDs from the Redis consumer group, re-loads the job from Postgres, gates on `status == 'inflight'`, signs + POSTs, records the outcome and next retry time, then `XACK`s. |
| **Reaper** (`workers/reaper.py`) | Durable backstop: flips `inflight` deliveries older than the lease back to `failed` so the scheduler can re-publish them — covers the case where Redis loses a message entirely. |

---

## Data flow, end to end

### 1. Ingestion (synchronous, fast)
Producer POSTs to `/v1/events` with an `Idempotency-Key`. The API inserts one row
into `events` (`ON CONFLICT DO NOTHING` — a repeated key returns the existing
`event_id`) and returns `202` immediately. It does **not** compute matches or wait
on subscribers, so ingestion latency is independent of how many endpoints exist.

### 2. Fan-out (one event → N deliveries)
The fan-out worker claims un-fanned events with `FOR UPDATE SKIP LOCKED` (so
multiple fan-out workers partition the work without overlap). For each event it
computes the **candidate pattern set** for the event type and inserts one
`deliveries` row per active endpoint whose `subscribed_types` overlaps that set
(GIN array-overlap `&&`). `ON CONFLICT (event_id, endpoint_id) DO NOTHING` makes
this idempotent. It then stamps `fanned_out_at` so the event is never re-processed.

### 3. Scheduling (due → dispatch)
The scheduler polls `deliveries` for rows where `status IN ('pending','failed')`
and `next_attempt_at <= now()`, again via `FOR UPDATE SKIP LOCKED`. In the same
statement it marks each claimed row `inflight` (so it won't be re-claimed or reaped)
and `XADD`s the `delivery_id` onto the Redis stream `wh:dispatch`. The stream
message carries **only the ID** — nothing authoritative.

### 4. Delivery (dispatch → HTTP)
Delivery workers read from the `delivery` consumer group (`XREADGROUP`), plus adopt
any crashed peer's unacked entries (`XAUTOCLAIM`). For each ID they:
1. Re-load the full job from Postgres (`LOAD_JOB`).
2. **Gate on `status == 'inflight'`** — skip + `XACK` anything already done, reaped, or re-published. This is what makes duplicate/stale stream entries harmless.
3. Build the body, set `Webhook-Id` (for subscriber dedup) and `Webhook-Signature` (HMAC-SHA256 over `"<ts>." + body`), and POST.
4. Record the result: insert a `delivery_attempts` row, then mark the delivery `succeeded`, or `failed` / `exhausted` with the next `next_attempt_at` from the backoff policy.
5. `XACK` (always, in a `finally`) — the retry, if any, lives in Postgres now.

### 5. Retry (the loop closes)
A `failed` delivery's `next_attempt_at` is set by the backoff policy
(exponential / linear / fixed, capped, with jitter; per-endpoint override merged
onto the system default). The scheduler picks it up again once that time passes.
After `max_attempts` the delivery becomes `exhausted` (dead-letter) and is only
revived by a manual retry.

---

## Crash recovery — two layers

Recovery always reads from **Postgres, never Redis**.

1. **Redis `XAUTOCLAIM` (fast path, ~60 s).** A delivery worker that dies between
   `XREADGROUP` and `XACK` leaves an unacked entry. A peer worker adopts it after
   `WH_REDIS_CLAIM_IDLE_MS` and re-delivers. The status gate prevents a double-POST
   if the original worker had actually succeeded.

2. **Postgres reaper (durable backstop, ~10 min).** Only matters if Redis itself
   loses the message (e.g. restart without persistence). The reaper flips `inflight`
   rows older than `WH_INFLIGHT_LEASE_S` back to `failed`, so the scheduler
   re-publishes them. The lease is kept **longer** than the Redis idle window so the
   fast path handles the common case and the reaper only fires when Redis truly
   dropped the work.

`succeeded` and `exhausted` are never auto-resent by either layer.

---

## Concurrency & coordination

- **Fan-out and delivery workers scale horizontally.** `FOR UPDATE SKIP LOCKED`
  (fan-out, scheduler) and the Redis consumer group (delivery) partition work across
  instances with no overlap and no external lock service.
- **The scheduler runs as a single instance** (or leader-elected). Running two
  briefly is safe — `SKIP LOCKED` plus the delivery worker's status gate absorb a
  short double-publish — but sustained double-scheduling should be avoided.
- **Idempotency at every boundary:** ingestion (`idempotency_key`), fan-out
  (`UNIQUE (event_id, endpoint_id)`), registration
  (`UNIQUE (tenant_id, url, subscribed_types)`), and dispatch (status gate).

---

## Key configuration (env, prefix `WH_`)

| Var | Default | Meaning |
|---|---|---|
| `WH_DATABASE_URL` | `postgresql://webhook:webhook@localhost:5432/webhook` | Postgres DSN. |
| `WH_REDIS_URL` | `redis://localhost:6379/0` | Redis DSN. |
| `WH_STREAM_KEY` | `wh:dispatch` | Dispatch stream key. |
| `WH_CONSUMER_GROUP` | `delivery` | Delivery worker consumer group. |
| `WH_DELIVERY_CONCURRENCY` | `50` | Concurrent in-flight POSTs per delivery worker. |
| `WH_DELIVERY_TIMEOUT_S` | `15.0` | Per-request HTTP timeout. |
| `WH_CLAIM_BATCH` | `100` | Rows claimed per scheduler/fan-out poll. |
| `WH_REDIS_CLAIM_IDLE_MS` | `60000` | `XAUTOCLAIM` idle threshold (fast-path reclaim). |
| `WH_INFLIGHT_LEASE_S` | `600` | Reaper backstop window. **Keep > `REDIS_CLAIM_IDLE_MS`.** |
| `WH_RETRY_STRATEGY` | `exponential` | Default backoff strategy. |
| `WH_BACKOFF_BASE_S` / `WH_BACKOFF_FACTOR` | `10.0` / `2.0` | Backoff base delay and growth factor. |
| `WH_BACKOFF_CAP_S` | `21600` (6 h) | Max single retry delay. |
| `WH_MAX_ATTEMPTS` | `12` | Attempts before a delivery is `exhausted`. |

---

For the table-by-table data model, see [schema.md](schema.md).
