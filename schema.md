# Data Schema

Postgres is the **source of truth**. Four tables: `events` (what was ingested),
`endpoints` (who subscribes), `deliveries` (the fan-out unit + live state), and
`delivery_attempts` (append-only audit log). Redis holds no durable state — it
only carries delivery IDs that are due *right now*.

```
events ─┐
        │  fan-out (1 event → N deliveries, one per matching endpoint)
        ▼
   deliveries ──┐
        ▲        │  one row per attempt
        │        ▼
   endpoints   delivery_attempts
```

---

## `events`

One row per unique ingested event. The payload is stored **once** here and
referenced by every delivery, so a fan-out to 500 endpoints doesn't copy it 500×.

| Column | Type | Notes |
|---|---|---|
| `event_id` | `uuid` PK | `gen_random_uuid()` default |
| `idempotency_key` | `text` UNIQUE NOT NULL | Producer-supplied; dedupes ingestion. Re-POSTing the same key returns the existing event. |
| `event_type` | `text` NOT NULL | Dot-delimited, e.g. `orders.created.eu`. No wildcards (those are for subscriptions). |
| `payload` | `jsonb` NOT NULL | Arbitrary event body. |
| `created_at` | `timestamptz` NOT NULL | `now()` default. |
| `fanned_out_at` | `timestamptz` NULL | `NULL` until the fan-out worker has expanded it. Used as the work queue. |

**Indexes**
- `events_unfanned_idx` — partial index on `(created_at) WHERE fanned_out_at IS NULL`. The fan-out worker's claim query only scans events still waiting to be fanned out.

---

## `endpoints`

A subscription. `subscribed_types` holds **patterns** (trailing wildcards), not
exact event types.

| Column | Type | Notes |
|---|---|---|
| `endpoint_id` | `uuid` PK | `gen_random_uuid()` default |
| `tenant_id` | `uuid` NOT NULL | Owning tenant. |
| `url` | `text` NOT NULL | Callback URL the delivery worker POSTs to. |
| `secret` | `text` NOT NULL | HMAC signing key shared with the subscriber. |
| `subscribed_types` | `text[]` NOT NULL | Patterns, e.g. `{'orders.#','user.created'}`. Stored **sorted + deduped** (normalized) so equal subscriptions compare equal. Default `'{}'`. |
| `status` | `text` NOT NULL | `active` by default. Only `active` endpoints receive fan-out. |
| `retry_policy` | `jsonb` NULL | Per-endpoint override; `NULL` = system default. |
| `created_at` | `timestamptz` NOT NULL | `now()` default. |

**Indexes**
- `endpoints_types_idx` — **GIN** on `subscribed_types`. Powers the array-overlap (`&&`) match in fan-out.
- `endpoints_subscription_uniq` — **UNIQUE** on `(tenant_id, url, subscribed_types)`. Makes registration idempotent and race-safe; with `ON CONFLICT DO NOTHING`, concurrent identical registrations collapse to one row.

---

## `deliveries`

The unit of fan-out: **one row per `(event, endpoint)`**. Holds current status and
all retry bookkeeping. This is the table the scheduler and reaper operate on.

| Column | Type | Notes |
|---|---|---|
| `delivery_id` | `uuid` PK | `gen_random_uuid()` default |
| `event_id` | `uuid` NOT NULL → `events` | The event being delivered. |
| `endpoint_id` | `uuid` NOT NULL → `endpoints` | The destination. |
| `status` | `text` NOT NULL | `pending` \| `inflight` \| `succeeded` \| `failed` \| `exhausted`. Default `pending`. |
| `attempt_count` | `int` NOT NULL | Incremented on each attempt. Default `0`. |
| `next_attempt_at` | `timestamptz` NOT NULL | When the delivery becomes due. Default `now()` (due immediately). The retry clock. |
| `updated_at` | `timestamptz` NOT NULL | Last state change. The reaper uses this to detect stale `inflight` rows. |

**Constraints & indexes**
- `UNIQUE (event_id, endpoint_id)` — makes fan-out idempotent and dedupes an endpoint that matches an event via multiple patterns (e.g. both `orders.*` and `orders.#`).
- `deliveries_due_idx` — partial index on `(next_attempt_at) WHERE status IN ('pending','failed')`. The scheduler's `CLAIM_DUE` hot path.

### Status lifecycle

```
pending ──(scheduler claims)──▶ inflight ──(2xx)─────────▶ succeeded
   ▲                               │
   │                               ├──(non-2xx / error,
   │                               │   attempts left)────▶ failed ──┐
   │                               │                                │
   │                               └──(attempts exhausted)─▶ exhausted
   │                                                                │
   └──────────(scheduler re-claims when next_attempt_at ≤ now)──────┘

 failed  ──(manual retry)──▶ pending
 exhausted ─(manual retry)─▶ pending
 inflight ─(reaper, stale > lease)─▶ failed   (durable backstop)
```

- `succeeded` and `exhausted` are **never auto-resent**.
- `exhausted` is the dead-letter state — reachable again only via manual retry.

---

## `delivery_attempts`

Append-only history — one row per HTTP attempt. High volume, read only for
debugging/auditing. **Range-partitioned by month** so old history can be expired by
dropping partitions rather than deleting rows.

| Column | Type | Notes |
|---|---|---|
| `attempt_id` | `bigint` IDENTITY | Generated always. |
| `delivery_id` | `uuid` NOT NULL → `deliveries` | Which delivery this attempt belongs to. |
| `attempt_no` | `int` NOT NULL | 1-based attempt number. |
| `http_status` | `int` NULL | Response code; `NULL` when no response (timeout / DNS / connect). |
| `error` | `text` NULL | Failure class, e.g. `ConnectTimeout`, `ConnectError`; `NULL` on success. |
| `latency_ms` | `int` NULL | Round-trip time in ms. |
| `attempted_at` | `timestamptz` NOT NULL | `now()` default. The partition key. |

**Partitioning & indexes**
- `PARTITION BY RANGE (attempted_at)`.
- `delivery_attempts_default` — catch-all `DEFAULT` partition so inserts never fail before explicit monthly partitions exist. In production, create monthly partitions ahead of time and drop old ones to expire history.
- `delivery_attempts_lookup_idx` — `(delivery_id, attempted_at)`. Powers the UI drill-down ("show me every attempt for this delivery").

---

## Referential integrity

```
events.event_id        ←── deliveries.event_id
endpoints.endpoint_id  ←── deliveries.endpoint_id
deliveries.delivery_id ←── delivery_attempts.delivery_id
```

All foreign keys point "inward" toward the core tables. Deleting an endpoint or
event therefore requires clearing dependent deliveries/attempts first — which is
exactly what migration `002` does when it dedupes endpoints.

---

## Why this shape

- **Payload stored once** in `events`, not per delivery — fan-out to N endpoints is N small rows, not N payload copies.
- **`next_attempt_at` + `status` on `deliveries`** make Postgres the retry scheduler; the system survives total loss of Redis because due work is rebuilt from these columns.
- **`UNIQUE (event_id, endpoint_id)`** turns fan-out into a safe upsert — re-running it can't create duplicate deliveries.
- **Partial indexes** (`events_unfanned_idx`, `deliveries_due_idx`) keep the two hot claim queries scanning only the rows that are actually actionable.
- **Attempts partitioned** so the highest-volume table is cheap to write and cheap to expire.
