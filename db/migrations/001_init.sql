-- Webhook delivery service schema (design §3).
-- Idempotent: safe to run repeatedly.

-- One row per unique ingested event. Payload stored once, referenced by many deliveries.
CREATE TABLE IF NOT EXISTS events (
  event_id        uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  idempotency_key text UNIQUE NOT NULL,           -- producer-supplied; dedupes ingestion
  event_type      text NOT NULL,                  -- dot-delimited, e.g. 'orders.created.eu'
  payload         jsonb NOT NULL,
  created_at      timestamptz NOT NULL DEFAULT now(),
  fanned_out_at   timestamptz                     -- NULL until the fan-out worker processes it
);
CREATE INDEX IF NOT EXISTS events_unfanned_idx ON events (created_at) WHERE fanned_out_at IS NULL;

-- Subscriptions. subscribed_types holds PATTERNS (trailing wildcards), not exact types.
CREATE TABLE IF NOT EXISTS endpoints (
  endpoint_id       uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id         uuid NOT NULL,
  url               text NOT NULL,
  secret            text NOT NULL,                -- HMAC signing secret
  subscribed_types  text[] NOT NULL DEFAULT '{}', -- e.g. {'orders.#','user.created.*'}
  status            text NOT NULL DEFAULT 'active',
  retry_policy      jsonb,                        -- per-endpoint override; NULL = system default
  created_at        timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS endpoints_types_idx ON endpoints USING gin (subscribed_types);

-- The unit of fan-out: one row per (event, endpoint). Current status + retry bookkeeping.
CREATE TABLE IF NOT EXISTS deliveries (
  delivery_id     uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  event_id        uuid NOT NULL REFERENCES events(event_id),
  endpoint_id     uuid NOT NULL REFERENCES endpoints(endpoint_id),
  status          text NOT NULL DEFAULT 'pending',  -- pending|inflight|succeeded|failed|exhausted
  attempt_count   int  NOT NULL DEFAULT 0,
  next_attempt_at timestamptz NOT NULL DEFAULT now(),
  updated_at      timestamptz NOT NULL DEFAULT now(),
  UNIQUE (event_id, endpoint_id)                  -- makes fan-out idempotent + dedupes multi-pattern matches
);
CREATE INDEX IF NOT EXISTS deliveries_due_idx
  ON deliveries (next_attempt_at)
  WHERE status IN ('pending','failed');           -- the claim query's hot path

-- Append-only attempt history. High volume; time-partitioned; expire by dropping partitions.
CREATE TABLE IF NOT EXISTS delivery_attempts (
  attempt_id    bigint GENERATED ALWAYS AS IDENTITY,
  delivery_id   uuid NOT NULL REFERENCES deliveries(delivery_id),
  attempt_no    int  NOT NULL,
  http_status   int,                              -- NULL when no response (timeout/DNS)
  error         text,                             -- 'timeout'|'tls'|'connect'|NULL
  latency_ms    int,
  attempted_at  timestamptz NOT NULL DEFAULT now()
) PARTITION BY RANGE (attempted_at);
CREATE INDEX IF NOT EXISTS delivery_attempts_lookup_idx ON delivery_attempts (delivery_id, attempted_at);

-- A catch-all default partition so inserts never fail for lack of a range partition.
-- In production, create explicit monthly partitions and drop old ones to expire history;
-- the default partition keeps the system correct in the meantime.
CREATE TABLE IF NOT EXISTS delivery_attempts_default
  PARTITION OF delivery_attempts DEFAULT;
