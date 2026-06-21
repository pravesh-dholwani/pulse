-- 002: idempotent endpoint registration.
--
-- Enforce that one (tenant, url, set-of-patterns) maps to a single endpoint.
-- Steps, in order, all idempotent (safe to re-run on every startup):
--   1. Normalize subscribed_types to sorted-distinct so equal subscriptions
--      compare equal (matches the API's normalization).
--   2. Drop duplicate endpoints, keeping the earliest per group. Their
--      deliveries + attempts are deleted too (authorized: test/duplicate data).
--   3. Add the unique index that makes future duplicates impossible.

-- 1. Normalize existing arrays (empty stays '{}').
UPDATE endpoints
SET subscribed_types = COALESCE(
  (SELECT array_agg(DISTINCT s ORDER BY s) FROM unnest(subscribed_types) AS s),
  '{}'::text[]
);

-- 2a. Delete attempt rows for deliveries owned by duplicate endpoints.
DELETE FROM delivery_attempts
WHERE delivery_id IN (
  SELECT d.delivery_id FROM deliveries d
  WHERE d.endpoint_id IN (
    SELECT endpoint_id FROM (
      SELECT endpoint_id, row_number() OVER (
        PARTITION BY tenant_id, url, subscribed_types
        ORDER BY created_at, endpoint_id) AS rn
      FROM endpoints) r WHERE r.rn > 1));

-- 2b. Delete deliveries owned by duplicate endpoints.
DELETE FROM deliveries
WHERE endpoint_id IN (
  SELECT endpoint_id FROM (
    SELECT endpoint_id, row_number() OVER (
      PARTITION BY tenant_id, url, subscribed_types
      ORDER BY created_at, endpoint_id) AS rn
    FROM endpoints) r WHERE r.rn > 1);

-- 2c. Delete the duplicate endpoints themselves (keep the earliest per group).
DELETE FROM endpoints
WHERE endpoint_id IN (
  SELECT endpoint_id FROM (
    SELECT endpoint_id, row_number() OVER (
      PARTITION BY tenant_id, url, subscribed_types
      ORDER BY created_at, endpoint_id) AS rn
    FROM endpoints) r WHERE r.rn > 1);

-- 3. One subscription per (tenant, url, patterns).
CREATE UNIQUE INDEX IF NOT EXISTS endpoints_subscription_uniq
  ON endpoints (tenant_id, url, subscribed_types);
