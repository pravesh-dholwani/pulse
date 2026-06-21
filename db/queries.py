"""SQL kept as constants; the hot ones need raw SQL for SKIP LOCKED."""

INSERT_EVENT = """
INSERT INTO events (idempotency_key, event_type, payload)
VALUES (%(key)s, %(type)s, %(payload)s)
ON CONFLICT (idempotency_key) DO NOTHING
RETURNING event_id;
"""

# Used to return the existing row on a duplicate idempotency key.
SELECT_EVENT_BY_KEY = """
SELECT event_id FROM events WHERE idempotency_key = %(key)s;
"""

CLAIM_UNFANNED = """
SELECT event_id, event_type
FROM events
WHERE fanned_out_at IS NULL
ORDER BY created_at
FOR UPDATE SKIP LOCKED
LIMIT %(batch)s;
"""

FANOUT_INSERT = """
INSERT INTO deliveries (event_id, endpoint_id, next_attempt_at)
SELECT %(event_id)s, ep.endpoint_id, now()
FROM endpoints ep
WHERE ep.status = 'active'
  AND ep.subscribed_types && %(cands)s        -- array overlap, GIN-indexed
ON CONFLICT (event_id, endpoint_id) DO NOTHING;
"""

MARK_FANNED = "UPDATE events SET fanned_out_at = now() WHERE event_id = %(event_id)s;"

CLAIM_DUE = """
WITH due AS (
  SELECT delivery_id
  FROM deliveries
  WHERE status IN ('pending','failed') AND next_attempt_at <= now()
  ORDER BY next_attempt_at
  FOR UPDATE SKIP LOCKED
  LIMIT %(batch)s
)
UPDATE deliveries d
SET status = 'inflight', updated_at = now()
FROM due
WHERE d.delivery_id = due.delivery_id
RETURNING d.delivery_id, d.event_id, d.endpoint_id, d.attempt_count;
"""

LOAD_JOB = """
SELECT d.delivery_id, d.status, d.attempt_count, e.event_id, e.payload,
       ep.url, ep.secret, ep.retry_policy
FROM deliveries d
JOIN events e     ON e.event_id     = d.event_id
JOIN endpoints ep ON ep.endpoint_id = d.endpoint_id
WHERE d.delivery_id = %(id)s;
"""

INSERT_ATTEMPT = """
INSERT INTO delivery_attempts (delivery_id, attempt_no, http_status, error, latency_ms)
VALUES (%(id)s, %(no)s, %(status)s, %(error)s, %(latency)s);
"""

MARK_SUCCESS = """
UPDATE deliveries
SET status='succeeded', attempt_count=attempt_count+1, updated_at=now()
WHERE delivery_id=%(id)s;
"""

MARK_FAILURE = """
UPDATE deliveries
SET attempt_count=attempt_count+1, status=%(label)s,
    next_attempt_at=%(next_at)s, updated_at=now()
WHERE delivery_id=%(id)s;
"""

REAP_STALE = """
UPDATE deliveries
SET status='failed', updated_at=now()
WHERE status='inflight' AND updated_at < now() - %(lease)s * interval '1 second';
"""

MANUAL_RETRY = """
UPDATE deliveries
SET status='pending', next_attempt_at=now(), updated_at=now()
WHERE delivery_id=%(id)s AND status IN ('failed','exhausted')
RETURNING delivery_id;
"""

# Idempotent registration: an endpoint is a duplicate when the same tenant
# subscribes the same URL to the same (normalized) set of patterns.
FIND_ENDPOINT = """
SELECT endpoint_id
FROM endpoints
WHERE tenant_id = %(tenant_id)s::uuid
  AND url = %(url)s
  AND subscribed_types = %(patterns)s::text[]
LIMIT 1;
"""

REGISTER_ENDPOINT = """
INSERT INTO endpoints (tenant_id, url, secret, subscribed_types)
VALUES (%(tenant_id)s, %(url)s, %(secret)s, %(patterns)s)
ON CONFLICT (tenant_id, url, subscribed_types) DO NOTHING
RETURNING endpoint_id;
"""

ADD_SUBSCRIPTIONS = """
UPDATE endpoints
SET subscribed_types = ARRAY(SELECT DISTINCT unnest(subscribed_types || %(p)s))
WHERE endpoint_id = %(id)s
RETURNING endpoint_id;
"""

SET_RETRY_POLICY = """
UPDATE endpoints SET retry_policy = %(p)s WHERE endpoint_id = %(id)s
RETURNING endpoint_id;
"""

GET_DELIVERY = """
SELECT delivery_id, event_id, endpoint_id, status, attempt_count,
       next_attempt_at, updated_at
FROM deliveries WHERE delivery_id = %(id)s;
"""

# --------------------------------------------------------------------- read / UI

LIST_ENDPOINTS = """
SELECT ep.endpoint_id, ep.tenant_id, ep.url, ep.status,
       ep.subscribed_types, ep.retry_policy, ep.created_at,
       count(d.delivery_id) AS delivery_count
FROM endpoints ep
LEFT JOIN deliveries d ON d.endpoint_id = ep.endpoint_id
GROUP BY ep.endpoint_id
ORDER BY ep.created_at DESC;
"""

LIST_EVENTS = """
SELECT e.event_id, e.event_type, e.idempotency_key, e.created_at, e.fanned_out_at,
       count(d.delivery_id)                                              AS deliveries,
       count(*) FILTER (WHERE d.status = 'succeeded')                    AS succeeded,
       count(*) FILTER (WHERE d.status IN ('pending','failed','inflight')) AS in_progress,
       count(*) FILTER (WHERE d.status = 'exhausted')                    AS exhausted
FROM events e
LEFT JOIN deliveries d ON d.event_id = e.event_id
GROUP BY e.event_id
ORDER BY e.created_at DESC
LIMIT %(limit)s OFFSET %(offset)s;
"""

GET_EVENT = """
SELECT event_id, event_type, idempotency_key, payload, created_at, fanned_out_at
FROM events WHERE event_id = %(id)s;
"""

LIST_DELIVERIES_FOR_EVENT = """
SELECT d.delivery_id, d.status, d.attempt_count, d.next_attempt_at, d.updated_at,
       ep.endpoint_id, ep.url, ep.tenant_id
FROM deliveries d
JOIN endpoints ep ON ep.endpoint_id = d.endpoint_id
WHERE d.event_id = %(event_id)s
ORDER BY ep.url;
"""

LIST_ATTEMPTS = """
SELECT attempt_id, attempt_no, http_status, error, latency_ms, attempted_at
FROM delivery_attempts
WHERE delivery_id = %(id)s
ORDER BY attempted_at DESC, attempt_no DESC;
"""
