"""Delivery worker: consume delivery IDs from the Redis consumer group, re-load
the row from Postgres, gate on its status, sign + POST, record the outcome and
next retry time, then XACK.
"""
import asyncio
import json
import socket
import time
from datetime import datetime, timezone

import httpx

from db.pool import pool
from db import queries as q
from bus import stream
from core.config import settings as s
from core.signing import sign
from core.backoff import resolve_policy

CONSUMER = f"{socket.gethostname()}-{id(object())}"   # unique per worker process

# 4xx means the subscriber rejected the request itself — re-sending the identical
# signed payload yields the identical rejection, so retrying is pointless. The two
# exceptions are transient: 408 (Request Timeout) and 429 (Too Many Requests).
RETRYABLE_4XX = {408, 429}


def _is_retryable(status: int) -> bool:
    """Should a non-2xx HTTP response be retried? 4xx client errors are terminal
    (except 408/429); 3xx and 5xx are retried."""
    if 400 <= status < 500:
        return status in RETRYABLE_4XX
    return True


async def run(concurrency: int | None = None) -> None:
    concurrency = concurrency or s.delivery_concurrency
    await pool.open()
    await stream.ensure_group()
    limits = httpx.Limits(max_connections=concurrency)
    try:
        async with httpx.AsyncClient(timeout=s.delivery_timeout_s, limits=limits) as client:
            while True:
                msgs = await stream.read(CONSUMER)             # blocks up to redis_block_ms
                msgs += await stream.claim_stale(CONSUMER)     # adopt crashed peers' unacked work
                if msgs:
                    await asyncio.gather(
                        *(_handle(client, mid, f["delivery_id"]) for mid, f in msgs))
    finally:
        await stream.close()
        await pool.close()


async def _handle(client, message_id: str, delivery_id: str) -> None:
    async with pool.connection() as conn:
        job = await (await conn.execute(q.LOAD_JOB, {"id": delivery_id})).fetchone()
    # Postgres is the gate: skip anything no longer in flight (done / reaped / re-published).
    if job is None or job["status"] != "inflight":
        await stream.ack(message_id)
        return
    try:
        await _deliver(client, job)
    finally:
        await stream.ack(message_id)


async def _deliver(client: httpx.AsyncClient, job: dict) -> None:
    policy = resolve_policy(job["retry_policy"], s.default_policy)   # endpoint override or default
    body = json.dumps(job["payload"], separators=(",", ":")).encode()
    headers = {
        "Content-Type": "application/json",
        "Webhook-Id": str(job["event_id"]),          # subscriber dedupes on this
        "Webhook-Signature": sign(job["secret"], body),
    }
    attempt_no = job["attempt_count"] + 1
    started = time.monotonic()
    try:
        resp = await client.post(job["url"], content=body, headers=headers)
        latency = int((time.monotonic() - started) * 1000)
        if 200 <= resp.status_code < 300:
            await _record_success(job, attempt_no, resp.status_code, latency)
        elif not _is_retryable(resp.status_code):
            # Permanent client error — dead-letter immediately, don't burn retries.
            await _record_failure(job, attempt_no, resp.status_code,
                                  f"http {resp.status_code} (not retried)",
                                  latency, policy, permanent=True)
        else:
            await _record_failure(job, attempt_no, resp.status_code, None, latency, policy)
    except httpx.RequestError as exc:
        latency = int((time.monotonic() - started) * 1000)
        await _record_failure(job, attempt_no, None, type(exc).__name__, latency, policy)


async def _record_success(job, no, status, latency):
    async with pool.connection() as conn:
        async with conn.transaction():
            await conn.execute(q.INSERT_ATTEMPT, {
                "id": job["delivery_id"], "no": no,
                "status": status, "error": None, "latency": latency})
            await conn.execute(q.MARK_SUCCESS, {"id": job["delivery_id"]})


async def _record_failure(job, no, status, error, latency, policy, permanent=False):
    # A permanent failure (non-retryable 4xx) dead-letters at once; otherwise we
    # exhaust only after the policy's max_attempts is reached.
    exhausted = permanent or policy.is_exhausted(no)
    next_at = datetime.now(timezone.utc) + policy.delay(job["attempt_count"])
    async with pool.connection() as conn:
        async with conn.transaction():
            await conn.execute(q.INSERT_ATTEMPT, {
                "id": job["delivery_id"], "no": no,
                "status": status, "error": error, "latency": latency})
            await conn.execute(q.MARK_FAILURE, {
                "id": job["delivery_id"],
                "label": "exhausted" if exhausted else "failed",
                "next_at": next_at})


if __name__ == "__main__":
    asyncio.run(run())
