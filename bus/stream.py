"""Dispatch broker: a thin wrapper over Redis Streams.

Messages carry only a ``delivery_id``; the delivery worker re-loads authoritative
state from Postgres. The consumer group gives at-least-once dispatch, with
``XAUTOCLAIM`` adopting entries a crashed consumer read but never acked.
"""
import redis.asyncio as redis

from core.config import settings

_pool = redis.from_url(settings.redis_url, decode_responses=True)


async def ensure_group() -> None:
    """Create the stream + consumer group once (idempotent)."""
    try:
        await _pool.xgroup_create(settings.stream_key, settings.consumer_group,
                                  id="0", mkstream=True)
    except redis.ResponseError as e:
        if "BUSYGROUP" not in str(e):   # group already exists
            raise


async def publish(delivery_id: str) -> None:
    await _pool.xadd(settings.stream_key, {"delivery_id": delivery_id})


async def read(consumer: str) -> list[tuple[str, dict]]:
    """New messages for this consumer (blocking up to redis_block_ms)."""
    resp = await _pool.xreadgroup(
        settings.consumer_group, consumer,
        {settings.stream_key: ">"},
        count=settings.redis_read_count, block=settings.redis_block_ms,
    )
    return [(mid, fields) for _, entries in (resp or []) for mid, fields in entries]


async def claim_stale(consumer: str) -> list[tuple[str, dict]]:
    """Reclaim entries a crashed consumer read but never ack'd."""
    _, entries, _ = await _pool.xautoclaim(
        settings.stream_key, settings.consumer_group, consumer,
        min_idle_time=settings.redis_claim_idle_ms, count=settings.redis_read_count,
    )
    return [(mid, fields) for mid, fields in entries if fields]


async def ack(message_id: str) -> None:
    await _pool.xack(settings.stream_key, settings.consumer_group, message_id)


async def close() -> None:
    await _pool.aclose()
