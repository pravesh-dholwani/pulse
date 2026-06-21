"""Fan-out worker: turns each new event into one deliveries row per matching endpoint."""
import asyncio

from db.pool import pool
from db import queries as q
from core.config import settings
from core.matching import candidate_patterns


async def run() -> None:
    await pool.open()
    try:
        while True:
            worked = await _drain_batch()
            if not worked:
                await asyncio.sleep(settings.idle_sleep_s)
    finally:
        await pool.close()


async def _drain_batch() -> int:
    async with pool.connection() as conn:
        async with conn.transaction():            # locks held until commit
            rows = await (await conn.execute(
                q.CLAIM_UNFANNED, {"batch": settings.claim_batch})).fetchall()
            for ev in rows:
                await conn.execute(q.FANOUT_INSERT, {
                    "event_id": ev["event_id"],
                    "cands": candidate_patterns(ev["event_type"]),
                })
                await conn.execute(q.MARK_FANNED, {"event_id": ev["event_id"]})
    return len(rows)


if __name__ == "__main__":
    asyncio.run(run())
