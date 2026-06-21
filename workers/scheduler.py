"""Scheduler (poller): the only thing that reads CLAIM_DUE.

Marks due rows 'inflight' (so it won't re-publish them) and XADDs their delivery
IDs onto the Redis stream. Run as a single instance (or leader-elected) to avoid
publishing the same due row twice; even a brief double-up is absorbed by the
Redis consumer group plus the Postgres status gate.
"""
import asyncio

from db.pool import pool
from db import queries as q
from bus import stream
from core.config import settings as s


async def run() -> None:
    await pool.open()
    await stream.ensure_group()
    try:
        while True:
            async with pool.connection() as conn:
                due = await (await conn.execute(
                    q.CLAIM_DUE, {"batch": s.claim_batch})).fetchall()
            for row in due:
                await stream.publish(str(row["delivery_id"]))
            if not due:
                await asyncio.sleep(s.idle_sleep_s)
    finally:
        await stream.close()
        await pool.close()


if __name__ == "__main__":
    asyncio.run(run())
