"""Reaper: releases deliveries a crashed worker left in 'inflight' back to 'failed'."""
import asyncio

from db.pool import pool
from db import queries as q
from core.config import settings


async def run() -> None:
    await pool.open()
    try:
        while True:
            async with pool.connection() as conn:
                await conn.execute(q.REAP_STALE, {"lease": settings.inflight_lease_s})
            await asyncio.sleep(settings.inflight_lease_s)
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(run())
