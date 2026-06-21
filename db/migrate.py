"""Apply SQL migrations in db/migrations/ in filename order.

Usage:  python -m db.migrate
"""
import asyncio
import pathlib

import psycopg

from core.config import settings

MIGRATIONS_DIR = pathlib.Path(__file__).parent / "migrations"


async def migrate() -> None:
    files = sorted(MIGRATIONS_DIR.glob("*.sql"))
    if not files:
        print("no migrations found")
        return
    async with await psycopg.AsyncConnection.connect(settings.database_url, autocommit=True) as conn:
        for f in files:
            sql = f.read_text()
            print(f"applying {f.name} ...")
            await conn.execute(sql)
    print(f"applied {len(files)} migration(s)")


if __name__ == "__main__":
    asyncio.run(migrate())
