"""Shared async connection pool. Opened in each process's lifecycle/entrypoint."""
from psycopg_pool import AsyncConnectionPool
from psycopg.rows import dict_row

from core.config import settings

pool = AsyncConnectionPool(
    conninfo=settings.database_url,
    min_size=settings.db_pool_min,
    max_size=settings.db_pool_max,
    kwargs={"row_factory": dict_row},
    open=False,
)
