"""Database pool and migration runner.

Plain asyncpg with hand-written SQL rather than an ORM. The interesting parts of
this service are a conditional UPDATE that implements optimistic locking and a
few carefully ordered writes inside one transaction; both read better as SQL
than as ORM incantations, and there is no object graph to map.
"""

from __future__ import annotations

import hashlib
import importlib.resources
import json
import logging
from dataclasses import dataclass

import asyncpg

from controlplane.config import Settings

logger = logging.getLogger(__name__)

#: Arbitrary but fixed key for the advisory lock that serialises migrations, so
#: several instances booting at once cannot apply the same file twice.
_MIGRATION_LOCK_KEY = 0x7C0DE_01

_MIGRATIONS_PACKAGE = "controlplane.migrations"


async def _init_connection(conn: asyncpg.Connection) -> None:
    """Per-connection setup: hand jsonb back as Python objects, not strings."""
    await conn.set_type_codec(
        "jsonb",
        encoder=json.dumps,
        decoder=json.loads,
        schema="pg_catalog",
    )


async def create_pool(settings: Settings) -> asyncpg.Pool:
    """Open the connection pool."""
    pool = await asyncpg.create_pool(
        dsn=settings.database_url,
        min_size=settings.db_pool_min_size,
        max_size=settings.db_pool_max_size,
        command_timeout=settings.db_command_timeout_s,
        init=_init_connection,
    )
    if pool is None:  # pragma: no cover - asyncpg only returns None on misuse
        raise RuntimeError("failed to create the database pool")
    return pool


@dataclass(frozen=True, slots=True)
class Migration:
    name: str
    sql: str

    @property
    def checksum(self) -> str:
        return hashlib.sha256(self.sql.encode()).hexdigest()


def load_migrations() -> list[Migration]:
    """Read the bundled ``.sql`` files in lexical order.

    Migrations are shipped as package data rather than a directory next to the
    repository root so they resolve identically from a checkout, an installed
    wheel and a container image.
    """
    root = importlib.resources.files(_MIGRATIONS_PACKAGE)
    names = sorted(entry.name for entry in root.iterdir() if entry.name.endswith(".sql"))
    return [Migration(name=name, sql=(root / name).read_text(encoding="utf-8")) for name in names]


async def apply_migrations(pool: asyncpg.Pool) -> list[str]:
    """Apply any migrations this database has not seen. Returns the ones applied.

    Everything happens inside one transaction holding an advisory lock, so
    concurrent boots serialise rather than race. The lock is taken *before* the
    bookkeeping table is created, because ``CREATE TABLE IF NOT EXISTS`` is
    itself racy under concurrency.
    """
    migrations = load_migrations()
    applied: list[str] = []

    async with pool.acquire() as conn, conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock($1)", _MIGRATION_LOCK_KEY)
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
                name       text        PRIMARY KEY,
                checksum   text        NOT NULL,
                applied_at timestamptz NOT NULL DEFAULT now()
            )
            """
        )

        rows = await conn.fetch("SELECT name, checksum FROM schema_migrations")
        known = {row["name"]: row["checksum"] for row in rows}

        for migration in migrations:
            previous = known.get(migration.name)
            if previous is not None:
                if previous != migration.checksum:
                    raise RuntimeError(
                        f"migration {migration.name} has changed since it was applied "
                        f"(recorded checksum {previous[:12]}, file is {migration.checksum[:12]}); "
                        "add a new migration instead of editing an applied one"
                    )
                continue

            logger.info("applying migration", extra={"migration": migration.name})
            await conn.execute(migration.sql)
            await conn.execute(
                "INSERT INTO schema_migrations (name, checksum) VALUES ($1, $2)",
                migration.name,
                migration.checksum,
            )
            applied.append(migration.name)

    return applied


async def ping(pool: asyncpg.Pool) -> None:
    """Raise if the database is not reachable. Used by the readiness probe."""
    async with pool.acquire() as conn:
        await conn.execute("SELECT 1")
