"""The transactional outbox.

:func:`enqueue` is called inside the same transaction as the tenant and task
writes. :func:`claim_batch` is called by the relay in a separate transaction and
takes ``FOR UPDATE SKIP LOCKED``, so several control-plane instances can run
relays concurrently without publishing the same row twice or blocking each
other.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

import asyncpg


@dataclass(frozen=True, slots=True)
class OutboxRecord:
    id: int
    event_id: UUID
    exchange: str
    routing_key: str
    payload: dict[str, Any]
    attempts: int


async def enqueue(
    conn: asyncpg.Connection,
    *,
    event_id: UUID,
    exchange: str,
    routing_key: str,
    payload: dict[str, Any],
) -> int:
    """Stage one event for publication. Must run in the caller's transaction.

    Nothing reaches the broker from here. If the surrounding transaction rolls
    back, this row rolls back with it and no event is ever published -- which is
    the entire point of the pattern.
    """
    row = await conn.fetchrow(
        """
        INSERT INTO outbox (event_id, exchange, routing_key, payload)
        VALUES ($1, $2, $3, $4::jsonb)
        RETURNING id
        """,
        event_id,
        exchange,
        routing_key,
        payload,
    )
    assert row is not None
    return int(row["id"])


async def claim_batch(conn: asyncpg.Connection, *, limit: int) -> list[OutboxRecord]:
    """Lock and return the oldest unpublished rows.

    ``SKIP LOCKED`` is what makes the relay horizontally scalable: a second
    instance steps over rows the first is already holding instead of waiting on
    them. Ordering by ``id`` keeps per-stream publication order the same as
    commit order in the common single-relay case.
    """
    rows = await conn.fetch(
        """
        SELECT id, event_id, exchange, routing_key, payload, attempts
          FROM outbox
         WHERE published_at IS NULL
         ORDER BY id
         LIMIT $1
           FOR UPDATE SKIP LOCKED
        """,
        limit,
    )
    return [
        OutboxRecord(
            id=row["id"],
            event_id=row["event_id"],
            exchange=row["exchange"],
            routing_key=row["routing_key"],
            payload=row["payload"],
            attempts=row["attempts"],
        )
        for row in rows
    ]


async def mark_published(conn: asyncpg.Connection, *, ids: Sequence[int], now: datetime) -> None:
    if not ids:
        return
    await conn.execute(
        "UPDATE outbox SET published_at = $2, last_error = NULL WHERE id = ANY($1::bigint[])",
        list(ids),
        now,
    )


async def record_failure(conn: asyncpg.Connection, *, ids: Sequence[int], error: str) -> None:
    """Count a failed publish attempt so a stuck event is visible, not invisible."""
    if not ids:
        return
    await conn.execute(
        """
        UPDATE outbox
           SET attempts   = attempts + 1,
               last_error = $2
         WHERE id = ANY($1::bigint[])
        """,
        list(ids),
        error[:1000],
    )


async def count_unpublished(conn: asyncpg.Connection) -> int:
    """Outbox backlog. Exposed on the readiness endpoint as a liveness signal."""
    value = await conn.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NULL")
    return int(value or 0)
