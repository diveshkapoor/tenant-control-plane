"""The inbound idempotency ledger.

Every progress update carries an ``update_id``. Recording it is part of the same
transaction that applies the update, so "we have seen this" and "we have acted
on this" are committed together. There is no window in which one is true and the
other is not, which is the usual way an idempotency check ends up not being one.
"""

from __future__ import annotations

from uuid import UUID

import asyncpg

from contracts import TaskStatus
from controlplane.domain.state import ProgressDecision


async def remember(
    conn: asyncpg.Connection,
    *,
    update_id: UUID,
    task_id: UUID,
    status: TaskStatus,
    decision: ProgressDecision,
) -> bool:
    """Record that this update was handled. ``False`` if it already was.

    ``ON CONFLICT DO NOTHING`` turns the primary key into the deduplication
    gate. If a concurrent transaction is mid-flight with the same id, Postgres
    blocks here until it finishes and then reports the conflict, so two
    simultaneous deliveries of one update cannot both be treated as the first.
    """
    row = await conn.fetchrow(
        """
        INSERT INTO processed_task_updates (update_id, task_id, status, decision)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (update_id) DO NOTHING
        RETURNING update_id
        """,
        update_id,
        task_id,
        status.value,
        decision.value,
    )
    return row is not None


async def was_processed(conn: asyncpg.Connection, update_id: UUID) -> bool:
    """Read-only check, used by tests and diagnostics rather than the hot path."""
    value = await conn.fetchval(
        "SELECT 1 FROM processed_task_updates WHERE update_id = $1", update_id
    )
    return value is not None
