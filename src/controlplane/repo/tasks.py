"""Task persistence.

Tasks are never created or mutated by a client. They are inserted as a side
effect of a tenant mutation and advanced only by worker progress updates, so
this module has no "update arbitrary fields" entry point -- only
:func:`advance`, which is a guarded compare-and-swap on the status.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from uuid import UUID

import asyncpg

from contracts import TaskStatus, TaskType
from controlplane.domain.models import Task
from controlplane.repo.pagination import Cursor

_COLUMNS = "id, tenant_id, type, status, error_code, error_message, created_at, updated_at"


def _task(row: asyncpg.Record) -> Task:
    return Task(
        id=row["id"],
        tenant_id=row["tenant_id"],
        type=TaskType(row["type"]),
        status=TaskStatus(row["status"]),
        error_code=row["error_code"],
        error_message=row["error_message"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def position(task: Task) -> Cursor:
    return Cursor(created_at=task.created_at, id=task.id)


async def insert(
    conn: asyncpg.Connection,
    *,
    task_id: UUID,
    tenant_id: UUID,
    task_type: TaskType,
    now: datetime,
) -> Task:
    """Create a task in ``accepted``."""
    row = await conn.fetchrow(
        f"""
        INSERT INTO tasks (id, tenant_id, type, status, created_at, updated_at)
        VALUES ($1, $2, $3, 'accepted', $4, $4)
        RETURNING {_COLUMNS}
        """,
        task_id,
        tenant_id,
        task_type.value,
        now,
    )
    assert row is not None
    return _task(row)


async def get(conn: asyncpg.Connection, task_id: UUID) -> Task | None:
    row = await conn.fetchrow(f"SELECT {_COLUMNS} FROM tasks WHERE id = $1", task_id)
    return _task(row) if row else None


async def get_for_update(conn: asyncpg.Connection, task_id: UUID) -> Task | None:
    """Read a task and hold a row lock on it until the transaction ends.

    The inbound consumer takes this lock before deciding what to do with a
    progress update. Two deliveries of the same update then serialise on the row
    rather than both reading the old status and both deciding to apply it.
    """
    row = await conn.fetchrow(
        f"SELECT {_COLUMNS} FROM tasks WHERE id = $1 FOR UPDATE",
        task_id,
    )
    return _task(row) if row else None


async def list_tasks(
    conn: asyncpg.Connection,
    *,
    tenant_id: UUID | None = None,
    types: Sequence[TaskType] | None = None,
    statuses: Sequence[TaskStatus] | None = None,
    limit: int,
    cursor: Cursor | None = None,
) -> list[Task]:
    """List tasks, newest first, with the same keyset scheme as tenants."""
    rows = await conn.fetch(
        f"""
        SELECT {_COLUMNS}
          FROM tasks
         WHERE ($1::uuid   IS NULL OR tenant_id = $1::uuid)
           AND ($2::text[] IS NULL OR type   = ANY($2::text[]))
           AND ($3::text[] IS NULL OR status = ANY($3::text[]))
           AND ($4::timestamptz IS NULL OR (created_at, id) < ($4::timestamptz, $5::uuid))
         ORDER BY created_at DESC, id DESC
         LIMIT $6
        """,
        tenant_id,
        [task_type.value for task_type in types] if types else None,
        [status.value for status in statuses] if statuses else None,
        cursor.created_at if cursor else None,
        cursor.id if cursor else None,
        limit,
    )
    return [_task(row) for row in rows]


async def advance(
    conn: asyncpg.Connection,
    *,
    task_id: UUID,
    expected_status: TaskStatus,
    new_status: TaskStatus,
    error_code: str | None,
    error_message: str | None,
    now: datetime,
) -> Task | None:
    """Move a task forward, guarded on the status it is expected to be in.

    Returns ``None`` if the task had already moved -- the compare-and-swap that
    makes a redelivered update a no-op even if two consumers process it at the
    same instant.
    """
    row = await conn.fetchrow(
        f"""
        UPDATE tasks
           SET status        = $3,
               error_code    = $4,
               error_message = $5,
               updated_at    = $6
         WHERE id     = $1
           AND status = $2
        RETURNING {_COLUMNS}
        """,
        task_id,
        expected_status.value,
        new_status.value,
        error_code,
        error_message,
        now,
    )
    return _task(row) if row else None
