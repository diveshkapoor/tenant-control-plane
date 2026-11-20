"""Task queries.

Read-only by design. Tasks are created as a side effect of a tenant mutation and
advanced only by worker progress updates, so there is deliberately no method
here that lets anything create or modify one -- a client cannot drive a tenant's
lifecycle by poking its tasks.
"""

from __future__ import annotations

from collections.abc import Sequence
from uuid import UUID

import asyncpg

from contracts import TaskStatus, TaskType
from controlplane.domain.errors import TaskNotFound
from controlplane.domain.models import Task
from controlplane.repo import tasks
from controlplane.repo.pagination import Cursor, Page, build_page


class TaskQueryService:
    """Reads tasks. The only task-facing surface the HTTP API has."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def get(self, task_id: UUID) -> Task:
        async with self._pool.acquire() as conn:
            task = await tasks.get(conn, task_id)
        if task is None:
            raise TaskNotFound(f"no task with id {task_id}", details={"id": str(task_id)})
        return task

    async def list(
        self,
        *,
        tenant_id: UUID | None = None,
        types: Sequence[TaskType] | None = None,
        statuses: Sequence[TaskStatus] | None = None,
        limit: int,
        cursor: Cursor | None = None,
    ) -> Page[Task]:
        async with self._pool.acquire() as conn:
            rows = await tasks.list_tasks(
                conn,
                tenant_id=tenant_id,
                types=types,
                statuses=statuses,
                limit=limit + 1,
                cursor=cursor,
            )
        return build_page(rows, limit=limit, position=tasks.position)
