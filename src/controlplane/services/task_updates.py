"""Applying a worker progress update.

This is the inbound half of the messaging contract and the place where
at-least-once delivery is made safe. Three independent mechanisms cooperate, all
inside one transaction:

1. **A row lock on the task.** Two deliveries of the same update serialise on
   it instead of both reading the old status and both deciding to act.
2. **The state machine.** :func:`decide_task_progress` only ever moves a task
   forward, so a reordered or replayed update cannot regress it.
3. **The idempotency ledger.** The ``update_id`` is inserted in the same
   transaction as the effect, so "seen" and "applied" commit together.

Any one of these would stop a double-apply in the common case. Together they
also cover the awkward ones -- two consumers racing on the same message, and a
``done`` that overtakes its own ``in_progress``.
"""

from __future__ import annotations

import enum
from dataclasses import dataclass
from uuid import UUID

import asyncpg

from contracts import TaskProgress, now_utc
from controlplane.domain.models import Task, Tenant
from controlplane.domain.state import (
    TASK_INFLIGHT_TENANT_STATUS,
    ProgressDecision,
    decide_task_progress,
    tenant_status_after_task,
)
from controlplane.repo import idempotency, tasks, tenants


class ApplyOutcome(enum.StrEnum):
    """What happened to an inbound update. Reported in logs and metrics."""

    #: The task moved forward (and the tenant with it, if the task finished).
    APPLIED = "applied"
    #: A valid update that is not a forward move: reordered, or for a task that
    #: has already finished. Acknowledged, nothing changed.
    IGNORED = "ignored"
    #: This exact ``update_id`` has been handled before.
    DUPLICATE = "duplicate"
    #: There is no such task. The control plane writes a task before it
    #: publishes the event, so a worker can only ever learn of a task that
    #: exists -- an unknown id means a hand-crafted or corrupted message, and it
    #: belongs on the dead-letter queue rather than being retried forever.
    UNKNOWN_TASK = "unknown_task"


@dataclass(frozen=True, slots=True)
class ApplyResult:
    outcome: ApplyOutcome
    task: Task | None = None
    tenant: Tenant | None = None

    @property
    def handled(self) -> bool:
        """True if the message can be acknowledged."""
        return self.outcome is not ApplyOutcome.UNKNOWN_TASK


class TaskUpdateService:
    """Applies :class:`TaskProgress` messages to tasks and tenants."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def apply(self, update: TaskProgress) -> ApplyResult:
        """Apply one progress update. Safe to call any number of times per update."""
        async with self._pool.acquire() as conn, conn.transaction():
            return await self._apply_in_transaction(conn, update)

    async def _apply_in_transaction(
        self, conn: asyncpg.Connection, update: TaskProgress
    ) -> ApplyResult:
        # Locks the task row for the rest of the transaction.
        task = await tasks.get_for_update(conn, update.task_id)
        if task is None:
            return ApplyResult(outcome=ApplyOutcome.UNKNOWN_TASK)

        decision = decide_task_progress(task.status, update.status)

        # Record the decision before acting on it. If this update_id has been
        # seen before, `remember` returns False and we stop here -- whatever the
        # first delivery decided stands.
        first_delivery = await idempotency.remember(
            conn,
            update_id=update.update_id,
            task_id=update.task_id,
            status=update.status,
            decision=decision,
        )
        if not first_delivery:
            return ApplyResult(outcome=ApplyOutcome.DUPLICATE, task=task)

        if decision is ProgressDecision.IGNORE:
            return ApplyResult(outcome=ApplyOutcome.IGNORED, task=task)

        advanced = await tasks.advance(
            conn,
            task_id=task.id,
            expected_status=task.status,
            new_status=update.status,
            error_code=update.error.code if update.error else task.error_code,
            error_message=update.error.message if update.error else task.error_message,
            # Our own clock, not update.occurred_at: updated_at means "when this
            # service last changed the row". Trusting a remote clock for it makes
            # timestamps jump backwards the first time a worker's clock drifts.
            now=now_utc(),
        )
        if advanced is None:
            # Lost the compare-and-swap. Only reachable if the row moved despite
            # the lock, which the lock makes impossible -- kept because
            # "guard returned nothing" must never be read as "write succeeded".
            return ApplyResult(outcome=ApplyOutcome.IGNORED, task=task)

        tenant = await self._apply_to_tenant(conn, task=advanced)
        return ApplyResult(outcome=ApplyOutcome.APPLIED, task=advanced, tenant=tenant)

    @staticmethod
    async def _apply_to_tenant(conn: asyncpg.Connection, *, task: Task) -> Tenant | None:
        """Move the tenant if this task outcome is terminal. Returns the new tenant."""
        tenant = await tenants.get(conn, task.tenant_id)
        if tenant is None:  # pragma: no cover - a foreign key makes this impossible
            return None

        next_status = tenant_status_after_task(
            task_type=task.type,
            task_status=task.status,
            tenant_status=tenant.status,
        )
        if next_status is None:
            return tenant

        return await tenants.apply_task_outcome(
            conn,
            tenant_id=tenant.id,
            expected_status=TASK_INFLIGHT_TENANT_STATUS[task.type],
            new_status=next_status,
            now=now_utc(),
        )

    async def task_exists(self, task_id: UUID) -> bool:
        async with self._pool.acquire() as conn:
            return await tasks.get(conn, task_id) is not None
