"""Tenant use cases.

This is where the three things the requirements care about meet: the state
machine decides whether a mutation is legal, one transaction writes the tenant,
its task and the outbox row together, and only after that commit does anything
get published.

Every method follows the same shape:

    1. plan the mutation (pure, raises if the status forbids it)
    2. one transaction: write tenant, write task, stage the event
    3. after the commit returns, nudge the relay

Step 3 cannot run before step 2 completes, and if step 2 raises there is nothing
to publish because the outbox row went back with the transaction.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import NoReturn
from uuid import UUID, uuid4

import asyncpg

from contracts import (
    TASKS_EXCHANGE,
    TaskDispatched,
    TaskSnapshot,
    TenantSnapshot,
    TenantStatus,
    iso_ms,
    now_utc,
    task_routing_key,
)
from controlplane.domain.errors import BadRequest, TenantNotFound, TenantVersionConflict
from controlplane.domain.models import Task, Tenant, slug_error
from controlplane.domain.state import (
    MUTATION_ALLOWED_FROM,
    MUTATION_TARGET_STATUS,
    MUTATION_TASK_TYPE,
    TenantMutation,
    plan_mutation,
)
from controlplane.repo import outbox, tasks, tenants
from controlplane.repo.pagination import Cursor, Page, build_page
from controlplane.repo.tenants import TenantView


def _dispatch_payload(task: Task, tenant: Tenant) -> dict[str, object]:
    """Render the outbound event exactly as it will appear on the wire."""
    event = TaskDispatched.build(
        task=TaskSnapshot(
            id=task.id,
            type=task.type,
            tenant_id=task.tenant_id,
            status=task.status,
            created_at=iso_ms(task.created_at),
            updated_at=iso_ms(task.updated_at),
        ),
        tenant=TenantSnapshot(
            id=tenant.id,
            slug=tenant.slug,
            name=tenant.name,
            status=tenant.status,
            version=tenant.version,
        ),
    )
    return event.model_dump(mode="json")


class TenantService:
    """Use cases for tenants. Owns transactions; the API layer owns HTTP."""

    def __init__(
        self,
        pool: asyncpg.Pool,
        *,
        notify_outbox: Callable[[], None] | None = None,
    ) -> None:
        self._pool = pool
        # Called after a successful commit to wake the outbox relay so the event
        # goes out in milliseconds instead of on the next poll tick. It is an
        # optimisation and nothing more: if it is never called, or raises, the
        # relay still picks the row up on its next pass.
        self._notify_outbox = notify_outbox or (lambda: None)

    # ------------------------------------------------------------------ reads

    async def get(self, tenant_id: UUID) -> TenantView:
        async with self._pool.acquire() as conn:
            view = await tenants.get_view(conn, tenant_id)
        if view is None:
            raise TenantNotFound(f"no tenant with id {tenant_id}", details={"id": str(tenant_id)})
        return view

    async def list(
        self,
        *,
        statuses: Sequence[TenantStatus] | None = None,
        slug: str | None = None,
        limit: int,
        cursor: Cursor | None = None,
    ) -> Page[TenantView]:
        async with self._pool.acquire() as conn:
            # One row more than asked for, so the presence of a next page is
            # known without a second query.
            rows = await tenants.list_views(
                conn, statuses=statuses, slug=slug, limit=limit + 1, cursor=cursor
            )
        return build_page(rows, limit=limit, position=lambda view: view.position())

    # ----------------------------------------------------------------- writes

    async def create(self, *, slug: str, name: str) -> TenantView:
        """Create a tenant in ``provisioning`` with an ``accepted`` deploy task."""
        self._validate(slug=slug, name=name)

        plan = plan_mutation(TenantMutation.CREATE, None)
        now = now_utc()
        tenant_id = uuid4()
        task_id = uuid4()

        async with self._pool.acquire() as conn, conn.transaction():
            tenant = await tenants.insert(
                conn,
                tenant_id=tenant_id,
                slug=slug,
                name=name.strip(),
                status=plan.tenant_status,
                now=now,
            )
            task = await tasks.insert(
                conn,
                task_id=task_id,
                tenant_id=tenant.id,
                task_type=plan.task_type,
                now=now,
            )
            await self._stage(conn, task=task, tenant=tenant)

        self._notify_outbox()
        return TenantView(tenant=tenant, current_task_id=task.id)

    async def update(self, tenant_id: UUID, *, version: int, name: str | None) -> TenantView:
        """Partially update a tenant: moves it to ``updating`` and creates an update task."""
        if name is not None:
            self._validate(name=name)
        return await self._mutate(
            tenant_id,
            mutation=TenantMutation.UPDATE,
            version=version,
            name=name.strip() if name is not None else None,
        )

    async def destroy(self, tenant_id: UUID, *, version: int | None = None) -> TenantView:
        """Begin destroying a tenant: moves it to ``destroying`` and creates a destroy task."""
        return await self._mutate(
            tenant_id,
            mutation=TenantMutation.DESTROY,
            version=version,
            name=None,
        )

    # ---------------------------------------------------------------- internal

    @staticmethod
    def _validate(*, slug: str | None = None, name: str | None = None) -> None:
        """Re-check the domain rules at the service boundary.

        The API schemas validate these too. Duplicating the check is deliberate:
        the service is callable from the consumer and from tests, and a domain
        invariant that only holds when you come in through HTTP is not an
        invariant.
        """
        if slug is not None and (reason := slug_error(slug)) is not None:
            raise BadRequest(reason, details={"field": "slug"})
        if name is not None and not name.strip():
            raise BadRequest("name must not be empty", details={"field": "name"})

    async def _stage(self, conn: asyncpg.Connection, *, task: Task, tenant: Tenant) -> None:
        await outbox.enqueue(
            conn,
            event_id=task.id,
            exchange=TASKS_EXCHANGE,
            routing_key=task_routing_key(task.type),
            payload=_dispatch_payload(task, tenant),
        )

    async def _mutate(
        self,
        tenant_id: UUID,
        *,
        mutation: TenantMutation,
        version: int | None,
        name: str | None,
    ) -> TenantView:
        # The *shape* of the mutation (target status, task type) is static. Whether
        # it is legal for this particular tenant is decided atomically by the
        # conditional UPDATE below, not by a read-then-write here.
        allowed_from = MUTATION_ALLOWED_FROM[mutation]
        target_status = MUTATION_TARGET_STATUS[mutation]
        task_type = MUTATION_TASK_TYPE[mutation]
        now = now_utc()
        task_id = uuid4()

        async with self._pool.acquire() as conn, conn.transaction():
            tenant = await tenants.mutate(
                conn,
                tenant_id=tenant_id,
                expected_version=version,
                allowed_from=sorted(allowed_from),
                new_status=target_status,
                name=name,
                now=now,
            )
            if tenant is None:
                # Nothing matched. Re-read inside the same transaction to find
                # out which of the three guards actually failed, so the client
                # gets a specific contract error instead of a generic conflict.
                await self._explain_failed_mutation(
                    conn, tenant_id=tenant_id, mutation=mutation, version=version
                )

            task = await tasks.insert(
                conn,
                task_id=task_id,
                tenant_id=tenant.id,
                task_type=task_type,
                now=now,
            )
            await self._stage(conn, task=task, tenant=tenant)

        self._notify_outbox()
        return TenantView(tenant=tenant, current_task_id=task.id)

    @staticmethod
    async def _explain_failed_mutation(
        conn: asyncpg.Connection,
        *,
        tenant_id: UUID,
        mutation: TenantMutation,
        version: int | None,
    ) -> NoReturn:
        """Always raises. Turns "no row matched" into the right contract error.

        Precedence is deliberate: missing tenant, then stale version, then
        disallowed status. Version comes before status because a caller holding a
        stale version is holding a stale view of *everything*, status included --
        telling them to re-read is more actionable than telling them about a
        status they are no longer looking at. It is also the honest answer to the
        canonical race: two PATCHes with the same version, where the loser's view
        went stale the instant the winner committed.
        """
        current = await tenants.get(conn, tenant_id)
        if current is None:
            raise TenantNotFound(f"no tenant with id {tenant_id}", details={"id": str(tenant_id)})

        if version is not None and current.version != version:
            raise TenantVersionConflict(
                f"tenant is at version {current.version}, request carried {version}",
                details={
                    "id": str(tenant_id),
                    "expected_version": version,
                    "current_version": current.version,
                },
            )

        # Raises TenantUpdateNotAllowed with the current status and the statuses
        # the mutation is permitted from.
        plan_mutation(mutation, current.status)

        # Unreachable in practice: the row failed to match, yet every guard now
        # reads as satisfied, which means it changed under us between the UPDATE
        # and this re-read. "Your view is stale, read again" is the truthful
        # answer rather than pretending the write succeeded.
        raise TenantVersionConflict(
            "tenant changed concurrently; re-read it and retry",
            details={"id": str(tenant_id), "current_version": current.version},
        )


__all__ = ["TenantService", "TenantView"]
