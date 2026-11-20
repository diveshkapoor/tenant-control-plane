"""Tenant persistence.

The two interesting queries are :func:`mutate` and :func:`apply_task_outcome`.
Both are single conditional UPDATEs: every guard the state machine cares about
is in the ``WHERE`` clause, so the check and the write are one atomic step. That
is what makes two simultaneous PATCHes with the same version resolve to exactly
one winner without any application-level locking.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

import asyncpg

from contracts import TenantStatus
from controlplane.domain.errors import TenantAlreadyExists
from controlplane.domain.models import Tenant
from controlplane.repo.pagination import Cursor

_COLUMNS = "id, slug, name, status, version, created_at, updated_at"


def _tenant(row: asyncpg.Record) -> Tenant:
    return Tenant(
        id=row["id"],
        slug=row["slug"],
        name=row["name"],
        status=TenantStatus(row["status"]),
        version=row["version"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


@dataclass(frozen=True, slots=True)
class TenantView:
    """A tenant plus its open task, if it has one.

    Read model for the API. The open task id is genuinely useful to a client --
    it is what you poll while a tenant is provisioning -- and because at most one
    open task can exist per tenant it is a single nullable column rather than a
    collection. Joining it in the same query avoids an N+1 on list endpoints.
    """

    tenant: Tenant
    current_task_id: UUID | None

    def position(self) -> Cursor:
        return Cursor(created_at=self.tenant.created_at, id=self.tenant.id)


def _view(row: asyncpg.Record) -> TenantView:
    return TenantView(tenant=_tenant(row), current_task_id=row["current_task_id"])


# The open task is matched by the same predicate as the partial unique index
# that asserts there is at most one, so this join can never fan a tenant out
# into several rows.
_VIEW_FROM = """
    FROM tenants t
    LEFT JOIN tasks open_task
           ON open_task.tenant_id = t.id
          AND open_task.status IN ('accepted', 'in_progress')
"""

_VIEW_COLUMNS = """
    t.id, t.slug, t.name, t.status, t.version, t.created_at, t.updated_at,
    open_task.id AS current_task_id
"""


async def insert(
    conn: asyncpg.Connection,
    *,
    tenant_id: UUID,
    slug: str,
    name: str,
    status: TenantStatus,
    now: datetime,
) -> Tenant:
    """Create a tenant at version 1.

    The unique index on ``slug`` is the arbiter for concurrent creates: the
    loser's INSERT raises a unique violation, which becomes
    ``tenant_already_exists``. Checking for the slug first and then inserting
    would be a race; letting the database decide is not.
    """
    try:
        row = await conn.fetchrow(
            f"""
            INSERT INTO tenants (id, slug, name, status, version, created_at, updated_at)
            VALUES ($1, $2, $3, $4, 1, $5, $5)
            RETURNING {_COLUMNS}
            """,
            tenant_id,
            slug,
            name,
            status.value,
            now,
        )
    except asyncpg.UniqueViolationError as exc:
        raise TenantAlreadyExists(
            f"a tenant with slug {slug!r} already exists",
            details={"slug": slug},
        ) from exc

    assert row is not None  # RETURNING on a successful INSERT always yields a row
    return _tenant(row)


async def get(conn: asyncpg.Connection, tenant_id: UUID) -> Tenant | None:
    row = await conn.fetchrow(f"SELECT {_COLUMNS} FROM tenants WHERE id = $1", tenant_id)
    return _tenant(row) if row else None


async def get_view(conn: asyncpg.Connection, tenant_id: UUID) -> TenantView | None:
    row = await conn.fetchrow(
        f"SELECT {_VIEW_COLUMNS} {_VIEW_FROM} WHERE t.id = $1",
        tenant_id,
    )
    return _view(row) if row else None


async def list_views(
    conn: asyncpg.Connection,
    *,
    statuses: Sequence[TenantStatus] | None = None,
    slug: str | None = None,
    limit: int,
    cursor: Cursor | None = None,
) -> list[TenantView]:
    """List tenants, newest first. Fetches ``limit`` rows exactly as asked.

    Filters are passed as nullable parameters rather than concatenated into the
    SQL, so there is one prepared statement and no string building anywhere near
    user input.
    """
    rows = await conn.fetch(
        f"""
        SELECT {_VIEW_COLUMNS}
        {_VIEW_FROM}
        WHERE ($1::text[] IS NULL OR t.status = ANY($1::text[]))
          AND ($2::text   IS NULL OR t.slug = $2::text)
          AND ($3::timestamptz IS NULL OR (t.created_at, t.id) < ($3::timestamptz, $4::uuid))
        ORDER BY t.created_at DESC, t.id DESC
        LIMIT $5
        """,
        [status.value for status in statuses] if statuses else None,
        slug,
        cursor.created_at if cursor else None,
        cursor.id if cursor else None,
        limit,
    )
    return [_view(row) for row in rows]


async def mutate(
    conn: asyncpg.Connection,
    *,
    tenant_id: UUID,
    expected_version: int | None,
    allowed_from: Sequence[TenantStatus],
    new_status: TenantStatus,
    name: str | None,
    now: datetime,
) -> Tenant | None:
    """Apply a client-requested mutation, or return ``None`` if a guard failed.

    One statement enforces all three preconditions at once -- the tenant exists,
    the client's ``version`` is current, and the status permits the mutation --
    and performs the write. There is no window between checking and writing for
    a competing request to slip through, so of two simultaneous PATCHes carrying
    the same version exactly one can match and the other matches nothing.

    ``expected_version`` is optional because optimistic locking is mandatory on
    PATCH but advisory on DELETE: a caller who passes a version gets it checked,
    a caller who omits it is saying "whatever version it is now".

    ``None`` means "no row satisfied the guards"; the caller re-reads the tenant
    to work out *which* guard failed and raise the right error.
    """
    row = await conn.fetchrow(
        f"""
        UPDATE tenants
           SET name       = COALESCE($5, name),
               status     = $4,
               version    = version + 1,
               updated_at = $6
         WHERE id      = $1
           AND ($2::integer IS NULL OR version = $2::integer)
           AND status  = ANY($3::text[])
        RETURNING {_COLUMNS}
        """,
        tenant_id,
        expected_version,
        [status.value for status in allowed_from],
        new_status.value,
        name,
        now,
    )
    return _tenant(row) if row else None


async def apply_task_outcome(
    conn: asyncpg.Connection,
    *,
    tenant_id: UUID,
    expected_status: TenantStatus,
    new_status: TenantStatus,
    now: datetime,
) -> Tenant | None:
    """Move a tenant because one of its tasks finished.

    Driven by the worker, so there is no client version to check -- instead the
    current status is the compare-and-swap condition. A redelivered terminal
    update finds the tenant already moved, matches no row, and returns ``None``,
    which is what keeps the version counter from being bumped twice for one
    logical outcome.

    The version still increments, because the requirements count a
    worker-applied status change as a mutation like any other.
    """
    row = await conn.fetchrow(
        f"""
        UPDATE tenants
           SET status     = $3,
               version    = version + 1,
               updated_at = $4
         WHERE id     = $1
           AND status = $2
        RETURNING {_COLUMNS}
        """,
        tenant_id,
        expected_status.value,
        new_status.value,
        now,
    )
    return _tenant(row) if row else None
