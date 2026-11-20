"""Message schemas exchanged over the broker, plus the timestamp format.

Two messages, one in each direction:

    control plane --(TaskDispatched)--> worker
    worker        --(TaskProgress)----> control plane

Both are plain JSON. Readers are deliberately *tolerant*: unknown fields are
ignored rather than rejected, so a newer publisher can add fields without
turning every message into a poison message for an older consumer. Breaking
changes are signalled by bumping ``schema_version``, which the consumer checks
explicitly and rejects loudly.
"""

from __future__ import annotations

import enum
from datetime import UTC, datetime
from typing import Literal
from uuid import NAMESPACE_URL, UUID, uuid5

from pydantic import BaseModel, ConfigDict, Field

# Bumped only for a breaking change to either message. The consumer refuses a
# version it does not understand instead of guessing.
SCHEMA_VERSION = 1


class TaskType(enum.StrEnum):
    """The kind of provisioning work a task represents."""

    DEPLOY = "deploy"
    UPDATE = "update"
    DESTROY = "destroy"


class TaskStatus(enum.StrEnum):
    """Lifecycle of a task. ``DONE`` and ``FAILED`` are terminal."""

    ACCEPTED = "accepted"
    IN_PROGRESS = "in_progress"
    DONE = "done"
    FAILED = "failed"


class TenantStatus(enum.StrEnum):
    """Lifecycle of a tenant. ``DESTROYED`` is terminal."""

    PROVISIONING = "provisioning"
    ACTIVE = "active"
    UPDATING = "updating"
    DESTROYING = "destroying"
    DESTROYED = "destroyed"
    FAILED = "failed"


# ---------------------------------------------------------------------------
# Timestamps
# ---------------------------------------------------------------------------


def now_utc() -> datetime:
    """Current time as a timezone-aware UTC datetime.

    A single chokepoint for "now" so tests can monkeypatch it and so no caller
    is tempted to reach for the naive ``datetime.utcnow()``.
    """
    return datetime.now(UTC)


def iso_ms(value: datetime) -> str:
    """Render a datetime as ISO 8601 with exactly milliseconds and a ``Z``.

    ``2026-11-20T07:35:12.123Z``

    ``datetime.isoformat()`` is not usable directly: it emits microseconds (six
    digits), drops the fractional part entirely when it happens to be zero, and
    writes ``+00:00`` rather than ``Z``. The contract asks for one stable shape,
    so the shape is built explicitly here.
    """
    if value.tzinfo is None:
        raise ValueError("refusing to serialise a naive datetime; pass a tz-aware value")
    utc = value.astimezone(UTC)
    millis = utc.microsecond // 1000
    return f"{utc:%Y-%m-%dT%H:%M:%S}.{millis:03d}Z"


# ---------------------------------------------------------------------------
# Idempotency key
# ---------------------------------------------------------------------------

# Namespace for deriving progress-update ids. Any constant UUID works; it is
# fixed here so both sides compute the same key for the same (task, status).
_UPDATE_NAMESPACE = uuid5(NAMESPACE_URL, "https://control-plane.local/task-updates")


def progress_update_id(task_id: UUID, status: TaskStatus) -> UUID:
    """Derive the stable idempotency key for a progress update.

    The key is a function of ``(task_id, status)`` rather than a fresh random
    UUID per publish. That is the whole trick behind at-least-once safety here:
    a worker that publishes ``done``, crashes before acking, and republishes
    ``done`` after redelivery produces the *identical* key, so the control plane
    recognises the second copy as already-applied work.

    The implied constraint is that there is at most one meaningful update per
    ``(task, status)`` pair, which is true for this lifecycle -- a task enters
    each status once.
    """
    return uuid5(_UPDATE_NAMESPACE, f"{task_id}:{status.value}")


# ---------------------------------------------------------------------------
# Snapshots embedded in messages
# ---------------------------------------------------------------------------


class _Message(BaseModel):
    """Base for every wire message: tolerant reader, immutable once parsed."""

    model_config = ConfigDict(extra="ignore", frozen=True)


class TaskSnapshot(_Message):
    """The task as it stood when the event was written."""

    id: UUID
    type: TaskType
    tenant_id: UUID
    status: TaskStatus
    created_at: str
    updated_at: str


class TenantSnapshot(_Message):
    """Enough of the tenant for the worker to do its job without a callback."""

    id: UUID
    slug: str
    name: str
    status: TenantStatus
    version: int


class TaskFailure(_Message):
    """Why a task failed. Carried on ``TaskProgress`` when status is ``failed``."""

    code: str
    message: str


# ---------------------------------------------------------------------------
# Outbound: control plane -> worker
# ---------------------------------------------------------------------------


class TaskDispatched(_Message):
    """A task has been durably committed and is ready to be worked on.

    The task *is* the event, so ``event_id`` is the task's own id. Everything
    the requirements ask a consumer to recover -- the task's id, type,
    tenant_id and status -- is on ``task``; the embedded ``tenant`` is a
    convenience so the worker does not have to call back into the API.
    """

    schema_version: int = SCHEMA_VERSION
    event_type: Literal["task.dispatched"] = "task.dispatched"
    event_id: UUID
    occurred_at: str
    task: TaskSnapshot
    tenant: TenantSnapshot

    @classmethod
    def build(
        cls,
        *,
        task: TaskSnapshot,
        tenant: TenantSnapshot,
        occurred_at: datetime | None = None,
    ) -> TaskDispatched:
        return cls(
            event_id=task.id,
            occurred_at=iso_ms(occurred_at or now_utc()),
            task=task,
            tenant=tenant,
        )


# ---------------------------------------------------------------------------
# Inbound: worker -> control plane
# ---------------------------------------------------------------------------


class TaskProgress(_Message):
    """The worker reporting where a task has got to.

    ``update_id`` is the idempotency key and ``task_id`` is the reference to the
    task being updated -- the two things the requirements insist this message
    must carry.
    """

    schema_version: int = SCHEMA_VERSION
    event_type: Literal["task.progress"] = "task.progress"
    update_id: UUID
    task_id: UUID
    tenant_id: UUID
    status: TaskStatus
    occurred_at: str
    # Which delivery attempt the worker was on when it produced this update.
    # Purely diagnostic; it never affects how the update is applied.
    attempt: int = Field(default=1, ge=1)
    error: TaskFailure | None = None

    @classmethod
    def build(
        cls,
        *,
        task_id: UUID,
        tenant_id: UUID,
        status: TaskStatus,
        attempt: int = 1,
        error: TaskFailure | None = None,
        occurred_at: datetime | None = None,
    ) -> TaskProgress:
        return cls(
            update_id=progress_update_id(task_id, status),
            task_id=task_id,
            tenant_id=tenant_id,
            status=status,
            attempt=attempt,
            error=error,
            occurred_at=iso_ms(occurred_at or now_utc()),
        )
