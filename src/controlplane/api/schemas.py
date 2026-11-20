"""HTTP request and response models.

Separate from the domain entities on purpose. The entity is what the service
reasons about; these are what the API promises. Keeping them apart means a
refactor inside the domain cannot accidentally change the public contract, and
server-owned fields (``status``, ``version``, timestamps) cannot be set by a
client just because they exist on the entity.

Requests use ``extra="forbid"``: a client that sends ``nmae`` gets told, rather
than having the typo silently ignored. That is the opposite of the tolerant
readers in the message contract, and deliberately so -- an interactive caller
benefits from strictness, a message consumer that must keep running across
deploys benefits from leniency.
"""

from __future__ import annotations

from typing import Annotated, Any, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from contracts import TaskStatus, TaskType, TenantStatus, iso_ms
from controlplane.domain.models import Task, slug_error
from controlplane.repo.tenants import TenantView

# ---------------------------------------------------------------------------
# Requests
# ---------------------------------------------------------------------------


class _Request(BaseModel):
    model_config = ConfigDict(extra="forbid")


class CreateTenantRequest(_Request):
    """``POST /v1/tenants``"""

    slug: Annotated[str, Field(description="Immutable, k8s-namespace-compatible identifier.")]
    name: Annotated[str, Field(max_length=200, description="Human-readable display name.")]

    @field_validator("slug")
    @classmethod
    def _validate_slug(cls, value: str) -> str:
        # Delegates to the domain rule rather than restating the pattern as a
        # Field constraint, so there is exactly one definition of a valid slug.
        if (reason := slug_error(value)) is not None:
            raise ValueError(reason)
        return value

    @field_validator("name")
    @classmethod
    def _validate_name(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("name must not be empty")
        return value


class UpdateTenantRequest(_Request):
    """``PATCH /v1/tenants/{id}``

    ``version`` is required: this is the optimistic-locking token and omitting it
    would make a lost update possible, so there is no "just overwrite" mode.
    """

    version: Annotated[int, Field(ge=1, description="The version the client last read.")]
    name: Annotated[str | None, Field(default=None, max_length=200)] = None

    @field_validator("name")
    @classmethod
    def _validate_name(cls, value: str | None) -> str | None:
        if value is not None and not value.strip():
            raise ValueError("name must not be empty")
        return value

    @model_validator(mode="after")
    def _require_a_change(self) -> Self:
        # `name` is currently the only mutable field, but checking "was any
        # mutable field provided?" rather than "is name set?" means adding a
        # second one later does not need this validator rewritten.
        mutable_fields = self.model_fields_set - {"version"}
        if not mutable_fields:
            raise ValueError("provide at least one field to update (name)")
        return self


# ---------------------------------------------------------------------------
# Responses
# ---------------------------------------------------------------------------


class TenantResponse(BaseModel):
    """A tenant as the API presents it."""

    id: UUID
    slug: str
    name: str
    status: TenantStatus
    version: int
    #: The open task driving this tenant, if any. At most one can exist, which is
    #: why this is a nullable id rather than a list. Poll this while the tenant
    #: is in an in-flight status.
    current_task_id: UUID | None
    created_at: str
    updated_at: str

    @classmethod
    def from_view(cls, view: TenantView) -> TenantResponse:
        tenant = view.tenant
        return cls(
            id=tenant.id,
            slug=tenant.slug,
            name=tenant.name,
            status=tenant.status,
            version=tenant.version,
            current_task_id=view.current_task_id,
            created_at=iso_ms(tenant.created_at),
            updated_at=iso_ms(tenant.updated_at),
        )


class TaskErrorResponse(BaseModel):
    code: str
    message: str


class TaskResponse(BaseModel):
    """A task as the API presents it. Read-only over HTTP."""

    id: UUID
    type: TaskType
    tenant_id: UUID
    status: TaskStatus
    error: TaskErrorResponse | None
    created_at: str
    updated_at: str

    @classmethod
    def from_task(cls, task: Task) -> TaskResponse:
        error = None
        if task.error_code is not None or task.error_message is not None:
            error = TaskErrorResponse(
                code=task.error_code or "unknown",
                message=task.error_message or "",
            )
        return cls(
            id=task.id,
            type=task.type,
            tenant_id=task.tenant_id,
            status=task.status,
            error=error,
            created_at=iso_ms(task.created_at),
            updated_at=iso_ms(task.updated_at),
        )


class TenantListResponse(BaseModel):
    items: list[TenantResponse]
    #: Pass back as ``?cursor=`` to fetch the next page. ``null`` on the last
    #: page, so a client never needs a trailing empty request to find the end.
    next_cursor: str | None


class TaskListResponse(BaseModel):
    items: list[TaskResponse]
    next_cursor: str | None


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------


class ErrorBody(BaseModel):
    #: Stable, machine-readable. This is the part clients branch on.
    code: str
    #: Human-readable. Free to change; never parse it.
    message: str
    #: Structured extras for this specific failure, e.g. ``current_version`` on a
    #: version conflict or ``allowed_from`` on a disallowed transition.
    details: dict[str, Any] = Field(default_factory=dict)
    #: Echoes the request's ``X-Request-Id`` so a report can be correlated to logs.
    request_id: str | None = None


class ErrorResponse(BaseModel):
    """Every non-2xx response from this service has this shape."""

    error: ErrorBody


class HealthResponse(BaseModel):
    status: str


class ReadinessResponse(BaseModel):
    status: str
    database: str
    outbox_backlog: int
