"""Domain errors.

The error *codes* are a published contract, so they live in an enum rather than
as string literals sprinkled through the code, and each exception class carries
both its code and the HTTP status it maps to. The API layer has a single
exception handler that renders any ``DomainError`` -- there is no per-route
error plumbing and no way for a route to invent an off-contract code.
"""

from __future__ import annotations

import enum
from typing import Any, ClassVar


class ErrorCode(enum.StrEnum):
    """Every machine-readable error code this service can return."""

    # --- contract codes ---------------------------------------------------
    TENANT_NOT_FOUND = "tenant_not_found"
    TENANT_ALREADY_EXISTS = "tenant_already_exists"
    TENANT_UPDATE_NOT_ALLOWED = "tenant_update_not_allowed"
    TENANT_VERSION_CONFLICT = "tenant_version_conflict"
    TASK_NOT_FOUND = "task_not_found"

    # --- transport-level codes --------------------------------------------
    #: A route or sub-resource that does not exist. Distinct from
    #: ``tenant_not_found``/``task_not_found``, which mean a *known* kind of
    #: resource was looked up and was not there.
    NOT_FOUND = "not_found"
    METHOD_NOT_ALLOWED = "method_not_allowed"
    VALIDATION_ERROR = "validation_error"
    BAD_REQUEST = "bad_request"
    INTERNAL_ERROR = "internal_error"


class DomainError(Exception):
    """Base class for anything the API should render as a structured error."""

    code: ClassVar[ErrorCode] = ErrorCode.INTERNAL_ERROR
    http_status: ClassVar[int] = 500

    def __init__(self, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.details: dict[str, Any] = details or {}


class TenantNotFound(DomainError):
    """No tenant with that id exists."""

    code = ErrorCode.TENANT_NOT_FOUND
    http_status = 404


class TaskNotFound(DomainError):
    """No task with that id exists."""

    code = ErrorCode.TASK_NOT_FOUND
    http_status = 404


class TenantAlreadyExists(DomainError):
    """The slug is taken.

    409 rather than 422: the request is well-formed, it conflicts with the
    current state of the collection. Slugs stay reserved after a tenant is
    destroyed, so this is also what a caller gets for reusing a dead slug.
    """

    code = ErrorCode.TENANT_ALREADY_EXISTS
    http_status = 409


class TenantUpdateNotAllowed(DomainError):
    """The tenant's current status forbids the mutation that was asked for.

    Covers both PATCH and DELETE: the code names the *class* of failure ("you
    cannot mutate this tenant from where it currently is"), and ``details``
    carries ``current_status`` plus the statuses the mutation is allowed from,
    so a client can tell the caller what to wait for.
    """

    code = ErrorCode.TENANT_UPDATE_NOT_ALLOWED
    http_status = 409


class TenantVersionConflict(DomainError):
    """The ``version`` supplied by the client is not the tenant's current one.

    This is the optimistic-locking failure. ``details.current_version`` is
    included so a client can re-read, rebase and retry without a second GET.
    """

    code = ErrorCode.TENANT_VERSION_CONFLICT
    http_status = 409


class BadRequest(DomainError):
    """The request itself is malformed in a way validation cannot describe well.

    Used for things like an undecodable pagination cursor, where the value is
    structurally wrong rather than semantically out of range.
    """

    code = ErrorCode.BAD_REQUEST
    http_status = 400
