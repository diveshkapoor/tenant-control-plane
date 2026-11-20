"""Domain entities and slug validation.

These are plain frozen dataclasses, not ORM rows and not Pydantic models. The
repository maps database rows onto them and the API layer maps them onto
response schemas; keeping the entity in the middle free of both means the state
machine can be tested without a database or an HTTP client.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from contracts import TaskStatus, TaskType, TenantStatus

SLUG_MIN_LENGTH = 3
SLUG_MAX_LENGTH = 28

# The pattern from the specification, anchored with \Z rather than $.
#
# In Python `$` also matches just before a trailing newline, so "abc\n" would
# pass a `$`-anchored check and then be rejected later by Kubernetes. \Z is a
# true end-of-string anchor.
#
# The pattern itself already implies the 3..28 length bound (1 + 1..26 + 1), but
# the length is checked separately so the caller gets "too short" instead of a
# bare "does not match pattern".
SLUG_PATTERN = re.compile(r"[a-z][-a-z0-9]{1,26}[a-z0-9]\Z")


def slug_error(slug: str) -> str | None:
    """Return a human-readable reason the slug is invalid, or ``None`` if valid."""
    if len(slug) < SLUG_MIN_LENGTH or len(slug) > SLUG_MAX_LENGTH:
        return (
            f"slug must be between {SLUG_MIN_LENGTH} and {SLUG_MAX_LENGTH} "
            f"characters, got {len(slug)}"
        )
    if SLUG_PATTERN.match(slug) is None:
        return (
            "slug must match ^[a-z][-a-z0-9]{1,26}[a-z0-9]$ -- lowercase letters, "
            "digits and dashes, starting with a letter and ending alphanumeric"
        )
    return None


def is_valid_slug(slug: str) -> bool:
    return slug_error(slug) is None


@dataclass(frozen=True, slots=True)
class Tenant:
    """A customer environment, mutated only through tasks."""

    id: UUID
    slug: str
    name: str
    status: TenantStatus
    version: int
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True, slots=True)
class Task:
    """An asynchronous operation on a tenant; the unit that flows over the broker."""

    id: UUID
    type: TaskType
    tenant_id: UUID
    status: TaskStatus
    created_at: datetime
    updated_at: datetime
    # Populated from the last failing progress update, for observability only.
    error_code: str | None = None
    error_message: str | None = None

    @property
    def is_open(self) -> bool:
        """True while the task still owns its tenant's lifecycle."""
        return self.status in OPEN_TASK_STATUSES


OPEN_TASK_STATUSES: frozenset[TaskStatus] = frozenset({TaskStatus.ACCEPTED, TaskStatus.IN_PROGRESS})
TERMINAL_TASK_STATUSES: frozenset[TaskStatus] = frozenset({TaskStatus.DONE, TaskStatus.FAILED})
