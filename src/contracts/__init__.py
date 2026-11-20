"""The wire contract shared by the control plane and the worker.

This is deliberately the lowest layer in the repository and depends on nothing
but Pydantic. Both processes import it; neither imports the other. In a real
deployment this package would be published as a versioned library so the two
services can be released independently -- keeping it dependency-free is what
makes that possible.
"""

from contracts.messages import (
    SCHEMA_VERSION,
    TaskDispatched,
    TaskFailure,
    TaskProgress,
    TaskSnapshot,
    TaskStatus,
    TaskType,
    TenantSnapshot,
    TenantStatus,
    iso_ms,
    now_utc,
    progress_update_id,
)
from contracts.topology import (
    PROGRESS_BINDING_PATTERN,
    PROGRESS_DLQ,
    PROGRESS_EXCHANGE,
    PROGRESS_QUEUE,
    PROGRESS_ROUTING_KEY,
    TASKS_BINDING_PATTERN,
    TASKS_DLQ,
    TASKS_EXCHANGE,
    TASKS_QUEUE,
    task_routing_key,
)

__all__ = [
    "PROGRESS_BINDING_PATTERN",
    "PROGRESS_DLQ",
    "PROGRESS_EXCHANGE",
    "PROGRESS_QUEUE",
    "PROGRESS_ROUTING_KEY",
    "SCHEMA_VERSION",
    "TASKS_BINDING_PATTERN",
    "TASKS_DLQ",
    "TASKS_EXCHANGE",
    "TASKS_QUEUE",
    "TaskDispatched",
    "TaskFailure",
    "TaskProgress",
    "TaskSnapshot",
    "TaskStatus",
    "TaskType",
    "TenantSnapshot",
    "TenantStatus",
    "iso_ms",
    "now_utc",
    "progress_update_id",
    "task_routing_key",
]
