"""The two state machines, as pure functions.

Nothing in this module touches a database, a broker or a clock. Every rule the
requirements state about *when* a transition is legal lives here, which is why
the state-machine tests are plain table-driven unit tests with no fixtures.

There are two drivers:

* **API calls** move a tenant into an in-flight status and create the task that
  will carry out the work -- :func:`plan_mutation`.
* **Worker progress updates** move the task, and a terminal task outcome then
  moves the tenant -- :func:`decide_task_progress` and
  :func:`tenant_status_after_task`.
"""

from __future__ import annotations

import enum
from dataclasses import dataclass

from contracts import TaskStatus, TaskType, TenantStatus
from controlplane.domain.errors import TenantUpdateNotAllowed

# ---------------------------------------------------------------------------
# Tenant transitions driven by the API
# ---------------------------------------------------------------------------


class TenantMutation(enum.StrEnum):
    """A mutating tenant API call."""

    CREATE = "create"
    UPDATE = "update"
    DESTROY = "destroy"


#: Which task each mutation spawns.
MUTATION_TASK_TYPE: dict[TenantMutation, TaskType] = {
    TenantMutation.CREATE: TaskType.DEPLOY,
    TenantMutation.UPDATE: TaskType.UPDATE,
    TenantMutation.DESTROY: TaskType.DESTROY,
}

#: Statuses each mutation is permitted from. ``CREATE`` has no prior status.
#:
#: These guards are also what keeps "at most one open task per tenant" true:
#: a mutation is only permitted from a settled status (``active``/``failed``),
#: and performing it moves the tenant to an in-flight status from which no
#: further mutation is permitted until the open task reaches a terminal state.
#: No separate lock or counter is involved.
MUTATION_ALLOWED_FROM: dict[TenantMutation, frozenset[TenantStatus]] = {
    TenantMutation.CREATE: frozenset(),
    TenantMutation.UPDATE: frozenset({TenantStatus.ACTIVE}),
    TenantMutation.DESTROY: frozenset({TenantStatus.ACTIVE, TenantStatus.FAILED}),
}

#: The in-flight status each mutation moves the tenant into.
MUTATION_TARGET_STATUS: dict[TenantMutation, TenantStatus] = {
    TenantMutation.CREATE: TenantStatus.PROVISIONING,
    TenantMutation.UPDATE: TenantStatus.UPDATING,
    TenantMutation.DESTROY: TenantStatus.DESTROYING,
}


@dataclass(frozen=True, slots=True)
class MutationPlan:
    """What a permitted mutation will do: move the tenant, create this task."""

    tenant_status: TenantStatus
    task_type: TaskType


def plan_mutation(mutation: TenantMutation, current: TenantStatus | None) -> MutationPlan:
    """Validate a mutation against the tenant's current status and plan it.

    Raises :class:`TenantUpdateNotAllowed` if the tenant's status forbids it.
    ``current`` is ``None`` for :data:`TenantMutation.CREATE`, which has no
    prior status.
    """
    if mutation is TenantMutation.CREATE:
        return MutationPlan(
            tenant_status=MUTATION_TARGET_STATUS[mutation],
            task_type=MUTATION_TASK_TYPE[mutation],
        )

    allowed = MUTATION_ALLOWED_FROM[mutation]
    if current not in allowed:
        raise TenantUpdateNotAllowed(
            f"cannot {mutation.value} a tenant whose status is "
            f"{current.value if current else 'unknown'}",
            details={
                "mutation": mutation.value,
                "current_status": current.value if current else None,
                "allowed_from": sorted(status.value for status in allowed),
            },
        )

    return MutationPlan(
        tenant_status=MUTATION_TARGET_STATUS[mutation],
        task_type=MUTATION_TASK_TYPE[mutation],
    )


# ---------------------------------------------------------------------------
# Task transitions driven by worker progress updates
# ---------------------------------------------------------------------------


class ProgressDecision(enum.StrEnum):
    """What to do with an inbound progress update."""

    #: Move the task forward (and possibly the tenant with it).
    APPLY = "apply"
    #: Not a forward move: a duplicate, a reordered delivery, or an update for a
    #: task that has already finished. Acknowledge it and change nothing.
    IGNORE = "ignore"


#: How far through its life each status is.
#:
#: The happy path is accepted -> in_progress -> done|failed, and the worker only
#: ever emits updates in that order. But delivery is at-least-once and
#: unordered, so the consumer cannot assume it. Ranking the statuses and only
#: ever moving *up* makes the decision total: every possible pair of
#: (current, incoming) has an answer, and no answer ever regresses state.
#:
#: ``done`` and ``failed`` share the top rank because they are both terminal and
#: neither may overwrite the other.
_TASK_RANK: dict[TaskStatus, int] = {
    TaskStatus.ACCEPTED: 0,
    TaskStatus.IN_PROGRESS: 1,
    TaskStatus.DONE: 2,
    TaskStatus.FAILED: 2,
}


def decide_task_progress(current: TaskStatus, incoming: TaskStatus) -> ProgressDecision:
    """Decide whether an inbound update moves the task forward.

    Order-tolerance and idempotency both fall out of one rule: apply the update
    only if it is strictly ahead of where the task already is.

    * ``in_progress`` arriving after ``done``   -> IGNORE (would regress)
    * any update for an already-terminal task   -> IGNORE (terminal is final)
    * the same update delivered twice           -> IGNORE the second time
    * ``done`` arriving while still ``accepted`` -> APPLY

    That last case is a deliberate decision. The published machine draws
    ``accepted -> in_progress -> done``, and the worker always publishes in that
    order, but a lost or reordered ``in_progress`` must not strand the tenant in
    ``provisioning`` forever. A forward jump is accepted; only backward and
    sideways moves are dropped.
    """
    if _TASK_RANK[incoming] > _TASK_RANK[current]:
        return ProgressDecision.APPLY
    return ProgressDecision.IGNORE


# ---------------------------------------------------------------------------
# Tenant transitions driven by terminal task outcomes
# ---------------------------------------------------------------------------

#: The tenant status each task type runs *under*. A terminal outcome only moves
#: the tenant if the tenant is still waiting on exactly this task type.
TASK_INFLIGHT_TENANT_STATUS: dict[TaskType, TenantStatus] = {
    TaskType.DEPLOY: TenantStatus.PROVISIONING,
    TaskType.UPDATE: TenantStatus.UPDATING,
    TaskType.DESTROY: TenantStatus.DESTROYING,
}

#: Where a successful task leaves the tenant.
TASK_SUCCESS_TENANT_STATUS: dict[TaskType, TenantStatus] = {
    TaskType.DEPLOY: TenantStatus.ACTIVE,
    TaskType.UPDATE: TenantStatus.ACTIVE,
    TaskType.DESTROY: TenantStatus.DESTROYED,
}


def tenant_status_after_task(
    *,
    task_type: TaskType,
    task_status: TaskStatus,
    tenant_status: TenantStatus,
) -> TenantStatus | None:
    """The tenant's new status after a task outcome, or ``None`` to leave it alone.

    * A non-terminal task outcome never moves the tenant -- ``in_progress`` is
      the task's business, not the tenant's.
    * A terminal outcome moves the tenant only if the tenant is still in the
      in-flight status that this task type owns. If it is not, the outcome has
      already been applied (or the tenant has moved on), so this is a no-op.
    * Any failure lands on ``failed``, which is therefore reachable from
      ``provisioning``, ``updating`` and ``destroying``.
    """
    if task_status not in (TaskStatus.DONE, TaskStatus.FAILED):
        return None

    if tenant_status is not TASK_INFLIGHT_TENANT_STATUS[task_type]:
        return None

    if task_status is TaskStatus.DONE:
        return TASK_SUCCESS_TENANT_STATUS[task_type]
    return TenantStatus.FAILED
