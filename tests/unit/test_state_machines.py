"""The state machines, exhaustively.

Both machines are small enough to test over their *entire* input space rather
than over a handful of interesting cases, which is the point of keeping them as
pure functions. Every tenant status crossed with every mutation; every pair of
task statuses; every (task type, task outcome, tenant status) triple. A
transition that gets added later without a rule has nowhere to hide.
"""

from __future__ import annotations

import itertools

import pytest

from contracts import TaskStatus, TaskType, TenantStatus
from controlplane.domain.errors import ErrorCode, TenantUpdateNotAllowed
from controlplane.domain.state import (
    MUTATION_ALLOWED_FROM,
    ProgressDecision,
    TenantMutation,
    decide_task_progress,
    plan_mutation,
    tenant_status_after_task,
)

pytestmark = pytest.mark.unit


# ---------------------------------------------------------------------------
# Tenant transitions driven by the API
# ---------------------------------------------------------------------------


def test_create_always_starts_in_provisioning_with_a_deploy_task() -> None:
    plan = plan_mutation(TenantMutation.CREATE, None)
    assert plan.tenant_status is TenantStatus.PROVISIONING
    assert plan.task_type is TaskType.DEPLOY


#: The authoritative table from the requirements:
#:   update  is allowed only from active
#:   destroy is allowed from active and from failed
_EXPECTED_ALLOWED = {
    TenantMutation.UPDATE: {TenantStatus.ACTIVE},
    TenantMutation.DESTROY: {TenantStatus.ACTIVE, TenantStatus.FAILED},
}


@pytest.mark.parametrize(
    ("mutation", "current"),
    list(
        itertools.product(
            [TenantMutation.UPDATE, TenantMutation.DESTROY],
            list(TenantStatus),
        )
    ),
)
def test_mutation_guards_cover_every_tenant_status(
    mutation: TenantMutation, current: TenantStatus
) -> None:
    allowed = current in _EXPECTED_ALLOWED[mutation]

    if not allowed:
        with pytest.raises(TenantUpdateNotAllowed) as caught:
            plan_mutation(mutation, current)
        assert caught.value.code is ErrorCode.TENANT_UPDATE_NOT_ALLOWED
        # The error has to tell a client what to wait for, not just "no".
        assert caught.value.details["current_status"] == current.value
        assert caught.value.details["allowed_from"] == sorted(
            status.value for status in _EXPECTED_ALLOWED[mutation]
        )
        return

    plan = plan_mutation(mutation, current)
    assert plan.tenant_status is (
        TenantStatus.UPDATING if mutation is TenantMutation.UPDATE else TenantStatus.DESTROYING
    )
    assert plan.task_type is (
        TaskType.UPDATE if mutation is TenantMutation.UPDATE else TaskType.DESTROY
    )


def test_destroy_is_reachable_from_failed() -> None:
    """A tenant whose provisioning failed must still be removable."""
    plan = plan_mutation(TenantMutation.DESTROY, TenantStatus.FAILED)
    assert plan.tenant_status is TenantStatus.DESTROYING


def test_a_destroyed_tenant_cannot_be_mutated_again() -> None:
    for mutation in (TenantMutation.UPDATE, TenantMutation.DESTROY):
        with pytest.raises(TenantUpdateNotAllowed):
            plan_mutation(mutation, TenantStatus.DESTROYED)


def test_guard_table_matches_the_specification() -> None:
    """Guards as data, checked against the spec, so a typo in the table fails here."""
    assert MUTATION_ALLOWED_FROM[TenantMutation.UPDATE] == frozenset({TenantStatus.ACTIVE})
    assert MUTATION_ALLOWED_FROM[TenantMutation.DESTROY] == frozenset(
        {TenantStatus.ACTIVE, TenantStatus.FAILED}
    )


def test_at_most_one_open_task_follows_from_the_guards() -> None:
    """The "one open task per tenant" rule is a consequence, not a separate lock.

    A mutation is permitted only from a settled status, and it moves the tenant
    to an in-flight status. So no mutation is permitted while a task is open,
    and no second task can be created.
    """
    settled = {TenantStatus.ACTIVE, TenantStatus.FAILED}
    in_flight = {TenantStatus.PROVISIONING, TenantStatus.UPDATING, TenantStatus.DESTROYING}

    for mutation, allowed in MUTATION_ALLOWED_FROM.items():
        if mutation is TenantMutation.CREATE:
            continue
        # Nothing is permitted from an in-flight status...
        assert not (allowed & in_flight)
        assert allowed <= settled
        # ...and performing it lands the tenant in one.
        assert plan_mutation(mutation, next(iter(allowed))).tenant_status in in_flight


# ---------------------------------------------------------------------------
# Task transitions driven by worker progress updates
# ---------------------------------------------------------------------------

_RANK = {
    TaskStatus.ACCEPTED: 0,
    TaskStatus.IN_PROGRESS: 1,
    TaskStatus.DONE: 2,
    TaskStatus.FAILED: 2,
}


@pytest.mark.parametrize(
    ("current", "incoming"), list(itertools.product(list(TaskStatus), list(TaskStatus)))
)
def test_only_strictly_forward_updates_are_applied(
    current: TaskStatus, incoming: TaskStatus
) -> None:
    """Every one of the sixteen pairs has a defined answer, and none regresses."""
    decision = decide_task_progress(current, incoming)
    expected = (
        ProgressDecision.APPLY if _RANK[incoming] > _RANK[current] else ProgressDecision.IGNORE
    )
    assert decision is expected


def test_a_late_in_progress_does_not_regress_a_finished_task() -> None:
    """The canonical reordering: in_progress arrives after done."""
    assert decide_task_progress(TaskStatus.DONE, TaskStatus.IN_PROGRESS) is ProgressDecision.IGNORE


@pytest.mark.parametrize("terminal", [TaskStatus.DONE, TaskStatus.FAILED])
@pytest.mark.parametrize("incoming", list(TaskStatus))
def test_a_terminal_task_never_moves_again(terminal: TaskStatus, incoming: TaskStatus) -> None:
    """Including done -> failed and failed -> done, which must not overwrite."""
    assert decide_task_progress(terminal, incoming) is ProgressDecision.IGNORE


def test_a_repeated_update_is_ignored_the_second_time() -> None:
    assert decide_task_progress(TaskStatus.ACCEPTED, TaskStatus.IN_PROGRESS) is (
        ProgressDecision.APPLY
    )
    assert decide_task_progress(TaskStatus.IN_PROGRESS, TaskStatus.IN_PROGRESS) is (
        ProgressDecision.IGNORE
    )


def test_done_is_accepted_as_a_forward_jump_from_accepted() -> None:
    """A lost in_progress must not strand the tenant in provisioning forever.

    The documented happy path is accepted -> in_progress -> done, and the worker
    publishes in that order, but delivery is neither ordered nor guaranteed.
    Dropping a 'done' that overtook its own 'in_progress' would leave the tenant
    stuck, so a forward jump is applied.
    """
    assert decide_task_progress(TaskStatus.ACCEPTED, TaskStatus.DONE) is ProgressDecision.APPLY
    assert decide_task_progress(TaskStatus.ACCEPTED, TaskStatus.FAILED) is ProgressDecision.APPLY


# ---------------------------------------------------------------------------
# Tenant transitions driven by terminal task outcomes
# ---------------------------------------------------------------------------

_IN_FLIGHT = {
    TaskType.DEPLOY: TenantStatus.PROVISIONING,
    TaskType.UPDATE: TenantStatus.UPDATING,
    TaskType.DESTROY: TenantStatus.DESTROYING,
}
_ON_SUCCESS = {
    TaskType.DEPLOY: TenantStatus.ACTIVE,
    TaskType.UPDATE: TenantStatus.ACTIVE,
    TaskType.DESTROY: TenantStatus.DESTROYED,
}


@pytest.mark.parametrize(
    ("task_type", "task_status", "tenant_status"),
    list(itertools.product(list(TaskType), list(TaskStatus), list(TenantStatus))),
)
def test_tenant_outcome_table_is_total(
    task_type: TaskType, task_status: TaskStatus, tenant_status: TenantStatus
) -> None:
    result = tenant_status_after_task(
        task_type=task_type, task_status=task_status, tenant_status=tenant_status
    )

    if task_status not in (TaskStatus.DONE, TaskStatus.FAILED):
        # A task going in_progress is the task's business, not the tenant's.
        assert result is None
        return

    if tenant_status is not _IN_FLIGHT[task_type]:
        # The tenant is not waiting on this task type, so the outcome has
        # already been applied or the tenant has moved on.
        assert result is None
        return

    if task_status is TaskStatus.DONE:
        assert result is _ON_SUCCESS[task_type]
    else:
        assert result is TenantStatus.FAILED


@pytest.mark.parametrize(
    ("task_type", "from_status"),
    [
        (TaskType.DEPLOY, TenantStatus.PROVISIONING),
        (TaskType.UPDATE, TenantStatus.UPDATING),
        (TaskType.DESTROY, TenantStatus.DESTROYING),
    ],
)
def test_failed_is_reachable_from_every_in_flight_status(
    task_type: TaskType, from_status: TenantStatus
) -> None:
    """The requirements call this out explicitly, so it gets its own test."""
    assert (
        tenant_status_after_task(
            task_type=task_type, task_status=TaskStatus.FAILED, tenant_status=from_status
        )
        is TenantStatus.FAILED
    )


def test_a_replayed_terminal_outcome_does_not_move_the_tenant_twice() -> None:
    """Once deploy-done has made a tenant active, a second one changes nothing."""
    assert (
        tenant_status_after_task(
            task_type=TaskType.DEPLOY,
            task_status=TaskStatus.DONE,
            tenant_status=TenantStatus.ACTIVE,
        )
        is None
    )
