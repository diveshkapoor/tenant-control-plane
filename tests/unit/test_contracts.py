"""The wire contract: timestamp shape, idempotency keys, reader tolerance."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta, timezone
from uuid import uuid4

import pytest

from contracts import (
    SCHEMA_VERSION,
    TaskDispatched,
    TaskProgress,
    TaskSnapshot,
    TaskStatus,
    TaskType,
    TenantSnapshot,
    TenantStatus,
    iso_ms,
    progress_update_id,
)

pytestmark = pytest.mark.unit


# ---------------------------------------------------------------------------
# Timestamps: ISO 8601, milliseconds, Z
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (datetime(2026, 11, 20, 7, 35, 12, 123456, tzinfo=UTC), "2026-11-20T07:35:12.123Z"),
        # Microseconds truncate, they do not round: .123999 is still .123.
        (datetime(2026, 11, 20, 7, 35, 12, 123999, tzinfo=UTC), "2026-11-20T07:35:12.123Z"),
        # A zero fraction must still print three digits. isoformat() omits it.
        (datetime(2026, 11, 20, 7, 35, 12, 0, tzinfo=UTC), "2026-11-20T07:35:12.000Z"),
        (datetime(2026, 1, 1, 0, 0, 0, 1000, tzinfo=UTC), "2026-01-01T00:00:00.001Z"),
    ],
)
def test_timestamps_always_have_exactly_milliseconds_and_a_z(
    value: datetime, expected: str
) -> None:
    assert iso_ms(value) == expected


def test_non_utc_timestamps_are_converted_not_relabelled() -> None:
    kolkata = timezone(timedelta(hours=5, minutes=30))
    assert iso_ms(datetime(2026, 11, 20, 13, 5, 12, 0, tzinfo=kolkata)) == (
        "2026-11-20T07:35:12.000Z"
    )


def test_a_naive_datetime_is_refused() -> None:
    """Better to fail here than to publish a timestamp of unknown timezone."""
    with pytest.raises(ValueError, match="naive datetime"):
        iso_ms(datetime(2026, 11, 20, 7, 35, 12))  # noqa: DTZ001 - that is the point


# ---------------------------------------------------------------------------
# Idempotency keys
# ---------------------------------------------------------------------------


def test_the_update_id_is_derived_not_random() -> None:
    """The whole at-least-once story depends on this being a pure function.

    A worker that publishes 'done', crashes before acking, and republishes after
    redelivery must produce the identical id -- otherwise the control plane sees
    two different updates and the ledger cannot deduplicate them.
    """
    task_id = uuid4()
    assert progress_update_id(task_id, TaskStatus.DONE) == progress_update_id(
        task_id, TaskStatus.DONE
    )


def test_different_statuses_of_one_task_get_different_keys() -> None:
    task_id = uuid4()
    keys = {progress_update_id(task_id, status) for status in TaskStatus}
    assert len(keys) == len(TaskStatus)


def test_different_tasks_get_different_keys() -> None:
    assert progress_update_id(uuid4(), TaskStatus.DONE) != progress_update_id(
        uuid4(), TaskStatus.DONE
    )


def test_build_stamps_the_derived_key_onto_the_message() -> None:
    task_id = uuid4()
    update = TaskProgress.build(task_id=task_id, tenant_id=uuid4(), status=TaskStatus.IN_PROGRESS)
    assert update.update_id == progress_update_id(task_id, TaskStatus.IN_PROGRESS)


# ---------------------------------------------------------------------------
# Reader tolerance and versioning
# ---------------------------------------------------------------------------


def test_unknown_fields_are_ignored_rather_than_rejected() -> None:
    """A newer publisher must not turn every message into a poison message.

    Requests are strict (``extra="forbid"``) because an interactive caller
    benefits from being told about a typo. Messages are tolerant because a
    consumer has to keep running across a deploy that adds a field.
    """
    body = (
        '{"schema_version":1,"event_type":"task.progress",'
        f'"update_id":"{uuid4()}","task_id":"{uuid4()}","tenant_id":"{uuid4()}",'
        '"status":"done","occurred_at":"2026-11-20T07:35:12.000Z",'
        '"some_future_field":{"nested":true}}'
    )
    update = TaskProgress.model_validate_json(body)
    assert update.status is TaskStatus.DONE


def test_a_missing_required_field_is_still_a_parse_failure() -> None:
    body = json.dumps(
        {
            "update_id": str(uuid4()),
            "tenant_id": str(uuid4()),
            "status": "done",
            "occurred_at": "2026-11-20T07:35:12.000Z",
        }
    )
    with pytest.raises(ValueError, match="task_id"):
        TaskProgress.model_validate_json(body)


def test_an_unknown_status_is_a_parse_failure() -> None:
    """Statuses are a closed set; guessing at an unknown one is how data rots."""
    body = json.dumps(
        {
            "update_id": str(uuid4()),
            "task_id": str(uuid4()),
            "tenant_id": str(uuid4()),
            "status": "exploded",
            "occurred_at": "2026-11-20T07:35:12.000Z",
        }
    )
    with pytest.raises(ValueError, match="status"):
        TaskProgress.model_validate_json(body)


def test_messages_are_frozen_once_parsed() -> None:
    update = TaskProgress.build(task_id=uuid4(), tenant_id=uuid4(), status=TaskStatus.DONE)
    with pytest.raises(ValueError, match=r"frozen|immutable"):
        update.status = TaskStatus.FAILED  # type: ignore[misc]


def test_a_dispatched_task_carries_everything_a_consumer_needs() -> None:
    """The requirement is that id, type, tenant_id and status are recoverable."""
    task_id, tenant_id = uuid4(), uuid4()
    event = TaskDispatched.build(
        task=TaskSnapshot(
            id=task_id,
            type=TaskType.DEPLOY,
            tenant_id=tenant_id,
            status=TaskStatus.ACCEPTED,
            created_at="2026-11-20T07:35:12.000Z",
            updated_at="2026-11-20T07:35:12.000Z",
        ),
        tenant=TenantSnapshot(
            id=tenant_id,
            slug="acme-prod",
            name="Acme",
            status=TenantStatus.PROVISIONING,
            version=1,
        ),
    )

    round_tripped = TaskDispatched.model_validate_json(event.model_dump_json())
    assert round_tripped.task.id == task_id
    assert round_tripped.task.type is TaskType.DEPLOY
    assert round_tripped.task.tenant_id == tenant_id
    assert round_tripped.task.status is TaskStatus.ACCEPTED
    # The task is the event, so the event id is the task id.
    assert round_tripped.event_id == task_id
    assert round_tripped.schema_version == SCHEMA_VERSION
