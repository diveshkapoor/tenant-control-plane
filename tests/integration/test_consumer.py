"""Inbound progress updates: idempotent, order-tolerant, resilient.

Each of the three properties the requirements name gets its own section. The
consumer is driven directly -- ``consumer.handle(message)`` -- so a duplicate, a
reordering or a malformed body is one call rather than a timing trick, and the
assertions are on the resulting verdict and database state.
"""

from __future__ import annotations

import asyncio
import json
from uuid import UUID, uuid4

import asyncpg
import httpx
import pytest

from broker.memory import InMemoryBroker
from broker.port import IncomingMessage, Verdict
from contracts import SCHEMA_VERSION, TaskProgress, TaskStatus, TenantStatus, progress_update_id
from controlplane.messaging.consumer import TaskUpdateConsumer
from controlplane.repo import idempotency
from controlplane.services.task_updates import ApplyOutcome, TaskUpdateService
from tests.integration.conftest import create_tenant, drive_task_to, report

pytestmark = pytest.mark.integration


def envelope(update: TaskProgress) -> IncomingMessage:
    """Wrap a progress update the way the broker would deliver it."""
    return IncomingMessage(body=update.model_dump_json().encode(), message_id=str(update.update_id))


def progress(*, task_id: str | UUID, tenant_id: str | UUID, status: TaskStatus) -> TaskProgress:
    return TaskProgress.build(
        task_id=UUID(str(task_id)), tenant_id=UUID(str(tenant_id)), status=status
    )


# ---------------------------------------------------------------------------
# The happy path, end to end through the consumer
# ---------------------------------------------------------------------------


async def test_a_task_walks_accepted_to_in_progress_to_done_and_activates_the_tenant(
    client: httpx.AsyncClient, consumer: TaskUpdateConsumer
) -> None:
    tenant = await create_tenant(client, "acme-prod")
    task_id = tenant["current_task_id"]

    assert (
        await consumer.handle(
            envelope(
                progress(task_id=task_id, tenant_id=tenant["id"], status=TaskStatus.IN_PROGRESS)
            )
        )
        is Verdict.ACK
    )
    mid = (await client.get(f"/v1/tasks/{task_id}")).json()
    assert mid["status"] == TaskStatus.IN_PROGRESS
    # in_progress is the task's business: the tenant has not moved.
    assert (await client.get(f"/v1/tenants/{tenant['id']}")).json()["status"] == (
        TenantStatus.PROVISIONING
    )

    assert (
        await consumer.handle(
            envelope(progress(task_id=task_id, tenant_id=tenant["id"], status=TaskStatus.DONE))
        )
        is Verdict.ACK
    )

    assert (await client.get(f"/v1/tasks/{task_id}")).json()["status"] == TaskStatus.DONE
    final = (await client.get(f"/v1/tenants/{tenant['id']}")).json()
    assert final["status"] == TenantStatus.ACTIVE
    assert final["version"] == 2  # the worker-applied change counts as a mutation
    assert final["current_task_id"] is None


@pytest.mark.parametrize(
    ("terminal", "expected_tenant_status"),
    [
        (TaskStatus.DONE, TenantStatus.ACTIVE),
        (TaskStatus.FAILED, TenantStatus.FAILED),
    ],
)
async def test_a_deploy_outcome_moves_the_tenant_accordingly(
    client: httpx.AsyncClient,
    task_update_service: TaskUpdateService,
    terminal: TaskStatus,
    expected_tenant_status: TenantStatus,
) -> None:
    tenant = await create_tenant(client, "acme-prod")
    await drive_task_to(
        task_update_service,
        task_id=tenant["current_task_id"],
        tenant_id=tenant["id"],
        terminal=terminal,
    )
    assert (await client.get(f"/v1/tenants/{tenant['id']}")).json()["status"] == (
        expected_tenant_status
    )


async def test_a_failed_update_leaves_the_tenant_failed(
    client: httpx.AsyncClient, task_update_service: TaskUpdateService, active_tenant: dict
) -> None:
    updating = (
        await client.patch(
            f"/v1/tenants/{active_tenant['id']}",
            json={"version": active_tenant["version"], "name": "Renamed"},
        )
    ).json()

    await drive_task_to(
        task_update_service,
        task_id=updating["current_task_id"],
        tenant_id=updating["id"],
        terminal=TaskStatus.FAILED,
    )

    assert (await client.get(f"/v1/tenants/{updating['id']}")).json()["status"] == (
        TenantStatus.FAILED
    )


async def test_a_failed_destroy_leaves_the_tenant_failed_and_still_destroyable(
    client: httpx.AsyncClient, task_update_service: TaskUpdateService, active_tenant: dict
) -> None:
    """failed -> destroying is the retry path for a destroy that went wrong."""
    destroying = (await client.delete(f"/v1/tenants/{active_tenant['id']}")).json()
    await drive_task_to(
        task_update_service,
        task_id=destroying["current_task_id"],
        tenant_id=destroying["id"],
        terminal=TaskStatus.FAILED,
    )
    assert (await client.get(f"/v1/tenants/{active_tenant['id']}")).json()["status"] == (
        TenantStatus.FAILED
    )

    retried = await client.delete(f"/v1/tenants/{active_tenant['id']}")
    assert retried.status_code == 202
    assert retried.json()["status"] == TenantStatus.DESTROYING


async def test_the_failure_reason_is_recorded_on_the_task(
    client: httpx.AsyncClient, consumer: TaskUpdateConsumer
) -> None:
    from contracts import TaskFailure

    tenant = await create_tenant(client, "acme-prod")
    task_id = tenant["current_task_id"]

    await consumer.handle(
        envelope(
            TaskProgress.build(
                task_id=UUID(task_id),
                tenant_id=UUID(tenant["id"]),
                status=TaskStatus.FAILED,
                error=TaskFailure(code="quota_exceeded", message="no capacity in region"),
            )
        )
    )

    task = (await client.get(f"/v1/tasks/{task_id}")).json()
    assert task["status"] == TaskStatus.FAILED
    assert task["error"] == {"code": "quota_exceeded", "message": "no capacity in region"}


# ---------------------------------------------------------------------------
# Idempotency
# ---------------------------------------------------------------------------


async def test_the_same_update_delivered_twice_changes_nothing_the_second_time(
    client: httpx.AsyncClient, consumer: TaskUpdateConsumer, pool: asyncpg.Pool
) -> None:
    """ "Changes nothing and fails nothing" -- so the verdict is ACK, not REJECT."""
    tenant = await create_tenant(client, "acme-prod")
    message = envelope(
        progress(task_id=tenant["current_task_id"], tenant_id=tenant["id"], status=TaskStatus.DONE)
    )

    assert await consumer.handle(message) is Verdict.ACK
    after_first = (await client.get(f"/v1/tenants/{tenant['id']}")).json()

    assert await consumer.handle(message) is Verdict.ACK
    after_second = (await client.get(f"/v1/tenants/{tenant['id']}")).json()

    assert after_first == after_second
    assert after_second["version"] == 2

    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM processed_task_updates") == 1


async def test_a_redelivery_is_recognised_by_its_update_id(
    client: httpx.AsyncClient, task_update_service: TaskUpdateService, pool: asyncpg.Pool
) -> None:
    tenant = await create_tenant(client, "acme-prod")
    task_id = UUID(tenant["current_task_id"])

    first = await report(
        task_update_service, task_id=task_id, tenant_id=tenant["id"], status=TaskStatus.DONE
    )
    second = await report(
        task_update_service, task_id=task_id, tenant_id=tenant["id"], status=TaskStatus.DONE
    )

    assert first.outcome is ApplyOutcome.APPLIED
    assert second.outcome is ApplyOutcome.DUPLICATE

    async with pool.acquire() as conn:
        assert await idempotency.was_processed(conn, progress_update_id(task_id, TaskStatus.DONE))


async def test_ten_redeliveries_apply_once(
    client: httpx.AsyncClient, consumer: TaskUpdateConsumer
) -> None:
    tenant = await create_tenant(client, "acme-prod")
    message = envelope(
        progress(task_id=tenant["current_task_id"], tenant_id=tenant["id"], status=TaskStatus.DONE)
    )

    for _ in range(10):
        assert await consumer.handle(message) is Verdict.ACK

    final = (await client.get(f"/v1/tenants/{tenant['id']}")).json()
    assert final["status"] == TenantStatus.ACTIVE
    assert final["version"] == 2


# ---------------------------------------------------------------------------
# Order tolerance
# ---------------------------------------------------------------------------


async def test_an_in_progress_arriving_after_done_does_not_regress_the_task(
    client: httpx.AsyncClient, consumer: TaskUpdateConsumer
) -> None:
    """The canonical reordering named in the requirements."""
    tenant = await create_tenant(client, "acme-prod")
    task_id = tenant["current_task_id"]

    await consumer.handle(
        envelope(progress(task_id=task_id, tenant_id=tenant["id"], status=TaskStatus.DONE))
    )
    assert (await client.get(f"/v1/tasks/{task_id}")).json()["status"] == TaskStatus.DONE

    # The stale update turns up late. It must be accepted and discarded.
    verdict = await consumer.handle(
        envelope(progress(task_id=task_id, tenant_id=tenant["id"], status=TaskStatus.IN_PROGRESS))
    )

    assert verdict is Verdict.ACK
    assert (await client.get(f"/v1/tasks/{task_id}")).json()["status"] == TaskStatus.DONE
    tenant_after = (await client.get(f"/v1/tenants/{tenant['id']}")).json()
    assert tenant_after["status"] == TenantStatus.ACTIVE
    assert tenant_after["version"] == 2


@pytest.mark.parametrize("late", list(TaskStatus))
async def test_no_update_can_move_a_terminal_task(
    client: httpx.AsyncClient,
    consumer: TaskUpdateConsumer,
    task_update_service: TaskUpdateService,
    late: TaskStatus,
) -> None:
    """ "Any update for a terminal task must not regress state" -- all four of them."""
    tenant = await create_tenant(client, "acme-prod")
    task_id = tenant["current_task_id"]
    await drive_task_to(task_update_service, task_id=task_id, tenant_id=tenant["id"])

    before = (await client.get(f"/v1/tenants/{tenant['id']}")).json()
    assert (
        await consumer.handle(
            envelope(progress(task_id=task_id, tenant_id=tenant["id"], status=late))
        )
        is Verdict.ACK
    )

    assert (await client.get(f"/v1/tasks/{task_id}")).json()["status"] == TaskStatus.DONE
    assert (await client.get(f"/v1/tenants/{tenant['id']}")).json() == before


async def test_a_done_that_overtakes_its_own_in_progress_still_completes_the_tenant(
    client: httpx.AsyncClient, consumer: TaskUpdateConsumer
) -> None:
    """A dropped in_progress must not leave the tenant stuck in provisioning."""
    tenant = await create_tenant(client, "acme-prod")
    task_id = tenant["current_task_id"]

    assert (
        await consumer.handle(
            envelope(progress(task_id=task_id, tenant_id=tenant["id"], status=TaskStatus.DONE))
        )
        is Verdict.ACK
    )

    assert (await client.get(f"/v1/tenants/{tenant['id']}")).json()["status"] == (
        TenantStatus.ACTIVE
    )


async def test_a_reordered_pair_delivered_concurrently_settles_correctly(
    client: httpx.AsyncClient, consumer: TaskUpdateConsumer
) -> None:
    """Both orderings of the same two updates converge on the same final state."""
    tenant = await create_tenant(client, "acme-prod")
    task_id = tenant["current_task_id"]

    await asyncio.gather(
        consumer.handle(
            envelope(progress(task_id=task_id, tenant_id=tenant["id"], status=TaskStatus.DONE))
        ),
        consumer.handle(
            envelope(
                progress(task_id=task_id, tenant_id=tenant["id"], status=TaskStatus.IN_PROGRESS)
            )
        ),
    )

    assert (await client.get(f"/v1/tasks/{task_id}")).json()["status"] == TaskStatus.DONE
    assert (await client.get(f"/v1/tenants/{tenant['id']}")).json()["status"] == (
        TenantStatus.ACTIVE
    )


# ---------------------------------------------------------------------------
# Resilience: poison messages and transient failures
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("body", "why"),
    [
        (b"not json at all", "unparseable"),
        (b"{}", "missing every required field"),
        (b'{"update_id": "not-a-uuid"}', "wrong types"),
        (b"[1, 2, 3]", "right syntax, wrong shape"),
        (b"", "empty body"),
    ],
)
async def test_a_poison_message_is_dead_lettered_and_does_not_kill_the_consumer(
    client: httpx.AsyncClient, consumer: TaskUpdateConsumer, body: bytes, why: str
) -> None:
    verdict = await consumer.handle(IncomingMessage(body=body))
    assert verdict is Verdict.REJECT, why

    # The consumer is still working afterwards.
    tenant = await create_tenant(client, "acme-prod")
    assert (
        await consumer.handle(
            envelope(
                progress(
                    task_id=tenant["current_task_id"],
                    tenant_id=tenant["id"],
                    status=TaskStatus.DONE,
                )
            )
        )
        is Verdict.ACK
    )


async def test_an_unsupported_schema_version_is_refused_not_guessed_at(
    consumer: TaskUpdateConsumer,
) -> None:
    body = json.dumps(
        {
            "schema_version": SCHEMA_VERSION + 1,
            "event_type": "task.progress",
            "update_id": str(uuid4()),
            "task_id": str(uuid4()),
            "tenant_id": str(uuid4()),
            "status": "done",
            "occurred_at": "2026-11-20T07:35:12.000Z",
        }
    ).encode()

    assert await consumer.handle(IncomingMessage(body=body)) is Verdict.REJECT


async def test_an_update_for_an_unknown_task_is_dead_lettered(
    consumer: TaskUpdateConsumer,
) -> None:
    """The task is committed before the event is published, so a worker can only
    ever learn of a task that exists. An unknown id is a hand-crafted or
    corrupted message, and retrying it forever would never help."""
    verdict = await consumer.handle(
        envelope(progress(task_id=uuid4(), tenant_id=uuid4(), status=TaskStatus.DONE))
    )
    assert verdict is Verdict.REJECT


async def test_a_rejected_message_lands_on_the_dead_letter_queue(
    memory_broker: InMemoryBroker, consumer: TaskUpdateConsumer
) -> None:
    from contracts import PROGRESS_QUEUE

    await memory_broker.deliver(PROGRESS_QUEUE, IncomingMessage(body=b"garbage"), consumer.handle)
    assert len(memory_broker.dead_lettered[PROGRESS_QUEUE]) == 1


async def test_a_transient_failure_is_retried_with_backoff_and_then_succeeds(
    client: httpx.AsyncClient,
    consumer: TaskUpdateConsumer,
    task_update_service: TaskUpdateService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A database blip must not dead-letter a perfectly good update."""
    tenant = await create_tenant(client, "acme-prod")
    original = task_update_service.apply
    attempts = 0

    async def flaky(update: TaskProgress) -> object:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise asyncpg.PostgresConnectionError("connection reset by peer")
        return await original(update)

    monkeypatch.setattr(task_update_service, "apply", flaky)

    verdict = await consumer.handle(
        envelope(
            progress(
                task_id=tenant["current_task_id"],
                tenant_id=tenant["id"],
                status=TaskStatus.DONE,
            )
        )
    )

    assert verdict is Verdict.ACK
    assert attempts == 3
    assert (await client.get(f"/v1/tenants/{tenant['id']}")).json()["status"] == (
        TenantStatus.ACTIVE
    )


async def test_a_transient_failure_that_never_clears_is_dead_lettered(
    client: httpx.AsyncClient,
    consumer: TaskUpdateConsumer,
    task_update_service: TaskUpdateService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The retry budget is finite, so a permanently broken dependency parks the
    message instead of spinning on it forever."""
    tenant = await create_tenant(client, "acme-prod")
    attempts = 0

    async def always_failing(update: TaskProgress) -> object:
        nonlocal attempts
        attempts += 1
        raise asyncpg.PostgresConnectionError("database is gone")

    monkeypatch.setattr(task_update_service, "apply", always_failing)

    verdict = await consumer.handle(
        envelope(
            progress(
                task_id=tenant["current_task_id"],
                tenant_id=tenant["id"],
                status=TaskStatus.DONE,
            )
        )
    )

    assert verdict is Verdict.REJECT
    assert attempts == 3  # consumer_max_attempts in the test settings


async def test_a_non_transient_failure_is_not_retried(
    client: httpx.AsyncClient,
    consumer: TaskUpdateConsumer,
    task_update_service: TaskUpdateService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Retrying a bug wastes time and delays the diagnosis."""
    tenant = await create_tenant(client, "acme-prod")
    attempts = 0

    async def buggy(update: TaskProgress) -> object:
        nonlocal attempts
        attempts += 1
        raise TypeError("a programming error, not a blip")

    monkeypatch.setattr(task_update_service, "apply", buggy)

    verdict = await consumer.handle(
        envelope(
            progress(
                task_id=tenant["current_task_id"],
                tenant_id=tenant["id"],
                status=TaskStatus.DONE,
            )
        )
    )

    assert verdict is Verdict.REJECT
    assert attempts == 1
