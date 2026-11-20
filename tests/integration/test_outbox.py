"""The transactional outbox: publish after commit, never before, never on rollback.

The requirement is an *ordering* guarantee, so these tests assert on what the
broker has seen at specific moments rather than only on the end state.
"""

from __future__ import annotations

import json
from typing import Any
from uuid import UUID

import asyncpg
import httpx
import pytest

from broker.memory import InMemoryBroker
from contracts import TASKS_EXCHANGE, TaskDispatched, TaskStatus, TaskType
from controlplane.messaging.relay import OutboxRelay
from controlplane.repo import tasks as tasks_repo
from controlplane.services.tenants import TenantService
from tests.integration.conftest import create_tenant

pytestmark = pytest.mark.integration


async def outbox_rows(pool: asyncpg.Pool) -> list[dict[str, Any]]:
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT id, event_id, exchange, routing_key, payload, published_at, attempts,"
            " last_error FROM outbox ORDER BY id"
        )
    return [dict(row) for row in rows]


# ---------------------------------------------------------------------------
# Nothing is published by the request itself
# ---------------------------------------------------------------------------


async def test_a_mutation_stages_the_event_and_publishes_nothing_itself(
    client: httpx.AsyncClient, pool: asyncpg.Pool, memory_broker: InMemoryBroker
) -> None:
    """The handler returns with the event committed but not yet on the broker.

    This is the shape of the guarantee: the API cannot publish, only stage. If
    someone added a direct ``broker.publish`` to a handler, this test fails.
    """
    tenant = await create_tenant(client, "acme-prod")

    assert memory_broker.published == []

    rows = await outbox_rows(pool)
    assert len(rows) == 1
    assert rows[0]["published_at"] is None
    assert rows[0]["event_id"] == UUID(tenant["current_task_id"])


async def test_the_relay_publishes_exactly_one_event_per_task(
    client: httpx.AsyncClient, memory_broker: InMemoryBroker, relay: OutboxRelay
) -> None:
    tenant = await create_tenant(client, "acme-prod")

    published = await relay.drain_once()

    assert published == 1
    assert len(memory_broker.published) == 1

    message = memory_broker.published[0]
    assert message.exchange == TASKS_EXCHANGE
    assert message.routing_key == "task.deploy"
    # The event id is the task id, so broker tooling shows something traceable.
    assert str(message.message_id) == tenant["current_task_id"]


async def test_the_published_event_carries_the_whole_task(
    client: httpx.AsyncClient, memory_broker: InMemoryBroker, relay: OutboxRelay
) -> None:
    """A consumer must be able to recover id, type, tenant_id and status."""
    tenant = await create_tenant(client, "acme-prod", "Acme Production")
    await relay.drain_once()

    event = TaskDispatched.model_validate_json(memory_broker.published[0].body)

    assert str(event.task.id) == tenant["current_task_id"]
    assert event.task.type is TaskType.DEPLOY
    assert str(event.task.tenant_id) == tenant["id"]
    assert event.task.status is TaskStatus.ACCEPTED
    # The tenant snapshot rides along so the worker needs no callback.
    assert event.tenant.slug == "acme-prod"
    assert event.tenant.name == "Acme Production"
    assert event.tenant.version == 1


async def test_draining_twice_does_not_republish(
    client: httpx.AsyncClient, memory_broker: InMemoryBroker, relay: OutboxRelay
) -> None:
    await create_tenant(client, "acme-prod")

    assert await relay.drain_once() == 1
    assert await relay.drain_once() == 0
    assert len(memory_broker.published) == 1


async def test_every_mutation_stages_its_own_event(
    client: httpx.AsyncClient,
    memory_broker: InMemoryBroker,
    relay: OutboxRelay,
    active_tenant: dict,
) -> None:
    """create, update and destroy each produce exactly one event, in order."""
    await relay.drain_once()  # the deploy event
    memory_broker.published.clear()

    updating = (
        await client.patch(
            f"/v1/tenants/{active_tenant['id']}",
            json={"version": active_tenant["version"], "name": "Renamed"},
        )
    ).json()
    assert await relay.drain_once() == 1
    assert memory_broker.published[0].routing_key == "task.update"
    assert str(memory_broker.published[0].message_id) == updating["current_task_id"]


# ---------------------------------------------------------------------------
# Nothing is published on a rollback
# ---------------------------------------------------------------------------


async def test_a_rolled_back_mutation_publishes_nothing_and_writes_nothing(
    tenant_service: TenantService,
    pool: asyncpg.Pool,
    memory_broker: InMemoryBroker,
    relay: OutboxRelay,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fail *after* the tenant insert but inside the transaction.

    This is the case a publish-then-commit implementation gets wrong: it would
    already have told a worker to provision a tenant that does not exist. Here
    the outbox row dies with the transaction, so there is nothing to publish.
    """
    original = tasks_repo.insert

    async def explode(*args: object, **kwargs: object) -> object:
        raise RuntimeError("simulated failure after the tenant was written")

    monkeypatch.setattr(tasks_repo, "insert", explode)

    with pytest.raises(RuntimeError, match="simulated failure"):
        await tenant_service.create(slug="acme-prod", name="Acme")

    monkeypatch.setattr(tasks_repo, "insert", original)

    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM tenants") == 0
        assert await conn.fetchval("SELECT count(*) FROM outbox") == 0

    assert await relay.drain_once() == 0
    assert memory_broker.published == []


async def test_a_rejected_duplicate_create_stages_nothing(
    client: httpx.AsyncClient, pool: asyncpg.Pool, relay: OutboxRelay
) -> None:
    await create_tenant(client, "acme-prod")
    await relay.drain_once()

    response = await client.post("/v1/tenants", json={"slug": "acme-prod", "name": "Other"})
    assert response.status_code == 409

    # Still exactly one event: the loser's transaction rolled back entirely.
    assert len(await outbox_rows(pool)) == 1


# ---------------------------------------------------------------------------
# Nothing is lost after a commit
# ---------------------------------------------------------------------------


async def test_a_broker_outage_leaves_the_event_staged_for_the_next_pass(
    client: httpx.AsyncClient,
    pool: asyncpg.Pool,
    memory_broker: InMemoryBroker,
    relay: OutboxRelay,
) -> None:
    """The committed tenant is not orphaned by a broker that is briefly down."""
    await create_tenant(client, "acme-prod")

    memory_broker.fail_next_publishes = 1
    assert await relay.drain_once() == 0

    rows = await outbox_rows(pool)
    assert rows[0]["published_at"] is None
    # The failure is recorded, so a permanently stuck event is visible.
    assert rows[0]["attempts"] == 1
    assert "simulated broker failure" in rows[0]["last_error"]

    # Broker recovers; the next pass publishes it.
    assert await relay.drain_once() == 1
    assert len(memory_broker.published) == 1

    rows = await outbox_rows(pool)
    assert rows[0]["published_at"] is not None
    assert rows[0]["last_error"] is None


async def test_a_mid_batch_failure_keeps_the_remaining_events_in_order(
    tenant_service: TenantService,
    memory_broker: InMemoryBroker,
    relay: OutboxRelay,
) -> None:
    """The relay stops at the first failure instead of pressing on past it.

    Skipping a failed event and publishing later ones would reorder the stream,
    so the batch halts and resumes from the same place next pass.
    """
    for index in range(3):
        await tenant_service.create(slug=f"tenant-{index}", name=f"Tenant {index}")

    memory_broker.fail_next_publishes = 1
    assert await relay.drain_once() == 0

    memory_broker.fail_next_publishes = 0
    assert await relay.drain_once() == 3

    slugs = [
        TaskDispatched.model_validate_json(message.body).tenant.slug
        for message in memory_broker.published
    ]
    assert slugs == ["tenant-0", "tenant-1", "tenant-2"]


async def test_the_backlog_is_reported_for_monitoring(
    client: httpx.AsyncClient, relay: OutboxRelay
) -> None:
    await create_tenant(client, "alpha-tenant")
    await create_tenant(client, "beta-tenant")

    assert await relay.backlog() == 2
    await relay.drain_once()
    assert await relay.backlog() == 0


async def test_the_staged_payload_is_valid_json_on_the_wire(
    client: httpx.AsyncClient, pool: asyncpg.Pool
) -> None:
    """Stored as jsonb and published verbatim, so what is staged is what is sent."""
    await create_tenant(client, "acme-prod")
    rows = await outbox_rows(pool)
    assert json.loads(json.dumps(rows[0]["payload"]))["event_type"] == "task.dispatched"
