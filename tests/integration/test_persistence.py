"""Tenants survive a restart.

"Restart" is simulated by discarding every in-process component -- pool,
services, broker -- and booting a completely fresh application against the same
database. If anything important were held in memory, the second instance would
not be able to see it.
"""

from __future__ import annotations

import httpx
import pytest
from fastapi import FastAPI

from broker.memory import InMemoryBroker
from contracts import TaskStatus, TenantStatus
from controlplane.config import Settings
from controlplane.main import build_app
from controlplane.messaging.relay import OutboxRelay
from controlplane.services.task_updates import TaskUpdateService
from tests.integration.conftest import create_tenant, drive_task_to

pytestmark = pytest.mark.integration


async def boot_fresh_instance(settings: Settings) -> tuple[FastAPI, httpx.AsyncClient]:
    """A second control plane, sharing nothing with the first but the database."""
    application = build_app(settings, broker=InMemoryBroker())
    return application, httpx.AsyncClient(
        transport=httpx.ASGITransport(app=application), base_url="http://restarted"
    )


async def test_a_tenant_and_its_tasks_are_readable_after_a_restart(
    client: httpx.AsyncClient, task_update_service: TaskUpdateService, settings: Settings
) -> None:
    tenant = await create_tenant(client, "acme-prod", "Acme Production")
    await drive_task_to(
        task_update_service, task_id=tenant["current_task_id"], tenant_id=tenant["id"]
    )

    application, restarted = await boot_fresh_instance(settings)
    async with application.router.lifespan_context(application), restarted:
        after = (await restarted.get(f"/v1/tenants/{tenant['id']}")).json()
        assert after["slug"] == "acme-prod"
        assert after["name"] == "Acme Production"
        assert after["status"] == TenantStatus.ACTIVE
        assert after["version"] == 2
        assert after["created_at"] == tenant["created_at"]

        tasks = (await restarted.get(f"/v1/tenants/{tenant['id']}/tasks")).json()["items"]
        assert [task["status"] for task in tasks] == [TaskStatus.DONE]


async def test_an_unpublished_event_is_still_published_after_a_restart(
    client: httpx.AsyncClient, settings: Settings
) -> None:
    """The outbox is the reason a crash between commit and publish is survivable.

    The first instance commits the tenant and dies before its relay runs. The
    second instance finds the row still unpublished and sends it.
    """
    tenant = await create_tenant(client, "acme-prod")

    application, restarted = await boot_fresh_instance(settings)
    async with application.router.lifespan_context(application), restarted:
        relay = application.state.relay
        assert isinstance(relay, OutboxRelay)
        assert await relay.backlog() == 1

        assert await relay.drain_once() == 1

        broker = application.state.broker
        assert isinstance(broker, InMemoryBroker)
        assert len(broker.published) == 1
        assert str(broker.published[0].message_id) == tenant["current_task_id"]


async def test_a_published_event_is_not_republished_after_a_restart(
    client: httpx.AsyncClient, settings: Settings, app_relay: OutboxRelay
) -> None:
    """published_at is durable, so a restart does not replay the whole outbox."""
    await create_tenant(client, "acme-prod")
    await app_relay.drain_once()

    application, restarted = await boot_fresh_instance(settings)
    async with application.router.lifespan_context(application), restarted:
        relay = application.state.relay
        assert isinstance(relay, OutboxRelay)
        assert await relay.backlog() == 0
        assert await relay.drain_once() == 0


async def test_the_idempotency_ledger_survives_a_restart(
    client: httpx.AsyncClient, task_update_service: TaskUpdateService, settings: Settings
) -> None:
    """Otherwise a redelivery after a restart would be applied a second time."""
    tenant = await create_tenant(client, "acme-prod")
    await drive_task_to(
        task_update_service, task_id=tenant["current_task_id"], tenant_id=tenant["id"]
    )

    application, restarted = await boot_fresh_instance(settings)
    async with application.router.lifespan_context(application), restarted:
        service = application.state.task_update_service
        assert isinstance(service, TaskUpdateService)

        from tests.integration.conftest import report

        result = await report(
            service,
            task_id=tenant["current_task_id"],
            tenant_id=tenant["id"],
            status=TaskStatus.DONE,
        )
        from controlplane.services.task_updates import ApplyOutcome

        assert result.outcome is ApplyOutcome.DUPLICATE

        after = (await restarted.get(f"/v1/tenants/{tenant['id']}")).json()
        assert after["version"] == 2  # not 3
