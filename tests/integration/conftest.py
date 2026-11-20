"""Helpers for the integration tests.

The background consumer is switched off in these tests, so progress updates are
applied by calling the service directly. That is deliberate: it keeps the tests
free of sleeps and makes "deliver this update twice, backwards" a function call
rather than a timing exercise.
"""

from __future__ import annotations

from uuid import UUID

import httpx
import pytest

from contracts import TaskProgress, TaskStatus
from controlplane.services.task_updates import ApplyResult, TaskUpdateService


async def create_tenant(client: httpx.AsyncClient, slug: str, name: str = "Test Tenant") -> dict:
    response = await client.post("/v1/tenants", json={"slug": slug, "name": name})
    assert response.status_code == 201, response.text
    return response.json()


async def report(
    service: TaskUpdateService,
    *,
    task_id: str | UUID,
    tenant_id: str | UUID,
    status: TaskStatus,
) -> ApplyResult:
    """Deliver one progress update, exactly as the worker would have built it."""
    return await service.apply(
        TaskProgress.build(
            task_id=UUID(str(task_id)),
            tenant_id=UUID(str(tenant_id)),
            status=status,
        )
    )


async def drive_task_to(
    service: TaskUpdateService,
    *,
    task_id: str | UUID,
    tenant_id: str | UUID,
    terminal: TaskStatus = TaskStatus.DONE,
) -> None:
    """Walk a task through the happy path: in_progress, then a terminal status."""
    await report(service, task_id=task_id, tenant_id=tenant_id, status=TaskStatus.IN_PROGRESS)
    await report(service, task_id=task_id, tenant_id=tenant_id, status=terminal)


@pytest.fixture
async def active_tenant(client: httpx.AsyncClient, task_update_service: TaskUpdateService) -> dict:
    """A tenant that has finished provisioning, ready to be updated or destroyed."""
    tenant = await create_tenant(client, "acme-prod", "Acme Production")
    await drive_task_to(
        task_update_service,
        task_id=tenant["current_task_id"],
        tenant_id=tenant["id"],
    )
    refreshed = (await client.get(f"/v1/tenants/{tenant['id']}")).json()
    assert refreshed["status"] == "active", refreshed
    return refreshed
