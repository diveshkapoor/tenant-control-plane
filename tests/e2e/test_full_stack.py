"""The real thing: real broker, real worker process, nothing stubbed.

What this adds over the integration suite is the wiring the in-memory broker
stands in for -- exchange and queue declaration, topic bindings, publisher
confirms, acknowledgement discipline -- and the fact that the worker is a
separate OS process that shares nothing with the control plane but the broker.
"""

from __future__ import annotations

import json
import subprocess
from typing import Any

import httpx
import pytest

from broker.rabbit import RabbitBroker
from contracts import PROGRESS_DLQ, PROGRESS_EXCHANGE, PROGRESS_ROUTING_KEY, TaskStatus
from tests.e2e.conftest import eventually

pytestmark = [pytest.mark.e2e]


async def tenant_status(client: httpx.AsyncClient, tenant_id: str) -> str:
    response = await client.get(f"/v1/tenants/{tenant_id}")
    response.raise_for_status()
    return str(response.json()["status"])


async def create(client: httpx.AsyncClient, slug: str) -> dict[str, Any]:
    response = await client.post("/v1/tenants", json={"slug": slug, "name": f"Tenant {slug}"})
    assert response.status_code == 201, response.text
    return dict(response.json())


# ---------------------------------------------------------------------------
# The headline requirement: creating a tenant walks the whole lifecycle
# ---------------------------------------------------------------------------


async def test_creating_a_tenant_reaches_active_with_no_manual_steps(
    live_client: httpx.AsyncClient,
    run_worker: Any,
) -> None:
    run_worker("--min-delay-ms=50", "--max-delay-ms=200")

    tenant = await create(live_client, "acme-prod")
    assert tenant["status"] == "provisioning"

    await eventually(lambda: _is(live_client, tenant["id"], "active"))

    tasks = (await live_client.get(f"/v1/tenants/{tenant['id']}/tasks")).json()["items"]
    assert len(tasks) == 1
    assert tasks[0]["type"] == "deploy"
    assert tasks[0]["status"] == TaskStatus.DONE

    final = (await live_client.get(f"/v1/tenants/{tenant['id']}")).json()
    assert final["version"] == 2
    assert final["current_task_id"] is None


async def test_the_full_lifecycle_over_a_real_broker(
    live_client: httpx.AsyncClient, run_worker: Any
) -> None:
    run_worker("--min-delay-ms=20", "--max-delay-ms=80")

    tenant = await create(live_client, "acme-prod")
    await eventually(lambda: _is(live_client, tenant["id"], "active"))

    current = (await live_client.get(f"/v1/tenants/{tenant['id']}")).json()
    patched = await live_client.patch(
        f"/v1/tenants/{tenant['id']}",
        json={"version": current["version"], "name": "Renamed over AMQP"},
    )
    assert patched.status_code == 200
    await eventually(lambda: _is(live_client, tenant["id"], "active"))
    assert (await live_client.get(f"/v1/tenants/{tenant['id']}")).json()["name"] == (
        "Renamed over AMQP"
    )

    assert (await live_client.delete(f"/v1/tenants/{tenant['id']}")).status_code == 202
    await eventually(lambda: _is(live_client, tenant["id"], "destroyed"))

    types = [
        task["type"]
        for task in (await live_client.get(f"/v1/tenants/{tenant['id']}/tasks")).json()["items"]
    ]
    assert types == ["destroy", "update", "deploy"]


async def test_many_tenants_provision_concurrently(
    live_client: httpx.AsyncClient, run_worker: Any
) -> None:
    run_worker("--concurrency=8", "--min-delay-ms=20", "--max-delay-ms=100")

    tenants = [await create(live_client, f"tenant-{index}") for index in range(10)]

    async def all_active() -> bool:
        page = (await live_client.get("/v1/tenants", params={"limit": 50})).json()
        return all(item["status"] == "active" for item in page["items"]) and len(
            page["items"]
        ) == len(tenants)

    await eventually(all_active, timeout_s=40)


# ---------------------------------------------------------------------------
# Negative scenarios, reproduced by restarting the worker with different args
# ---------------------------------------------------------------------------


async def test_a_worker_started_with_fail_rate_one_drives_the_tenant_to_failed(
    live_client: httpx.AsyncClient, run_worker: Any
) -> None:
    run_worker("--fail-rate=1", "--min-delay-ms=10", "--max-delay-ms=50")

    tenant = await create(live_client, "doomed-tenant")
    await eventually(lambda: _is(live_client, tenant["id"], "failed"))

    tasks = (await live_client.get(f"/v1/tenants/{tenant['id']}/tasks")).json()["items"]
    assert tasks[0]["status"] == TaskStatus.FAILED
    assert tasks[0]["error"]["code"] == "provisioning_failed"

    # And a failed tenant can still be destroyed.
    assert (await live_client.delete(f"/v1/tenants/{tenant['id']}")).status_code == 202


async def test_a_worker_that_duplicates_and_reorders_still_converges(
    live_client: httpx.AsyncClient, run_worker: Any
) -> None:
    run_worker(
        "--duplicate-rate=1",
        "--out-of-order-rate=1",
        "--min-delay-ms=10",
        "--max-delay-ms=50",
    )

    tenant = await create(live_client, "chaotic-tenant")
    await eventually(lambda: _is(live_client, tenant["id"], "active"))

    # Exactly one version bump, despite every update being published twice and
    # in the wrong order.
    assert (await live_client.get(f"/v1/tenants/{tenant['id']}")).json()["version"] == 2


# ---------------------------------------------------------------------------
# Messages published straight onto the broker, bypassing the worker
# ---------------------------------------------------------------------------


async def test_a_replayed_update_published_by_hand_is_ignored(
    live_client: httpx.AsyncClient, run_worker: Any, purged_broker: RabbitBroker
) -> None:
    """Exactly what the README's raw-publish script does, as a test."""
    run_worker("--min-delay-ms=10", "--max-delay-ms=50")

    tenant = await create(live_client, "acme-prod")
    await eventually(lambda: _is(live_client, tenant["id"], "active"))

    task_id = (await live_client.get(f"/v1/tenants/{tenant['id']}/tasks")).json()["items"][0]["id"]
    before = (await live_client.get(f"/v1/tenants/{tenant['id']}")).json()

    await _publish_progress(
        purged_broker, task_id=task_id, tenant_id=tenant["id"], status="in_progress"
    )
    await _publish_progress(purged_broker, task_id=task_id, tenant_id=tenant["id"], status="done")

    async def nothing_changed() -> bool:
        return (await live_client.get(f"/v1/tenants/{tenant['id']}")).json() == before

    # Give the consumer time to actually process them, then assert nothing moved.
    await eventually(lambda: _progress_queue_drained(purged_broker))
    assert await nothing_changed()


async def test_an_update_for_an_unknown_task_lands_on_the_dead_letter_queue(
    live_client: httpx.AsyncClient, purged_broker: RabbitBroker
) -> None:
    """A poison message is parked, not requeued, and the consumer keeps running."""
    await _publish_progress(
        purged_broker,
        task_id="00000000-0000-0000-0000-000000000000",
        tenant_id="00000000-0000-0000-0000-000000000000",
        status="done",
    )

    await eventually(lambda: _dlq_has(purged_broker, 1))

    # The control plane is still serving.
    assert (await live_client.get("/healthz")).status_code == 200
    tenant = await create(live_client, "still-working")
    assert tenant["status"] == "provisioning"


async def test_a_malformed_message_does_not_kill_the_consumer(
    live_client: httpx.AsyncClient, purged_broker: RabbitBroker
) -> None:
    from broker.port import OutboundMessage

    await purged_broker.publish(
        OutboundMessage(
            exchange=PROGRESS_EXCHANGE,
            routing_key=PROGRESS_ROUTING_KEY,
            body=b"this is not json",
        )
    )

    await eventually(lambda: _dlq_has(purged_broker, 1))
    assert (await live_client.get("/healthz")).status_code == 200


# ---------------------------------------------------------------------------
# The worker CLI itself
# ---------------------------------------------------------------------------


def test_the_worker_rejects_an_impossible_configuration() -> None:
    """Configuration is validated at startup, not discovered at runtime."""
    import os
    import sys

    from tests.e2e.conftest import REPO_ROOT

    process = subprocess.run(
        [sys.executable, "-m", "worker", "--min-delay-ms=5000", "--max-delay-ms=100"],
        cwd=REPO_ROOT,
        env={**os.environ, "PYTHONPATH": str(REPO_ROOT / "src")},
        capture_output=True,
        timeout=60,
        check=False,
    )
    assert process.returncode != 0
    assert b"min-delay-ms" in process.stdout + process.stderr


def test_the_worker_rejects_a_fail_rate_outside_zero_to_one() -> None:
    import os
    import sys

    from tests.e2e.conftest import REPO_ROOT

    process = subprocess.run(
        [sys.executable, "-m", "worker", "--fail-rate=1.5"],
        cwd=REPO_ROOT,
        env={**os.environ, "PYTHONPATH": str(REPO_ROOT / "src")},
        capture_output=True,
        timeout=60,
        check=False,
    )
    assert process.returncode != 0
    assert b"between 0 and 1" in process.stdout + process.stderr


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


async def _is(client: httpx.AsyncClient, tenant_id: str, expected: str) -> bool:
    return await tenant_status(client, tenant_id) == expected


async def _publish_progress(
    broker: RabbitBroker, *, task_id: str, tenant_id: str, status: str
) -> None:
    """Publish a progress update by hand, with a correctly derived update_id."""
    from uuid import UUID

    from broker.port import OutboundMessage
    from contracts import progress_update_id

    update_id = progress_update_id(UUID(task_id), TaskStatus(status))
    body = json.dumps(
        {
            "schema_version": 1,
            "event_type": "task.progress",
            "update_id": str(update_id),
            "task_id": task_id,
            "tenant_id": tenant_id,
            "status": status,
            "occurred_at": "2026-11-20T00:00:00.000Z",
        }
    ).encode()
    await broker.publish(
        OutboundMessage(
            exchange=PROGRESS_EXCHANGE,
            routing_key=PROGRESS_ROUTING_KEY,
            body=body,
            message_id=update_id,
        )
    )


async def _progress_queue_drained(broker: RabbitBroker) -> bool:
    from contracts import PROGRESS_QUEUE

    return await broker.queue_depth(PROGRESS_QUEUE) == 0


async def _dlq_has(broker: RabbitBroker, count: int) -> bool:
    return await broker.queue_depth(PROGRESS_DLQ) >= count
