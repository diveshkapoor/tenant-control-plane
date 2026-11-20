"""The whole loop, in one process, with no sleeps.

This test wires the *real* components together -- the tenant service, the real
outbox relay, the real worker simulator, the real inbound consumer -- over the
in-memory broker, and pumps messages by hand:

    relay drains the outbox  ->  worker handles dispatched tasks
                             ->  consumer handles progress updates
                             ->  repeat until nothing is left in flight

Because the pump is explicit there is nothing to wait for and nothing to flake.
Setting the worker's delays to zero removes the only other source of timing.

It also exercises the worker's fault injection against the control plane's
tolerance: a worker configured to duplicate every update, or to report ``done``
before ``in_progress``, must still leave the tenant in the right state.
"""

from __future__ import annotations

import httpx
import pytest

from broker.memory import InMemoryBroker
from contracts import PROGRESS_QUEUE, TASKS_QUEUE, TaskStatus, TenantStatus
from controlplane.messaging.consumer import TaskUpdateConsumer
from controlplane.messaging.relay import OutboxRelay
from tests.integration.conftest import create_tenant
from worker.config import WorkerConfig
from worker.simulator import WorkerSimulator

pytestmark = pytest.mark.integration

#: Pump iterations before we declare the system stuck. A full lifecycle step
#: needs about three, so this is generous.
MAX_PUMPS = 25


def worker_config(**overrides: object) -> WorkerConfig:
    """A worker with instant, deterministic behaviour unless told otherwise."""
    defaults: dict[str, object] = {
        "broker_url": "memory://",
        "concurrency": 1,
        "fail_rate": 0.0,
        "min_delay_ms": 0,
        "max_delay_ms": 0,
        "duplicate_rate": 0.0,
        "out_of_order_rate": 0.0,
        "drop_in_progress_rate": 0.0,
        "seed": 1234,
        "log_level": "WARNING",
        "log_json": False,
    }
    return WorkerConfig(**{**defaults, **overrides})  # type: ignore[arg-type]


class Harness:
    """Moves messages between the three components, one hop at a time."""

    def __init__(
        self,
        broker: InMemoryBroker,
        relay: OutboxRelay,
        consumer: TaskUpdateConsumer,
        worker: WorkerSimulator,
    ) -> None:
        self.broker = broker
        self.relay = relay
        self.consumer = consumer
        self.worker = worker

    async def pump(self) -> bool:
        """One full hop. Returns True if anything moved."""
        moved = await self.relay.drain_once() > 0

        for message in await self.broker.drain(TASKS_QUEUE):
            await self.broker.deliver(TASKS_QUEUE, message, self.worker.handle)
            moved = True

        for message in await self.broker.drain(PROGRESS_QUEUE):
            await self.broker.deliver(PROGRESS_QUEUE, message, self.consumer.handle)
            moved = True

        return moved

    async def settle(self) -> None:
        """Pump until nothing is in flight."""
        for _ in range(MAX_PUMPS):
            if not await self.pump():
                return
        raise AssertionError("the system never settled; something is looping")


@pytest.fixture
def harness(
    memory_broker: InMemoryBroker,
    relay: OutboxRelay,
    consumer: TaskUpdateConsumer,
) -> Harness:
    return Harness(memory_broker, relay, consumer, WorkerSimulator(memory_broker, worker_config()))


def make_harness(
    memory_broker: InMemoryBroker,
    relay: OutboxRelay,
    consumer: TaskUpdateConsumer,
    **worker_overrides: object,
) -> Harness:
    return Harness(
        memory_broker,
        relay,
        consumer,
        WorkerSimulator(memory_broker, worker_config(**worker_overrides)),
    )


# ---------------------------------------------------------------------------
# The full lifecycle, driven only by the API and the worker
# ---------------------------------------------------------------------------


async def test_a_tenant_walks_its_entire_lifecycle_with_no_manual_steps(
    client: httpx.AsyncClient, harness: Harness
) -> None:
    """create -> active -> updating -> active -> destroying -> destroyed."""
    tenant = await create_tenant(client, "acme-prod", "Acme Production")
    assert tenant["status"] == TenantStatus.PROVISIONING

    await harness.settle()
    tenant = (await client.get(f"/v1/tenants/{tenant['id']}")).json()
    assert tenant["status"] == TenantStatus.ACTIVE
    assert tenant["version"] == 2
    assert tenant["current_task_id"] is None

    # --- update ---
    updating = (
        await client.patch(
            f"/v1/tenants/{tenant['id']}",
            json={"version": tenant["version"], "name": "Acme Renamed"},
        )
    ).json()
    assert updating["status"] == TenantStatus.UPDATING

    await harness.settle()
    tenant = (await client.get(f"/v1/tenants/{tenant['id']}")).json()
    assert tenant["status"] == TenantStatus.ACTIVE
    assert tenant["name"] == "Acme Renamed"
    assert tenant["version"] == 4  # updating(3) then active(4)

    # --- destroy ---
    destroying = (
        await client.delete(f"/v1/tenants/{tenant['id']}", params={"version": tenant["version"]})
    ).json()
    assert destroying["status"] == TenantStatus.DESTROYING

    await harness.settle()
    tenant = (await client.get(f"/v1/tenants/{tenant['id']}")).json()
    assert tenant["status"] == TenantStatus.DESTROYED
    assert tenant["version"] == 6

    # Every task is terminal and the history is complete and in order.
    tasks = (await client.get(f"/v1/tenants/{tenant['id']}/tasks")).json()["items"]
    assert [task["type"] for task in tasks] == ["destroy", "update", "deploy"]
    assert {task["status"] for task in tasks} == {TaskStatus.DONE}


async def test_a_failing_worker_leaves_the_tenant_failed_and_recoverable(
    client: httpx.AsyncClient,
    memory_broker: InMemoryBroker,
    relay: OutboxRelay,
    consumer: TaskUpdateConsumer,
) -> None:
    failing = make_harness(memory_broker, relay, consumer, fail_rate=1.0)

    tenant = await create_tenant(client, "doomed-tenant")
    await failing.settle()

    tenant = (await client.get(f"/v1/tenants/{tenant['id']}")).json()
    assert tenant["status"] == TenantStatus.FAILED

    tasks = (await client.get(f"/v1/tenants/{tenant['id']}/tasks")).json()["items"]
    assert tasks[0]["status"] == TaskStatus.FAILED
    assert tasks[0]["error"]["code"] == "provisioning_failed"

    # A failed tenant can still be destroyed; with a healthy worker it completes.
    healthy = make_harness(memory_broker, relay, consumer)
    assert (await client.delete(f"/v1/tenants/{tenant['id']}")).status_code == 202
    await healthy.settle()

    assert (await client.get(f"/v1/tenants/{tenant['id']}")).json()["status"] == (
        TenantStatus.DESTROYED
    )


# ---------------------------------------------------------------------------
# The worker's fault injection against the control plane's tolerance
# ---------------------------------------------------------------------------


async def test_a_worker_that_duplicates_every_update_changes_nothing(
    client: httpx.AsyncClient,
    memory_broker: InMemoryBroker,
    relay: OutboxRelay,
    consumer: TaskUpdateConsumer,
) -> None:
    duplicating = make_harness(memory_broker, relay, consumer, duplicate_rate=1.0)

    tenant = await create_tenant(client, "acme-prod")
    await duplicating.settle()

    final = (await client.get(f"/v1/tenants/{tenant['id']}")).json()
    assert final["status"] == TenantStatus.ACTIVE
    # Still exactly one version bump, despite every update arriving twice.
    assert final["version"] == 2


async def test_a_worker_that_reports_out_of_order_still_settles_correctly(
    client: httpx.AsyncClient,
    memory_broker: InMemoryBroker,
    relay: OutboxRelay,
    consumer: TaskUpdateConsumer,
) -> None:
    """done is published before in_progress; the late update must be discarded."""
    reordering = make_harness(memory_broker, relay, consumer, out_of_order_rate=1.0)

    tenant = await create_tenant(client, "acme-prod")
    await reordering.settle()

    final = (await client.get(f"/v1/tenants/{tenant['id']}")).json()
    assert final["status"] == TenantStatus.ACTIVE
    assert final["version"] == 2

    task = (await client.get(f"/v1/tenants/{tenant['id']}/tasks")).json()["items"][0]
    assert task["status"] == TaskStatus.DONE


async def test_a_worker_that_never_reports_in_progress_still_completes(
    client: httpx.AsyncClient,
    memory_broker: InMemoryBroker,
    relay: OutboxRelay,
    consumer: TaskUpdateConsumer,
) -> None:
    """A lost in_progress must not strand the tenant in provisioning."""
    lossy = make_harness(memory_broker, relay, consumer, drop_in_progress_rate=1.0)

    tenant = await create_tenant(client, "acme-prod")
    await lossy.settle()

    assert (await client.get(f"/v1/tenants/{tenant['id']}")).json()["status"] == (
        TenantStatus.ACTIVE
    )


async def test_every_fault_at_once_still_converges(
    client: httpx.AsyncClient,
    memory_broker: InMemoryBroker,
    relay: OutboxRelay,
    consumer: TaskUpdateConsumer,
) -> None:
    """Duplicated, reordered deliveries across many tenants, all converging."""
    chaotic = make_harness(
        memory_broker, relay, consumer, duplicate_rate=1.0, out_of_order_rate=1.0
    )

    tenants = [await create_tenant(client, f"tenant-{index}") for index in range(5)]
    await chaotic.settle()

    for tenant in tenants:
        final = (await client.get(f"/v1/tenants/{tenant['id']}")).json()
        assert final["status"] == TenantStatus.ACTIVE, final
        assert final["version"] == 2, final


async def test_the_worker_dead_letters_a_task_event_it_cannot_parse(
    memory_broker: InMemoryBroker, harness: Harness
) -> None:
    """Resilience runs both ways: a corrupt task event must not kill the worker."""
    from broker.port import IncomingMessage, Verdict

    verdict = await memory_broker.deliver(
        TASKS_QUEUE, IncomingMessage(body=b"{not json"), harness.worker.handle
    )
    assert verdict is Verdict.REJECT
    assert len(memory_broker.dead_lettered[TASKS_QUEUE]) == 1
