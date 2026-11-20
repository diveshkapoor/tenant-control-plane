"""The concurrency rules, raced for real.

These are the tests that would catch a check-then-write refactor. Every one of
them issues genuinely simultaneous requests and asserts on the *distribution* of
outcomes -- exactly one winner -- rather than on a single happy path.

The races are real: each request takes its own pooled connection, so the
contention is resolved by Postgres (a unique index, a conditional UPDATE, a row
lock), not by anything in Python.
"""

from __future__ import annotations

import asyncio
from collections import Counter

import asyncpg
import httpx
import pytest

from contracts import TaskStatus, TenantStatus
from controlplane.domain.errors import TenantAlreadyExists
from controlplane.services.task_updates import ApplyOutcome, TaskUpdateService
from controlplane.services.tenants import TenantService
from tests.integration.conftest import create_tenant, drive_task_to, report

pytestmark = pytest.mark.integration

#: Enough contenders that an accidental serialisation would be obvious, small
#: enough to stay fast.
RACERS = 20


# ---------------------------------------------------------------------------
# Racing creates on the same slug
# ---------------------------------------------------------------------------


async def test_concurrent_creates_of_one_slug_produce_exactly_one_tenant(
    client: httpx.AsyncClient, pool: asyncpg.Pool
) -> None:
    responses = await asyncio.gather(
        *(
            client.post("/v1/tenants", json={"slug": "acme-prod", "name": f"Attempt {index}"})
            for index in range(RACERS)
        )
    )

    codes = Counter(response.status_code for response in responses)
    assert codes[201] == 1, f"expected exactly one winner, got {codes}"
    assert codes[409] == RACERS - 1

    for response in responses:
        if response.status_code == 409:
            assert response.json()["error"]["code"] == "tenant_already_exists"

    # And the database agrees: one row, one task, one event staged.
    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM tenants") == 1
        assert await conn.fetchval("SELECT count(*) FROM tasks") == 1
        assert await conn.fetchval("SELECT count(*) FROM outbox") == 1


async def test_racing_creates_at_the_service_layer_also_yield_one_winner(
    tenant_service: TenantService,
) -> None:
    """Same race without HTTP in the way, so the guarantee is clearly the database's."""
    results = await asyncio.gather(
        *(tenant_service.create(slug="acme-prod", name=f"Attempt {i}") for i in range(RACERS)),
        return_exceptions=True,
    )

    winners = [result for result in results if not isinstance(result, BaseException)]
    losers = [result for result in results if isinstance(result, BaseException)]

    assert len(winners) == 1
    assert len(losers) == RACERS - 1
    assert all(isinstance(error, TenantAlreadyExists) for error in losers)


async def test_a_destroyed_tenants_slug_stays_reserved(
    client: httpx.AsyncClient, task_update_service: TaskUpdateService, active_tenant: dict
) -> None:
    """Uniqueness holds against destroyed tenants, so the row is never deleted."""
    destroying = (await client.delete(f"/v1/tenants/{active_tenant['id']}")).json()
    await drive_task_to(
        task_update_service,
        task_id=destroying["current_task_id"],
        tenant_id=destroying["id"],
    )

    destroyed = (await client.get(f"/v1/tenants/{active_tenant['id']}")).json()
    assert destroyed["status"] == TenantStatus.DESTROYED

    response = await client.post(
        "/v1/tenants", json={"slug": active_tenant["slug"], "name": "Reuse"}
    )
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "tenant_already_exists"


# ---------------------------------------------------------------------------
# Racing updates with the same version
# ---------------------------------------------------------------------------


async def test_two_simultaneous_patches_with_the_same_version_cannot_both_succeed(
    client: httpx.AsyncClient, active_tenant: dict
) -> None:
    """The headline non-functional requirement."""
    first, second = await asyncio.gather(
        client.patch(
            f"/v1/tenants/{active_tenant['id']}",
            json={"version": active_tenant["version"], "name": "Winner"},
        ),
        client.patch(
            f"/v1/tenants/{active_tenant['id']}",
            json={"version": active_tenant["version"], "name": "Loser"},
        ),
    )

    codes = sorted([first.status_code, second.status_code])
    assert codes == [200, 409], f"both requests returned {codes}"

    loser = first if first.status_code == 409 else second
    error = loser.json()["error"]
    assert error["code"] == "tenant_version_conflict"
    # The error tells the client where the tenant actually is, so it can rebase.
    assert error["details"]["current_version"] == active_tenant["version"] + 1


async def test_many_simultaneous_patches_with_the_same_version_yield_one_winner(
    client: httpx.AsyncClient, active_tenant: dict
) -> None:
    responses = await asyncio.gather(
        *(
            client.patch(
                f"/v1/tenants/{active_tenant['id']}",
                json={"version": active_tenant["version"], "name": f"Attempt {index}"},
            )
            for index in range(RACERS)
        )
    )

    codes = Counter(response.status_code for response in responses)
    assert codes[200] == 1, f"expected exactly one winner, got {codes}"
    assert codes[409] == RACERS - 1

    # Every loser is told why in a machine-readable way, and it is always one of
    # the two conflict codes -- never a 500 and never a silent success.
    loser_codes = {
        response.json()["error"]["code"] for response in responses if response.status_code == 409
    }
    assert loser_codes <= {"tenant_version_conflict", "tenant_update_not_allowed"}


async def test_the_version_increments_exactly_once_per_mutation(
    client: httpx.AsyncClient, active_tenant: dict
) -> None:
    """Twenty racing attempts, one successful mutation, one version bump."""
    await asyncio.gather(
        *(
            client.patch(
                f"/v1/tenants/{active_tenant['id']}",
                json={"version": active_tenant["version"], "name": f"Attempt {index}"},
            )
            for index in range(RACERS)
        )
    )

    final = (await client.get(f"/v1/tenants/{active_tenant['id']}")).json()
    assert final["version"] == active_tenant["version"] + 1
    assert final["status"] == TenantStatus.UPDATING


async def test_only_one_open_task_exists_after_a_storm_of_mutations(
    client: httpx.AsyncClient, pool: asyncpg.Pool, active_tenant: dict
) -> None:
    """The "at most one open task" invariant, under contention.

    It is produced by the status guards, and the partial unique index in the
    schema asserts it. If a racing mutation ever slipped past the guards, the
    second task INSERT would violate that index and this would fail.
    """
    await asyncio.gather(
        *(
            client.patch(
                f"/v1/tenants/{active_tenant['id']}",
                json={"version": active_tenant["version"], "name": f"Attempt {index}"},
            )
            for index in range(RACERS)
        ),
        *(client.delete(f"/v1/tenants/{active_tenant['id']}") for _ in range(RACERS)),
    )

    async with pool.acquire() as conn:
        open_tasks = await conn.fetchval(
            """
            SELECT count(*) FROM tasks
             WHERE tenant_id = $1 AND status IN ('accepted', 'in_progress')
            """,
            active_tenant["id"],
        )
    assert open_tasks == 1


async def test_a_patch_and_a_delete_racing_on_one_tenant_resolve_to_one_mutation(
    client: httpx.AsyncClient, active_tenant: dict
) -> None:
    patch, delete = await asyncio.gather(
        client.patch(
            f"/v1/tenants/{active_tenant['id']}",
            json={"version": active_tenant["version"], "name": "Renamed"},
        ),
        client.delete(f"/v1/tenants/{active_tenant['id']}"),
    )

    codes = sorted([patch.status_code, delete.status_code])
    assert codes in ([200, 409], [202, 409]), codes

    final = (await client.get(f"/v1/tenants/{active_tenant['id']}")).json()
    assert final["status"] in (TenantStatus.UPDATING, TenantStatus.DESTROYING)
    assert final["version"] == active_tenant["version"] + 1


# ---------------------------------------------------------------------------
# Racing progress updates
# ---------------------------------------------------------------------------


async def test_the_same_progress_update_delivered_concurrently_applies_once(
    client: httpx.AsyncClient, task_update_service: TaskUpdateService, pool: asyncpg.Pool
) -> None:
    """At-least-once delivery, worst case: the duplicates arrive together.

    Two consumers both receive the same redelivered 'done'. The task row lock
    serialises them and the idempotency ledger makes the second a no-op.
    """
    tenant = await create_tenant(client, "acme-prod")
    await report(
        task_update_service,
        task_id=tenant["current_task_id"],
        tenant_id=tenant["id"],
        status=TaskStatus.IN_PROGRESS,
    )

    results = await asyncio.gather(
        *(
            report(
                task_update_service,
                task_id=tenant["current_task_id"],
                tenant_id=tenant["id"],
                status=TaskStatus.DONE,
            )
            for _ in range(RACERS)
        )
    )

    outcomes = Counter(result.outcome for result in results)
    assert outcomes[ApplyOutcome.APPLIED] == 1, outcomes
    assert outcomes[ApplyOutcome.DUPLICATE] == RACERS - 1

    final = (await client.get(f"/v1/tenants/{tenant['id']}")).json()
    assert final["status"] == TenantStatus.ACTIVE
    # provisioning(1) -> active(2): one bump for one logical outcome, not twenty.
    assert final["version"] == 2

    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM processed_task_updates") == 2
