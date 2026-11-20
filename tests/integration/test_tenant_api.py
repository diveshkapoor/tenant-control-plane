"""The tenant HTTP surface, against a real database.

Covers the shape of the contract: status codes, the error envelope, the state
guards as seen through HTTP, filtering and keyset pagination.
"""

from __future__ import annotations

import httpx
import pytest

from contracts import TaskStatus, TaskType, TenantStatus
from controlplane.messaging.relay import OutboxRelay

pytestmark = pytest.mark.integration


async def create(client: httpx.AsyncClient, slug: str, name: str = "Test Tenant") -> dict:
    response = await client.post("/v1/tenants", json={"slug": slug, "name": name})
    assert response.status_code == 201, response.text
    return response.json()


# ---------------------------------------------------------------------------
# Create
# ---------------------------------------------------------------------------


async def test_creating_a_tenant_starts_provisioning_with_an_open_deploy_task(
    client: httpx.AsyncClient,
) -> None:
    response = await client.post(
        "/v1/tenants", json={"slug": "acme-prod", "name": "Acme Production"}
    )

    assert response.status_code == 201
    body = response.json()
    assert body["slug"] == "acme-prod"
    assert body["status"] == TenantStatus.PROVISIONING
    assert body["version"] == 1
    assert body["current_task_id"] is not None
    # 201 carries a Location pointing at the created resource.
    assert response.headers["location"] == f"/v1/tenants/{body['id']}"
    # Timestamps are ISO 8601 with milliseconds and a Z.
    assert body["created_at"].endswith("Z")
    assert len(body["created_at"]) == len("2026-11-20T07:35:12.123Z")

    task = (await client.get(f"/v1/tasks/{body['current_task_id']}")).json()
    assert task["type"] == TaskType.DEPLOY
    assert task["status"] == TaskStatus.ACCEPTED
    assert task["tenant_id"] == body["id"]


async def test_a_duplicate_slug_is_a_conflict(client: httpx.AsyncClient) -> None:
    await create(client, "acme-prod")
    response = await client.post("/v1/tenants", json={"slug": "acme-prod", "name": "Other"})

    assert response.status_code == 409
    assert response.json()["error"]["code"] == "tenant_already_exists"


@pytest.mark.parametrize(
    "slug", ["ab", "A-bad-slug", "1leading-digit", "trailing-dash-", "has_underscore", ""]
)
async def test_an_invalid_slug_is_rejected_before_it_reaches_the_database(
    client: httpx.AsyncClient, slug: str
) -> None:
    response = await client.post("/v1/tenants", json={"slug": slug, "name": "X"})

    assert response.status_code == 422
    body = response.json()["error"]
    assert body["code"] == "validation_error"
    assert body["details"]["fields"][0]["field"] == "slug"


async def test_an_empty_name_is_rejected(client: httpx.AsyncClient) -> None:
    response = await client.post("/v1/tenants", json={"slug": "acme-prod", "name": "   "})
    assert response.status_code == 422


async def test_an_unknown_field_is_rejected_rather_than_ignored(
    client: httpx.AsyncClient,
) -> None:
    """A typo in a request body should be reported, not silently dropped."""
    response = await client.post(
        "/v1/tenants", json={"slug": "acme-prod", "nmae": "typo", "name": "X"}
    )
    assert response.status_code == 422


# ---------------------------------------------------------------------------
# Read
# ---------------------------------------------------------------------------


async def test_getting_an_unknown_tenant_is_a_structured_404(
    client: httpx.AsyncClient,
) -> None:
    response = await client.get("/v1/tenants/00000000-0000-0000-0000-000000000000")

    assert response.status_code == 404
    body = response.json()["error"]
    assert body["code"] == "tenant_not_found"
    # Structured, machine-readable, and correlatable -- not a bare string.
    assert body["message"]
    assert body["request_id"]


async def test_a_malformed_uuid_is_a_validation_error_not_a_crash(
    client: httpx.AsyncClient,
) -> None:
    response = await client.get("/v1/tenants/not-a-uuid")
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"


async def test_an_unknown_route_uses_the_same_error_envelope(
    client: httpx.AsyncClient,
) -> None:
    response = await client.get("/v1/nonexistent")
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"


async def test_tasks_cannot_be_created_over_http(client: httpx.AsyncClient) -> None:
    """Tasks are read-only: a client must not be able to bypass the state machine."""
    response = await client.post("/v1/tasks", json={})
    assert response.status_code == 405
    assert response.json()["error"]["code"] == "method_not_allowed"


# ---------------------------------------------------------------------------
# List, filter, paginate
# ---------------------------------------------------------------------------


async def test_listing_returns_newest_first(client: httpx.AsyncClient) -> None:
    for index in range(3):
        await create(client, f"tenant-{index}")

    items = (await client.get("/v1/tenants")).json()["items"]
    assert [item["slug"] for item in items] == ["tenant-2", "tenant-1", "tenant-0"]


async def test_filtering_by_slug_and_status(client: httpx.AsyncClient) -> None:
    await create(client, "alpha-tenant")
    await create(client, "beta-tenant")

    by_slug = (await client.get("/v1/tenants", params={"slug": "alpha-tenant"})).json()
    assert [item["slug"] for item in by_slug["items"]] == ["alpha-tenant"]

    provisioning = (await client.get("/v1/tenants", params={"status": "provisioning"})).json()
    assert len(provisioning["items"]) == 2

    active = (await client.get("/v1/tenants", params={"status": "active"})).json()
    assert active["items"] == []


async def test_status_filter_is_repeatable(client: httpx.AsyncClient) -> None:
    await create(client, "alpha-tenant")
    response = await client.get(
        "/v1/tenants", params=[("status", "provisioning"), ("status", "active")]
    )
    assert len(response.json()["items"]) == 1


async def test_pagination_walks_every_record_exactly_once(
    client: httpx.AsyncClient,
) -> None:
    """Keyset pagination: no skipped and no repeated rows across pages."""
    expected = set()
    for index in range(7):
        expected.add((await create(client, f"tenant-{index}"))["id"])

    seen: list[str] = []
    cursor: str | None = None
    for _ in range(10):  # generous bound; the loop should break well before this
        params: dict[str, object] = {"limit": 3}
        if cursor:
            params["cursor"] = cursor
        page = (await client.get("/v1/tenants", params=params)).json()
        seen.extend(item["id"] for item in page["items"])
        cursor = page["next_cursor"]
        if cursor is None:
            break

    assert cursor is None, "pagination did not terminate"
    assert len(seen) == len(set(seen)) == 7
    assert set(seen) == expected


async def test_the_page_size_is_clamped_to_the_configured_maximum(
    client: httpx.AsyncClient,
) -> None:
    await create(client, "alpha-tenant")
    response = await client.get("/v1/tenants", params={"limit": 100_000})
    assert response.status_code == 200


# ---------------------------------------------------------------------------
# Update
# ---------------------------------------------------------------------------


async def test_a_tenant_cannot_be_updated_while_it_is_provisioning(
    client: httpx.AsyncClient,
) -> None:
    tenant = await create(client, "acme-prod")

    response = await client.patch(
        f"/v1/tenants/{tenant['id']}", json={"version": 1, "name": "New Name"}
    )

    assert response.status_code == 409
    body = response.json()["error"]
    assert body["code"] == "tenant_update_not_allowed"
    assert body["details"]["current_status"] == "provisioning"
    assert body["details"]["allowed_from"] == ["active"]


async def test_updating_requires_a_version(client: httpx.AsyncClient) -> None:
    """There is no "just overwrite" mode; omitting the version is a 422."""
    tenant = await create(client, "acme-prod")
    response = await client.patch(f"/v1/tenants/{tenant['id']}", json={"name": "New Name"})
    assert response.status_code == 422


async def test_updating_requires_something_to_change(client: httpx.AsyncClient) -> None:
    tenant = await create(client, "acme-prod")
    response = await client.patch(f"/v1/tenants/{tenant['id']}", json={"version": 1})
    assert response.status_code == 422


async def test_updating_an_unknown_tenant_is_a_404(client: httpx.AsyncClient) -> None:
    response = await client.patch(
        "/v1/tenants/00000000-0000-0000-0000-000000000000",
        json={"version": 1, "name": "X"},
    )
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "tenant_not_found"


# ---------------------------------------------------------------------------
# Delete
# ---------------------------------------------------------------------------


async def test_deleting_a_provisioning_tenant_is_not_allowed(
    client: httpx.AsyncClient,
) -> None:
    tenant = await create(client, "acme-prod")
    response = await client.delete(f"/v1/tenants/{tenant['id']}")

    assert response.status_code == 409
    body = response.json()["error"]
    assert body["code"] == "tenant_update_not_allowed"
    assert body["details"]["allowed_from"] == ["active", "failed"]


async def test_deleting_an_unknown_tenant_is_a_404(client: httpx.AsyncClient) -> None:
    response = await client.delete("/v1/tenants/00000000-0000-0000-0000-000000000000")
    assert response.status_code == 404


# ---------------------------------------------------------------------------
# Tasks as a sub-resource
# ---------------------------------------------------------------------------


async def test_a_tenants_tasks_are_reachable_as_a_sub_resource(
    client: httpx.AsyncClient,
) -> None:
    tenant = await create(client, "acme-prod")

    response = await client.get(f"/v1/tenants/{tenant['id']}/tasks")

    assert response.status_code == 200
    items = response.json()["items"]
    assert len(items) == 1
    assert items[0]["id"] == tenant["current_task_id"]


async def test_tasks_for_an_unknown_tenant_is_a_404_not_an_empty_list(
    client: httpx.AsyncClient,
) -> None:
    """An empty list would read as "this tenant has no tasks", which is a lie."""
    response = await client.get("/v1/tenants/00000000-0000-0000-0000-000000000000/tasks")
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "tenant_not_found"


async def test_tasks_can_be_filtered_by_tenant_type_and_status(
    client: httpx.AsyncClient,
) -> None:
    first = await create(client, "alpha-tenant")
    await create(client, "beta-tenant")

    mine = (await client.get("/v1/tasks", params={"tenant_id": first["id"]})).json()
    assert [task["tenant_id"] for task in mine["items"]] == [first["id"]]

    deploys = (await client.get("/v1/tasks", params={"type": "deploy"})).json()
    assert len(deploys["items"]) == 2

    updates = (await client.get("/v1/tasks", params={"type": "update"})).json()
    assert updates["items"] == []

    accepted = (await client.get("/v1/tasks", params={"status": "accepted"})).json()
    assert len(accepted["items"]) == 2


async def test_getting_an_unknown_task_is_a_structured_404(
    client: httpx.AsyncClient,
) -> None:
    response = await client.get("/v1/tasks/00000000-0000-0000-0000-000000000000")
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "task_not_found"


# ---------------------------------------------------------------------------
# Health
# ---------------------------------------------------------------------------


async def test_liveness_does_not_depend_on_anything(client: httpx.AsyncClient) -> None:
    assert (await client.get("/healthz")).json() == {"status": "ok"}


async def test_readiness_reports_the_database_and_the_outbox_backlog(
    client: httpx.AsyncClient, app_relay: OutboxRelay
) -> None:
    await create(client, "acme-prod")

    body = (await client.get("/readyz")).json()
    assert body["status"] == "ok"
    assert body["database"] == "up"
    # The relay is not running in tests, so the event is still staged.
    assert body["outbox_backlog"] == 1

    await app_relay.drain_once()
    assert (await client.get("/readyz")).json()["outbox_backlog"] == 0
