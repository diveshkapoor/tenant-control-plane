"""Tenant routes: full CRUD, every mutation guarded by the state machine.

Route design notes:

* ``POST`` returns **201** with a ``Location`` header. The tenant record exists
  the moment the call returns; only its provisioning is asynchronous.
* ``PATCH`` returns **200** with the new representation. It *does* change the
  resource synchronously -- name, status and version all move -- so returning
  the result is accurate.
* ``DELETE`` returns **202** and a body, because nothing has been deleted yet.
  The tenant moves to ``destroying`` and still exists; 204 would be a lie and
  200 would suggest the work is finished.
* Tasks hang off the tenant at ``/v1/tenants/{id}/tasks`` as a sub-resource
  rather than being reachable only through ``/v1/tasks?tenant_id=``.
"""

from __future__ import annotations

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query, Response, status

from contracts import TaskStatus, TaskType, TenantStatus
from controlplane.api.deps import CursorDep, LimitDep, TenantServiceDep
from controlplane.api.schemas import (
    CreateTenantRequest,
    ErrorResponse,
    TaskListResponse,
    TaskResponse,
    TenantListResponse,
    TenantResponse,
    UpdateTenantRequest,
)
from controlplane.api.tasks import TaskServiceDep

router = APIRouter(prefix="/v1/tenants", tags=["tenants"])

_ERRORS: dict[int | str, dict[str, object]] = {
    400: {"model": ErrorResponse, "description": "bad_request"},
    404: {"model": ErrorResponse, "description": "tenant_not_found"},
    409: {
        "model": ErrorResponse,
        "description": "tenant_already_exists | tenant_update_not_allowed | tenant_version_conflict",
    },
    422: {"model": ErrorResponse, "description": "validation_error"},
}


@router.post(
    "",
    status_code=status.HTTP_201_CREATED,
    response_model=TenantResponse,
    responses=_ERRORS,
    summary="Create a tenant and begin provisioning it",
)
async def create_tenant(
    body: CreateTenantRequest,
    response: Response,
    service: TenantServiceDep,
) -> TenantResponse:
    """Create a tenant in ``provisioning`` and publish an ``accepted`` deploy task.

    Two concurrent calls with the same slug resolve to exactly one 201; the other
    gets 409 ``tenant_already_exists``.
    """
    view = await service.create(slug=body.slug, name=body.name)
    response.headers["Location"] = f"/v1/tenants/{view.tenant.id}"
    return TenantResponse.from_view(view)


@router.get(
    "",
    response_model=TenantListResponse,
    responses={400: _ERRORS[400], 422: _ERRORS[422]},
    summary="List tenants, newest first",
)
async def list_tenants(
    service: TenantServiceDep,
    limit: LimitDep,
    cursor: CursorDep,
    tenant_status: Annotated[
        list[TenantStatus] | None,
        Query(alias="status", description="Repeatable. Matches any of the given statuses."),
    ] = None,
    slug: Annotated[str | None, Query(description="Exact-match filter.")] = None,
) -> TenantListResponse:
    page = await service.list(statuses=tenant_status, slug=slug, limit=limit, cursor=cursor)
    return TenantListResponse(
        items=[TenantResponse.from_view(view) for view in page.items],
        next_cursor=page.next_cursor,
    )


@router.get(
    "/{tenant_id}",
    response_model=TenantResponse,
    responses={404: _ERRORS[404]},
    summary="Get one tenant",
)
async def get_tenant(tenant_id: UUID, service: TenantServiceDep) -> TenantResponse:
    return TenantResponse.from_view(await service.get(tenant_id))


@router.patch(
    "/{tenant_id}",
    response_model=TenantResponse,
    responses=_ERRORS,
    summary="Partially update a tenant (requires the current version)",
)
async def update_tenant(
    tenant_id: UUID,
    body: UpdateTenantRequest,
    service: TenantServiceDep,
) -> TenantResponse:
    """Update a tenant, allowed only from ``active``.

    ``version`` must be the version the client last read. Two concurrent PATCHes
    carrying the same version cannot both succeed: one gets 200, the other gets
    409 ``tenant_version_conflict``.
    """
    view = await service.update(tenant_id, version=body.version, name=body.name)
    return TenantResponse.from_view(view)


@router.delete(
    "/{tenant_id}",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=TenantResponse,
    responses=_ERRORS,
    summary="Begin destroying a tenant",
)
async def delete_tenant(
    tenant_id: UUID,
    service: TenantServiceDep,
    version: Annotated[
        int | None,
        Query(
            ge=1,
            description=(
                "Optional optimistic-locking token. Supplied, it is enforced; "
                "omitted, the tenant is destroyed at whatever version it is now."
            ),
        ),
    ] = None,
) -> TenantResponse:
    """Move a tenant to ``destroying`` and publish a destroy task.

    Allowed from ``active`` and from ``failed`` -- a tenant whose provisioning
    failed must still be removable. Returns 202: the tenant still exists, in
    ``destroying``, until the worker reports the destroy task done.
    """
    view = await service.destroy(tenant_id, version=version)
    return TenantResponse.from_view(view)


@router.get(
    "/{tenant_id}/tasks",
    response_model=TaskListResponse,
    responses={404: _ERRORS[404]},
    summary="List a tenant's tasks, newest first",
)
async def list_tenant_tasks(
    tenant_id: UUID,
    tenants_service: TenantServiceDep,
    tasks_service: TaskServiceDep,
    limit: LimitDep,
    cursor: CursorDep,
    task_type: Annotated[list[TaskType] | None, Query(alias="type")] = None,
    task_status: Annotated[list[TaskStatus] | None, Query(alias="status")] = None,
) -> TaskListResponse:
    # Confirm the tenant exists first, so an unknown id gives
    # 404 tenant_not_found rather than an empty list -- which a client would
    # read as "this tenant has no tasks".
    await tenants_service.get(tenant_id)

    page = await tasks_service.list(
        tenant_id=tenant_id,
        types=task_type,
        statuses=task_status,
        limit=limit,
        cursor=cursor,
    )
    return TaskListResponse(
        items=[TaskResponse.from_task(task) for task in page.items],
        next_cursor=page.next_cursor,
    )
