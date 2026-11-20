"""Task routes: list and get only.

Tasks are read-only over HTTP. There is no POST, PATCH or DELETE here -- not
because they are unimplemented, but because a client creating or advancing a
task would bypass the tenant state machine entirely. Tasks come into existence
through the tenant endpoints and move only through the worker.
"""

from __future__ import annotations

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request

from contracts import TaskStatus, TaskType
from controlplane.api.deps import CursorDep, LimitDep
from controlplane.api.schemas import (
    ErrorResponse,
    TaskListResponse,
    TaskResponse,
)
from controlplane.services.tasks import TaskQueryService

router = APIRouter(prefix="/v1/tasks", tags=["tasks"])


def get_task_service(request: Request) -> TaskQueryService:
    service: TaskQueryService = request.app.state.task_service
    return service


TaskServiceDep = Annotated[TaskQueryService, Depends(get_task_service)]


@router.get(
    "",
    response_model=TaskListResponse,
    responses={
        400: {"model": ErrorResponse, "description": "bad_request"},
        422: {"model": ErrorResponse, "description": "validation_error"},
    },
    summary="List tasks, newest first",
)
async def list_tasks(
    service: TaskServiceDep,
    limit: LimitDep,
    cursor: CursorDep,
    tenant_id: Annotated[UUID | None, Query(description="Filter to one tenant.")] = None,
    task_type: Annotated[
        list[TaskType] | None, Query(alias="type", description="Repeatable.")
    ] = None,
    task_status: Annotated[
        list[TaskStatus] | None, Query(alias="status", description="Repeatable.")
    ] = None,
) -> TaskListResponse:
    page = await service.list(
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


@router.get(
    "/{task_id}",
    response_model=TaskResponse,
    responses={404: {"model": ErrorResponse, "description": "task_not_found"}},
    summary="Get one task",
)
async def get_task(task_id: UUID, service: TaskServiceDep) -> TaskResponse:
    return TaskResponse.from_task(await service.get(task_id))
