"""Liveness and readiness.

Two endpoints because they answer different questions and a container platform
reacts differently to each:

* ``/healthz`` -- is this process alive? No dependency checks. If it needed the
  database to answer, a database blip would restart every replica, turning a
  recoverable outage into a crash loop.
* ``/readyz`` -- can this process serve traffic? Checks the database and reports
  the outbox backlog, so an instance whose dependencies are down is taken out of
  the load balancer rather than killed.
"""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Request, Response, status

from controlplane.api.schemas import HealthResponse, ReadinessResponse
from controlplane.repo import db

router = APIRouter(tags=["health"])


def _state(request: Request) -> Request:
    return request


@router.get("/healthz", response_model=HealthResponse, summary="Liveness probe")
async def healthz() -> HealthResponse:
    return HealthResponse(status="ok")


@router.get("/readyz", response_model=ReadinessResponse, summary="Readiness probe")
async def readyz(
    response: Response,
    request: Annotated[Request, Depends(_state)],
) -> ReadinessResponse:
    pool = request.app.state.pool
    relay = getattr(request.app.state, "relay", None)

    try:
        await db.ping(pool)
    except Exception:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return ReadinessResponse(status="unready", database="down", outbox_backlog=-1)

    backlog = await relay.backlog() if relay is not None else 0
    return ReadinessResponse(status="ok", database="up", outbox_backlog=backlog)
