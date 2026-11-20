"""Request-scoped dependencies.

Components are built once in the lifespan and hung off ``app.state``; these
helpers hand them to routes. A DI container would be more machinery than three
singletons justify, and reaching them through ``Request`` keeps the wiring
visible in one file (:mod:`controlplane.main`) rather than spread across
decorators.
"""

from __future__ import annotations

from typing import Annotated

from fastapi import Depends, Query, Request

from controlplane.config import Settings
from controlplane.repo.pagination import Cursor, decode_cursor
from controlplane.services.tenants import TenantService


def get_settings(request: Request) -> Settings:
    settings: Settings = request.app.state.settings
    return settings


def get_tenant_service(request: Request) -> TenantService:
    service: TenantService = request.app.state.tenant_service
    return service


def get_pool(request: Request) -> object:
    return request.app.state.pool


def page_limit(
    request: Request,
    limit: Annotated[
        int | None,
        Query(ge=1, description="Items per page. Defaults to CP_DEFAULT_PAGE_SIZE."),
    ] = None,
) -> int:
    """Resolve and clamp the page size against the configured maximum."""
    settings: Settings = request.app.state.settings
    if limit is None:
        return settings.default_page_size
    return min(limit, settings.max_page_size)


def page_cursor(
    cursor: Annotated[
        str | None,
        Query(description="Opaque cursor from a previous response's next_cursor."),
    ] = None,
) -> Cursor | None:
    """Decode the cursor, or raise ``bad_request`` if it is not one."""
    if cursor is None:
        return None
    return decode_cursor(cursor)


LimitDep = Annotated[int, Depends(page_limit)]
CursorDep = Annotated[Cursor | None, Depends(page_cursor)]
TenantServiceDep = Annotated[TenantService, Depends(get_tenant_service)]
SettingsDep = Annotated[Settings, Depends(get_settings)]
