"""One place that turns anything thrown into the documented error envelope.

Registered as FastAPI exception handlers, so no route ever formats an error. A
route raises a domain error and the correct status code, code string and body
shape follow from the exception class.

Status mapping (also in the README):

===========================  ======  =================================================
code                         status  when
===========================  ======  =================================================
``tenant_not_found``            404  no tenant with that id
``task_not_found``              404  no task with that id
``not_found``                   404  no such route
``tenant_already_exists``       409  slug is taken, including by a destroyed tenant
``tenant_update_not_allowed``   409  the tenant's status forbids this mutation
``tenant_version_conflict``     409  the client's ``version`` is not current
``validation_error``            422  body or query parameters failed validation
``bad_request``                 400  malformed request, e.g. an undecodable cursor
``method_not_allowed``          405  wrong method for an existing route
``internal_error``              500  unhandled -- a bug; details are never leaked
===========================  ======  =================================================

409 rather than 422 for the three conflict cases: the request is well-formed and
would have been valid a moment earlier. It conflicts with current state, which is
exactly what 409 means, and it tells a client the right reaction is to re-read
and retry rather than to fix the payload.
"""

from __future__ import annotations

import logging

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from controlplane.api.schemas import ErrorBody, ErrorResponse
from controlplane.domain.errors import DomainError, ErrorCode
from controlplane.observability import current_request_id

logger = logging.getLogger(__name__)


def error_response(
    *,
    status: int,
    code: ErrorCode | str,
    message: str,
    details: dict[str, object] | None = None,
) -> JSONResponse:
    body = ErrorResponse(
        error=ErrorBody(
            code=str(code),
            message=message,
            details=dict(details or {}),
            request_id=current_request_id(),
        )
    )
    return JSONResponse(status_code=status, content=body.model_dump(mode="json"))


async def _domain_error_handler(_: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, DomainError)
    return error_response(
        status=exc.http_status,
        code=exc.code,
        message=exc.message,
        details=exc.details,
    )


async def _validation_error_handler(_: Request, exc: Exception) -> JSONResponse:
    """Flatten FastAPI's validation errors into the same envelope.

    The default 422 body is a bare list under ``detail``, which is a different
    shape from every other error this service returns. Clients should not have to
    branch on response shape to find out what went wrong.
    """
    assert isinstance(exc, RequestValidationError)
    fields = [
        {
            # Drop the leading "body"/"query" segment: the location within the
            # request is already implied by where the parameter lives.
            "field": ".".join(str(part) for part in error["loc"][1:])
            or ".".join(str(part) for part in error["loc"]),
            "message": error["msg"],
            "type": error["type"],
        }
        for error in exc.errors()
    ]
    return error_response(
        status=422,
        code=ErrorCode.VALIDATION_ERROR,
        message="the request failed validation",
        details={"fields": fields},
    )


async def _http_error_handler(_: Request, exc: Exception) -> JSONResponse:
    """Give Starlette's own 404/405 responses the project envelope too."""
    assert isinstance(exc, StarletteHTTPException)
    code = {
        404: ErrorCode.NOT_FOUND,
        405: ErrorCode.METHOD_NOT_ALLOWED,
    }.get(exc.status_code)
    if code is None:
        code = ErrorCode.BAD_REQUEST if exc.status_code < 500 else ErrorCode.INTERNAL_ERROR
    return error_response(
        status=exc.status_code,
        code=code,
        message=str(exc.detail),
    )


async def _unhandled_error_handler(_: Request, exc: Exception) -> JSONResponse:
    """Last resort. Logs the stack trace; returns nothing about it.

    An unexpected exception is a bug, and the response body is the wrong place
    to publish one -- it leaks internals to whoever is calling. The request id
    is the bridge: the client quotes it, the log has the trace.
    """
    logger.exception("unhandled exception", extra={"error_type": type(exc).__name__})
    return error_response(
        status=500,
        code=ErrorCode.INTERNAL_ERROR,
        message="the request could not be completed",
    )


def register_error_handlers(app: FastAPI) -> None:
    app.add_exception_handler(DomainError, _domain_error_handler)
    app.add_exception_handler(RequestValidationError, _validation_error_handler)
    app.add_exception_handler(StarletteHTTPException, _http_error_handler)
    app.add_exception_handler(Exception, _unhandled_error_handler)
