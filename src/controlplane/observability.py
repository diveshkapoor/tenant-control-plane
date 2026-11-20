"""HTTP request correlation.

The logging configuration itself is shared with the worker and lives in
:mod:`telemetry`; this module only adds the HTTP-specific piece -- taking a
request id off the wire, or minting one, and putting it back on the response.
"""

from __future__ import annotations

from uuid import uuid4

from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.requests import Request
from starlette.responses import Response

from telemetry import (
    configure_logging,
    current_request_id,
    reset_correlation_id,
    set_correlation_id,
)

REQUEST_ID_HEADER = "X-Request-Id"


class RequestContextMiddleware(BaseHTTPMiddleware):
    """Assign or adopt a request id and echo it back on the response."""

    async def dispatch(self, request: Request, call_next: RequestResponseEndpoint) -> Response:
        # Honour an inbound id so a trace survives across services; mint one
        # otherwise, so there is always something to correlate on.
        request_id = request.headers.get(REQUEST_ID_HEADER) or str(uuid4())
        token = set_correlation_id(request_id)
        try:
            response = await call_next(request)
        finally:
            reset_correlation_id(token)
        response.headers[REQUEST_ID_HEADER] = request_id
        return response


__all__ = [
    "REQUEST_ID_HEADER",
    "RequestContextMiddleware",
    "configure_logging",
    "current_request_id",
]
