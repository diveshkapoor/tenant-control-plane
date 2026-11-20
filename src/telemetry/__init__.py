"""Logging setup and request correlation, shared by both processes.

Sits alongside :mod:`contracts` and :mod:`broker` at the bottom of the
dependency graph. The control plane and the worker both emit logs and both
should emit them in the same shape -- a reviewer tailing ``docker compose logs``
is reading one stream, not two.

Logs are JSON by default, because in a deployed environment the only reader is a
log aggregator. Set ``*_LOG_JSON=false`` for a human-readable console renderer
when working locally.
"""

from __future__ import annotations

import logging
import sys
from contextvars import ContextVar
from typing import Any

import structlog

#: The id correlating every log line emitted while handling one request or one
#: message. A ContextVar rather than a parameter so a repository five frames
#: down logs it without every signature in between carrying a tracing argument.
_correlation_id: ContextVar[str | None] = ContextVar("correlation_id", default=None)


def current_request_id() -> str | None:
    """The correlation id for the work in flight on this task, if any."""
    return _correlation_id.get()


def set_correlation_id(value: str | None) -> Any:
    """Set the correlation id. Returns a token to pass to :func:`reset_correlation_id`."""
    return _correlation_id.set(value)


def reset_correlation_id(token: Any) -> None:
    _correlation_id.reset(token)


def _inject_correlation_id(
    _logger: object, _name: str, event_dict: structlog.typing.EventDict
) -> structlog.typing.EventDict:
    value = _correlation_id.get()
    if value is not None:
        event_dict.setdefault("request_id", value)
    return event_dict


def configure_logging(*, level: str = "INFO", json_output: bool = True) -> None:
    """Point structlog and the standard library at a single renderer.

    Libraries (asyncpg, aio-pika, uvicorn) log through the standard library, so
    stdlib records are routed through structlog's formatter as well. Without
    that, half the output is JSON and half is plain text, which breaks every
    log query that assumes one format.
    """
    shared: list[structlog.typing.Processor] = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        _inject_correlation_id,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        structlog.processors.StackInfoRenderer(),
    ]
    renderer: structlog.typing.Processor = (
        structlog.processors.JSONRenderer()
        if json_output
        else structlog.dev.ConsoleRenderer(colors=False)
    )

    structlog.configure(
        processors=[*shared, structlog.processors.format_exc_info, renderer],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(
        structlog.stdlib.ProcessorFormatter(
            foreign_pre_chain=shared,
            processors=[
                structlog.stdlib.ProcessorFormatter.remove_processors_meta,
                renderer,
            ],
        )
    )

    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(level.upper())

    # Uvicorn installs its own handlers; clearing them avoids duplicate lines.
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        uvicorn_logger = logging.getLogger(name)
        uvicorn_logger.handlers = []
        uvicorn_logger.propagate = True


__all__ = [
    "configure_logging",
    "current_request_id",
    "reset_correlation_id",
    "set_correlation_id",
]
