"""Application wiring.

One place that knows how the pieces fit together: open the pool, run migrations,
connect the broker, build the services, start the outbox relay and the inbound
consumer, and tear it all down in reverse on shutdown.

Startup order matters. The relay and the consumer are started *after* migrations
and after the broker is connected, so neither can touch a half-built database or
an undeclared queue.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from broker.port import Broker
from broker.rabbit import RabbitBroker
from controlplane.api import health, tasks, tenants
from controlplane.api.errors import register_error_handlers
from controlplane.config import Settings, load_settings
from controlplane.messaging.consumer import TaskUpdateConsumer
from controlplane.messaging.relay import OutboxRelay
from controlplane.observability import RequestContextMiddleware, configure_logging
from controlplane.repo import db
from controlplane.services.task_updates import TaskUpdateService
from controlplane.services.tasks import TaskQueryService
from controlplane.services.tenants import TenantService

logger = logging.getLogger(__name__)

DESCRIPTION = """
Control plane for asynchronous multi-tenant provisioning.

Creating, updating or deleting a tenant records the change and an accompanying
**task** in one database transaction, then publishes that task to a broker. A
worker performs the provisioning and reports progress back; the control plane
applies those reports to the task and, when a task finishes, to the tenant.

Tenants are mutated only through these endpoints and through task outcomes.
Tasks are read-only here.
"""


def build_app(
    settings: Settings | None = None,
    *,
    broker: Broker | None = None,
) -> FastAPI:
    """Create the application.

    ``settings`` and ``broker`` are injectable so the test suite can boot the
    real app against a test database and an in-memory broker. Production passes
    neither and gets the environment's configuration and RabbitMQ.
    """
    resolved = settings or load_settings()
    configure_logging(level=resolved.log_level, json_output=resolved.log_json)

    app = FastAPI(
        title="Tenant Provisioning Control Plane",
        description=DESCRIPTION,
        version="0.1.0",
        lifespan=_lifespan,
        docs_url="/docs",
        openapi_url="/openapi.json",
    )
    app.state.settings = resolved
    app.state.injected_broker = broker

    app.add_middleware(RequestContextMiddleware)
    register_error_handlers(app)

    app.include_router(health.router)
    app.include_router(tenants.router)
    app.include_router(tasks.router)
    return app


@asynccontextmanager
async def _lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings: Settings = app.state.settings

    pool = await db.create_pool(settings)
    app.state.pool = pool

    if settings.migrate_on_start:
        applied = await db.apply_migrations(pool)
        logger.info("migrations up to date", extra={"applied": applied})

    broker: Broker = app.state.injected_broker or RabbitBroker(settings.broker_url)
    await broker.connect()
    app.state.broker = broker

    relay = OutboxRelay(pool, broker, settings)
    app.state.relay = relay

    # The relay is handed to the tenant service as a wake-up callback, not as a
    # publisher. The service cannot publish even if it wanted to -- it can only
    # say "there is something new in the outbox".
    app.state.tenant_service = TenantService(pool, notify_outbox=relay.notify)
    app.state.task_service = TaskQueryService(pool)
    app.state.task_update_service = TaskUpdateService(pool)

    consumer = TaskUpdateConsumer(broker, app.state.task_update_service, settings)
    app.state.consumer = consumer

    if settings.run_outbox_relay:
        await relay.start()
    if settings.run_task_update_consumer:
        await consumer.start()

    logger.info(
        "control plane ready",
        extra={
            "outbox_relay": settings.run_outbox_relay,
            "task_update_consumer": settings.run_task_update_consumer,
        },
    )

    try:
        yield
    finally:
        # Reverse order: stop producing and consuming before closing what they
        # depend on, so nothing is mid-publish when the connection goes.
        await relay.stop()
        await broker.close()
        await pool.close()
        logger.info("control plane stopped")


def app() -> FastAPI:
    """Factory entry point for ``uvicorn controlplane.main:app --factory``."""
    return build_app()
