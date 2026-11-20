"""Shared fixtures.

Two deliberate choices about how these tests are wired:

**A real database, never a fake one.** Optimistic locking, the unique slug
index, ``FOR UPDATE`` row locks and ``ON CONFLICT DO NOTHING`` are the
correctness mechanisms in this service. A repository double would assert that
the mocks were called, not that the rules hold, so the integration tests run
against a real Postgres.

**An in-memory broker, not a real one.** The behaviours under test -- idempotency,
order tolerance, retry budgets, dead-lettering -- are about what the control
plane does with a message, not about AMQP. Driving them in-process makes
"deliver this twice", "deliver these backwards" and "make the next publish fail"
one line each, and the tests finish in milliseconds with no sleeps. The real
broker is covered separately by ``tests/e2e``.

The background relay and consumer are switched **off** in these fixtures. Tests
call ``relay.drain_once()`` and ``consumer.handle(...)`` themselves, so there is
nothing to wait for and no flakiness.
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import AsyncIterator

import asyncpg
import httpx
import pytest
from fastapi import FastAPI

from broker.memory import InMemoryBroker
from controlplane.config import Settings
from controlplane.main import build_app
from controlplane.messaging.consumer import TaskUpdateConsumer
from controlplane.messaging.relay import OutboxRelay
from controlplane.repo.db import apply_migrations, create_pool
from controlplane.services.task_updates import TaskUpdateService
from controlplane.services.tasks import TaskQueryService
from controlplane.services.tenants import TenantService

DEFAULT_TEST_DATABASE_URL = (
    "postgresql://controlplane:controlplane@localhost:5432/controlplane_test"
)

#: Truncated before every test. Ordered so foreign keys do not get in the way;
#: CASCADE makes the order moot but keeps the intent readable.
_TABLES = ("outbox", "processed_task_updates", "tasks", "tenants")


def _database_url() -> str:
    return os.environ.get("CP_TEST_DATABASE_URL") or os.environ.get(
        "CP_DATABASE_URL", DEFAULT_TEST_DATABASE_URL
    )


@pytest.fixture(scope="session")
def database_url() -> str:
    return _database_url()


@pytest.fixture(scope="session")
def settings(database_url: str) -> Settings:
    return Settings(
        database_url=database_url,
        # Background loops off: tests drive the relay and the consumer directly.
        run_outbox_relay=False,
        run_task_update_consumer=False,
        migrate_on_start=False,
        outbox_poll_interval_ms=10,
        outbox_batch_size=50,
        consumer_max_attempts=3,
        consumer_backoff_base_ms=1,
        consumer_backoff_max_ms=5,
        log_json=False,
        log_level="WARNING",
        default_page_size=25,
        max_page_size=200,
    )


@pytest.fixture(scope="session")
def _migrated_schema(settings: Settings) -> None:
    """Apply migrations once for the whole session.

    Deliberately *not* autouse: the unit tests are pure and must not need a
    database to run. Only ``pool`` depends on this, so ``pytest -m unit`` works
    on a laptop with nothing installed.
    """

    async def run() -> None:
        pool = await create_pool(settings)
        try:
            await apply_migrations(pool)
        finally:
            await pool.close()

    asyncio.run(run())


@pytest.fixture
async def pool(settings: Settings, _migrated_schema: None) -> AsyncIterator[asyncpg.Pool]:
    """A pool with a clean database. Also what tests use for direct assertions."""
    pool = await create_pool(settings)
    async with pool.acquire() as conn:
        await conn.execute(f"TRUNCATE {', '.join(_TABLES)} RESTART IDENTITY CASCADE")
    try:
        yield pool
    finally:
        await pool.close()


@pytest.fixture
async def memory_broker() -> AsyncIterator[InMemoryBroker]:
    broker = InMemoryBroker()
    await broker.connect()
    try:
        yield broker
    finally:
        await broker.close()


@pytest.fixture
def tenant_service(pool: asyncpg.Pool) -> TenantService:
    return TenantService(pool)


@pytest.fixture
def task_service(pool: asyncpg.Pool) -> TaskQueryService:
    return TaskQueryService(pool)


@pytest.fixture
def task_update_service(pool: asyncpg.Pool) -> TaskUpdateService:
    return TaskUpdateService(pool)


@pytest.fixture
def relay(pool: asyncpg.Pool, memory_broker: InMemoryBroker, settings: Settings) -> OutboxRelay:
    return OutboxRelay(pool, memory_broker, settings)


@pytest.fixture
def consumer(
    memory_broker: InMemoryBroker,
    task_update_service: TaskUpdateService,
    settings: Settings,
) -> TaskUpdateConsumer:
    return TaskUpdateConsumer(memory_broker, task_update_service, settings)


@pytest.fixture
async def app(
    settings: Settings, pool: asyncpg.Pool, memory_broker: InMemoryBroker
) -> AsyncIterator[FastAPI]:
    """The real application, with its real lifespan, against the test database.

    ``pool`` is requested so the database is truncated before the app boots.
    Starlette's lifespan context is entered explicitly because an ASGI transport
    does not run it, and without it ``app.state`` would be empty.
    """
    application = build_app(settings, broker=memory_broker)
    async with application.router.lifespan_context(application):
        yield application


@pytest.fixture
async def client(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://control-plane") as http:
        yield http


@pytest.fixture
def app_relay(app: FastAPI) -> OutboxRelay:
    """The relay the running application built, for tests that go through HTTP."""
    assert isinstance(app.state.relay, OutboxRelay)
    return app.state.relay


@pytest.fixture
def app_consumer(app: FastAPI) -> TaskUpdateConsumer:
    assert isinstance(app.state.consumer, TaskUpdateConsumer)
    return app.state.consumer
