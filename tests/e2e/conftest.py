"""End-to-end fixtures: a real broker and the worker as a real process.

The integration suite deliberately swaps the broker out so it can test the
control plane's logic deterministically. This suite does the opposite -- real
RabbitMQ, the real ``python -m worker`` process, the background relay and
consumer actually running -- to prove the wiring that the in-memory broker
stands in for: topology declaration, publisher confirms, acknowledgement, and
two processes that only know each other through the broker.

Skipped automatically when no broker is reachable, so ``make test`` on a machine
without RabbitMQ still runs everything else.
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
from collections.abc import AsyncIterator, Callable, Coroutine
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi import FastAPI

from broker.rabbit import RabbitBroker
from broker.retry import RetryPolicy
from contracts import PROGRESS_DLQ, PROGRESS_QUEUE, TASKS_DLQ, TASKS_QUEUE
from controlplane.config import Settings
from controlplane.main import build_app

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_BROKER_URL = "amqp://guest:guest@localhost:5672/"


def broker_url() -> str:
    return os.environ.get("CP_BROKER_URL", DEFAULT_BROKER_URL)


async def _broker_is_reachable() -> bool:
    probe = RabbitBroker(broker_url(), retry=RetryPolicy(max_attempts=1))
    try:
        await probe.connect()
    except Exception:
        return False
    await probe.close()
    return True


@pytest.fixture(scope="session")
def require_broker() -> None:
    if not asyncio.run(_broker_is_reachable()):
        pytest.skip(f"no broker reachable at {broker_url()}")


@pytest.fixture
async def purged_broker(require_broker: None) -> AsyncIterator[RabbitBroker]:
    """A connected broker whose queues start empty.

    Leftovers from a previous run would otherwise be picked up mid-test and make
    the assertions meaningless.
    """
    broker = RabbitBroker(broker_url())
    await broker.connect()

    # Refuse to run against a broker somebody else is already consuming from.
    #
    # A control plane or worker left running from a demo competes for these
    # queues, applies the messages to *its* database, and the test then waits
    # forever for a transition that was handled elsewhere. Saying so is far more
    # useful than a bare timeout.
    #
    # `make test` never hits this: the test stack in docker-compose.yml has its
    # own broker. It is reachable when running the suite from a local venv
    # against the same broker as `make up`.
    for queue in (TASKS_QUEUE, PROGRESS_QUEUE):
        consumers = await broker.queue_consumers(queue)
        if consumers:
            await broker.close()
            pytest.skip(
                f"{consumers} other consumer(s) are attached to {queue!r} on "
                f"{broker_url()}, and they would steal these tests' messages. "
                "Use `make test` (which boots an isolated broker), or stop the "
                "running stack first: docker compose stop control-plane worker"
            )

    for queue in (TASKS_QUEUE, TASKS_DLQ, PROGRESS_QUEUE, PROGRESS_DLQ):
        await broker.purge(queue)
    try:
        yield broker
    finally:
        await broker.close()


@pytest.fixture
def e2e_settings(settings: Settings) -> Settings:
    """Like the integration settings, but with the background loops switched on."""
    return settings.model_copy(
        update={
            "broker_url": broker_url(),
            "run_outbox_relay": True,
            "run_task_update_consumer": True,
            "outbox_poll_interval_ms": 50,
        }
    )


@pytest.fixture
async def live_client(
    e2e_settings: Settings, pool: Any, purged_broker: RabbitBroker
) -> AsyncIterator[httpx.AsyncClient]:
    """The control plane running for real: relay publishing, consumer consuming."""
    del pool, purged_broker  # ordering only: truncate the database, purge the queues
    application: FastAPI = build_app(e2e_settings)
    async with application.router.lifespan_context(application):
        transport = httpx.ASGITransport(app=application)
        async with httpx.AsyncClient(transport=transport, base_url="http://control-plane") as c:
            yield c


@pytest.fixture
def run_worker() -> Callable[..., subprocess.Popen[bytes]]:
    """Start ``python -m worker`` as a child process with the given arguments."""
    started: list[subprocess.Popen[bytes]] = []

    def start(*args: str) -> subprocess.Popen[bytes]:
        env = {
            **os.environ,
            "PYTHONPATH": str(REPO_ROOT / "src"),
            "WORKER_BROKER_URL": broker_url(),
            "WORKER_LOG_JSON": "false",
            # Never inherit a seed from the shell; these tests set it explicitly.
            "WORKER_SEED": "",
        }
        process = subprocess.Popen(  # noqa: S603 - fixed argv, no shell
            [sys.executable, "-m", "worker", *args],
            cwd=REPO_ROOT,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        started.append(process)
        return process

    yield start

    for process in started:
        process.terminate()
        try:
            # communicate() also closes the pipes; a bare wait() leaks the
            # stdout reader and Python reports it as a ResourceWarning, which
            # this suite treats as an error.
            output, _ = process.communicate(timeout=10)
        except subprocess.TimeoutExpired:  # pragma: no cover - defensive
            process.kill()
            output, _ = process.communicate()
        if output:
            # Surfaced only when a test fails, via pytest's captured output.
            print(output.decode(errors="replace"))


async def eventually(
    check: Callable[[], Coroutine[Any, Any, bool]],
    *,
    timeout_s: float = 20.0,
    interval_s: float = 0.1,
) -> None:
    """Poll until ``check`` returns True, or fail with a clear timeout.

    Real processes and a real broker mean real asynchrony, so these tests poll.
    The polling is confined to this helper and every call site states what it is
    waiting for.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    while loop.time() < deadline:
        if await check():
            return
        await asyncio.sleep(interval_s)
    raise AssertionError(f"condition was still false after {timeout_s}s")
