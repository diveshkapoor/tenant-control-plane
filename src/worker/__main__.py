"""``python -m worker`` -- the worker simulator process.

A separate process from the control plane, sharing only the message contract and
the broker client. It has no HTTP API and no database access: everything it knows
about a tenant arrives in the message.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import signal

from broker.rabbit import RabbitBroker
from telemetry import configure_logging
from worker.config import WorkerConfig, parse_args
from worker.simulator import serve

logger = logging.getLogger(__name__)


async def _run(config: WorkerConfig) -> None:
    broker = RabbitBroker(config.broker_url)
    task = asyncio.create_task(serve(config, broker), name="worker-simulator")

    loop = asyncio.get_running_loop()
    stopping = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        # Containers are stopped with SIGTERM. Handling it means in-flight tasks
        # are left unacked and redelivered rather than abandoned.
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stopping.set)

    done, _ = await asyncio.wait(
        {task, asyncio.create_task(stopping.wait())},
        return_when=asyncio.FIRST_COMPLETED,
    )

    if task not in done:
        logger.info("shutdown signal received")
        task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


def main() -> None:
    config = parse_args()
    configure_logging(level=config.log_level, json_output=config.log_json)
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(_run(config))


if __name__ == "__main__":
    main()
