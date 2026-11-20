"""The worker simulator.

Consumes tasks the control plane published, pretends to do the provisioning, and
reports progress back over the broker. The "work" is a sleep; everything else --
the message flow, the ordering, the acknowledgement discipline -- behaves the way
a real worker would.

Acknowledgement order is the part worth looking at. The inbound task message is
acked only *after* the terminal progress update has been published and confirmed.
Acking earlier would mean a crash mid-provisioning silently loses the task: the
broker considers it delivered and the tenant sits in ``provisioning`` forever.
Acking later means a crash causes redelivery and the task is worked twice -- which
is fine, because the progress updates carry deterministic ids and the control
plane deduplicates them. Given the choice between losing work and repeating it,
repeat it.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import random
from dataclasses import dataclass
from uuid import UUID

from broker.port import Broker, IncomingMessage, OutboundMessage, Verdict
from contracts import (
    PROGRESS_EXCHANGE,
    PROGRESS_ROUTING_KEY,
    SCHEMA_VERSION,
    TASKS_QUEUE,
    TaskDispatched,
    TaskFailure,
    TaskProgress,
    TaskStatus,
)
from telemetry import reset_correlation_id, set_correlation_id
from worker.config import WorkerConfig

logger = logging.getLogger(__name__)

#: Error code reported on a simulated failure. A real worker would have many.
SIMULATED_FAILURE_CODE = "provisioning_failed"


@dataclass(frozen=True, slots=True)
class Plan:
    """Everything decided about a task before any of it is published."""

    will_fail: bool
    delay_s: float
    duplicate: bool
    out_of_order: bool
    drop_in_progress: bool


class WorkerSimulator:
    """Consumes dispatched tasks and publishes progress back."""

    def __init__(self, broker: Broker, config: WorkerConfig) -> None:
        self._broker = broker
        self._config = config

    # ------------------------------------------------------------------ running

    async def run(self) -> None:
        """Connect, start consuming, and stay up until cancelled."""
        await self._broker.connect()
        await self._broker.consume(TASKS_QUEUE, self.handle, prefetch=self._config.concurrency)
        logger.info(
            "worker simulator ready",
            extra={
                "concurrency": self._config.concurrency,
                "fail_rate": self._config.fail_rate,
                "delay_ms": [self._config.min_delay_ms, self._config.max_delay_ms],
                "duplicate_rate": self._config.duplicate_rate,
                "out_of_order_rate": self._config.out_of_order_rate,
                "drop_in_progress_rate": self._config.drop_in_progress_rate,
                "seed": self._config.seed,
            },
        )
        # Nothing left to do on this task; the broker drives the handler.
        await asyncio.Event().wait()

    # ----------------------------------------------------------------- handling

    async def handle(self, message: IncomingMessage) -> Verdict:
        """Work one dispatched task. Never raises."""
        event = self._parse(message)
        if event is None:
            return Verdict.REJECT

        token = set_correlation_id(str(event.task.id))
        try:
            await self._provision(event)
        except asyncio.CancelledError:
            # Shutting down. Leave the message unacked so it is redelivered and
            # the task is not quietly dropped.
            raise
        except Exception:
            logger.exception("failed to report progress for a task")
            # Do not ack: something is wrong with the broker or our own code, and
            # redelivery gives the task another chance.
            return Verdict.REJECT
        finally:
            reset_correlation_id(token)

        return Verdict.ACK

    async def _provision(self, event: TaskDispatched) -> None:
        plan = self._plan(event.task.id)
        terminal = TaskStatus.FAILED if plan.will_fail else TaskStatus.DONE

        logger.info(
            "starting task",
            extra={
                "task_id": str(event.task.id),
                "task_type": event.task.type.value,
                "tenant_slug": event.tenant.slug,
                "will_fail": plan.will_fail,
                "delay_s": round(plan.delay_s, 3),
            },
        )

        if plan.out_of_order:
            # Publish the terminal update first, then the stale in_progress. The
            # control plane must apply the first and discard the second.
            await self._publish(event, terminal, duplicate=plan.duplicate)
            await asyncio.sleep(plan.delay_s)
            await self._publish(event, TaskStatus.IN_PROGRESS, duplicate=plan.duplicate)
            return

        if not plan.drop_in_progress:
            await self._publish(event, TaskStatus.IN_PROGRESS, duplicate=plan.duplicate)

        # The simulated provisioning work.
        await asyncio.sleep(plan.delay_s)

        await self._publish(event, terminal, duplicate=plan.duplicate)

    # -------------------------------------------------------------- publishing

    async def _publish(self, event: TaskDispatched, status: TaskStatus, *, duplicate: bool) -> None:
        failure = (
            TaskFailure(
                code=SIMULATED_FAILURE_CODE,
                message=f"simulated failure provisioning {event.tenant.slug}",
            )
            if status is TaskStatus.FAILED
            else None
        )
        update = TaskProgress.build(
            task_id=event.task.id,
            tenant_id=event.task.tenant_id,
            status=status,
            error=failure,
        )
        body = update.model_dump_json().encode()
        message = OutboundMessage(
            exchange=PROGRESS_EXCHANGE,
            routing_key=PROGRESS_ROUTING_KEY,
            body=body,
            message_id=update.update_id,
        )

        # Publishing the identical message twice is safe precisely because
        # update_id is derived from (task_id, status) rather than generated per
        # publish -- both copies carry the same key.
        copies = 2 if duplicate else 1
        for _ in range(copies):
            await self._broker.publish(message)

        logger.info(
            "published progress",
            extra={
                "task_id": str(event.task.id),
                "status": status.value,
                "update_id": str(update.update_id),
                "copies": copies,
            },
        )

    # ---------------------------------------------------------------- internals

    def _plan(self, task_id: UUID) -> Plan:
        """Draw every random decision for a task at once.

        The generator is seeded from ``(seed, task_id)`` rather than being a
        single shared stream. With concurrency, a shared stream makes a seeded
        run non-reproducible, because which task draws which number depends on
        scheduling. Per-task seeding means ``--seed=42`` gives the same verdict
        for the same task id every time, however the work interleaves.
        """
        rng = (
            random.Random(f"{self._config.seed}:{task_id}")
            if self._config.seed is not None
            else random.Random()
        )
        return Plan(
            will_fail=rng.random() < self._config.fail_rate,
            delay_s=rng.uniform(self._config.min_delay_ms, self._config.max_delay_ms) / 1000,
            duplicate=rng.random() < self._config.duplicate_rate,
            out_of_order=rng.random() < self._config.out_of_order_rate,
            drop_in_progress=rng.random() < self._config.drop_in_progress_rate,
        )

    @staticmethod
    def _parse(message: IncomingMessage) -> TaskDispatched | None:
        """Parse a dispatched task. ``None`` means reject it to the dead-letter queue."""
        try:
            event = TaskDispatched.model_validate_json(message.body)
        except ValueError as exc:
            logger.warning(
                "rejecting an unparseable task event",
                extra={"message_id": message.message_id, "error": str(exc)},
            )
            return None

        if event.schema_version != SCHEMA_VERSION:
            logger.error(
                "rejecting a task event with an unsupported schema version",
                extra={"schema_version": event.schema_version, "supported": SCHEMA_VERSION},
            )
            return None

        return event


async def serve(config: WorkerConfig, broker: Broker) -> None:
    """Run the simulator until interrupted, then shut the broker down cleanly."""
    simulator = WorkerSimulator(broker, config)
    try:
        await simulator.run()
    except asyncio.CancelledError:
        logger.info("worker simulator stopping")
        raise
    finally:
        with contextlib.suppress(Exception):
            await broker.close()
