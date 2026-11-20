"""The outbox relay: the only thing in this service that publishes an event.

Why a relay instead of publishing from the request handler:

A handler that commits and then publishes has a window -- if the process dies in
between, the tenant exists and no worker will ever hear about it. A handler that
publishes and then commits has the opposite and worse problem: a rolled-back
transaction leaves a worker provisioning a tenant that does not exist. Neither
can be fixed by reordering, because two systems cannot be committed atomically.

So the event is written into the same database transaction as the tenant and the
task, and a separate loop moves committed rows onto the broker. The guarantees
that falls out of:

* nothing is published before the commit -- the row is not visible until then;
* nothing is published on a rollback -- the row is gone;
* nothing is lost after a commit -- the row is still there on the next pass.

What it does *not* give is exactly-once publication: the relay can publish a
message and die before recording that it did, and then publish it again. That is
inherent, not an oversight -- the task id travels with every event and is the
worker's deduplication key.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging

import asyncpg

from broker.port import Broker, OutboundMessage
from broker.retry import RetryPolicy
from contracts import now_utc
from controlplane.config import Settings
from controlplane.repo import outbox

logger = logging.getLogger(__name__)


class OutboxRelay:
    """Moves committed outbox rows onto the broker."""

    def __init__(
        self,
        pool: asyncpg.Pool,
        broker: Broker,
        settings: Settings,
        *,
        retry: RetryPolicy | None = None,
    ) -> None:
        self._pool = pool
        self._broker = broker
        self._settings = settings
        self._retry = retry or RetryPolicy()
        # Set by the service layer after a commit so a new event goes out in
        # milliseconds rather than on the next poll tick. Purely a latency
        # optimisation -- the poll is what makes the relay correct.
        self._wakeup = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    # ------------------------------------------------------------------ control

    def notify(self) -> None:
        """Wake the relay now. Safe to call from anywhere, never raises."""
        self._wakeup.set()

    async def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="outbox-relay")

    async def stop(self) -> None:
        if self._task is None:
            return
        self._task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await self._task
        self._task = None

    # --------------------------------------------------------------------- loop

    async def _run(self) -> None:
        interval = self._settings.outbox_poll_interval_ms / 1000
        while True:
            try:
                published = await self.drain_once()
                # Keep draining while there is a backlog instead of sleeping
                # between every batch.
                if published >= self._settings.outbox_batch_size:
                    continue
            except asyncio.CancelledError:
                raise
            except Exception:
                # The relay is a background loop: if it dies, events stop
                # flowing silently. Log and keep going -- unpublished rows are
                # still unpublished, so nothing is lost by trying again.
                logger.exception("outbox relay pass failed")

            self._wakeup.clear()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._wakeup.wait(), timeout=interval)

    async def drain_once(self) -> int:
        """Publish one batch of unpublished rows. Returns how many went out.

        Exposed separately from the loop so tests can drive the relay a batch at
        a time instead of racing a background task.
        """
        sent: list[int] = []
        async with self._pool.acquire() as conn, conn.transaction():
            records = await outbox.claim_batch(conn, limit=self._settings.outbox_batch_size)
            if not records:
                return 0

            for index, record in enumerate(records):
                message = OutboundMessage(
                    exchange=record.exchange,
                    routing_key=record.routing_key,
                    body=json.dumps(record.payload, separators=(",", ":")).encode(),
                    message_id=record.event_id,
                )
                try:
                    await self._broker.publish(message)
                except Exception as exc:
                    # Stop at the first failure rather than pressing on. The rows
                    # stay locked-but-unpublished, the transaction below records
                    # the attempt, and the next pass starts from the same place --
                    # which keeps per-stream ordering intact.
                    await outbox.record_failure(
                        conn,
                        ids=[pending.id for pending in records[index:]],
                        error=repr(exc),
                    )
                    logger.warning(
                        "publishing from the outbox failed; will retry",
                        extra={"event_id": str(record.event_id), "error": str(exc)},
                    )
                    break
                sent.append(record.id)

            await outbox.mark_published(conn, ids=sent, now=now_utc())

        if sent:
            logger.info("published events from the outbox", extra={"count": len(sent)})
        return len(sent)

    async def backlog(self) -> int:
        async with self._pool.acquire() as conn:
            return await outbox.count_unpublished(conn)
