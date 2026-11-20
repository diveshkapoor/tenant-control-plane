"""The inbound consumer: worker progress updates, applied safely.

The requirements ask for three properties. Each maps to something concrete here:

**Idempotent.** Handled below this module, in
:class:`~controlplane.services.task_updates.TaskUpdateService`, by the
``update_id`` ledger and the state machine. This module's job is only to decide
ack-or-dead-letter.

**Order-tolerant.** Likewise: the state machine refuses to move a task backwards,
so a late ``in_progress`` is acknowledged and dropped.

**Resilient.** That is this module. Three distinct failure modes, three distinct
responses:

* *Unparseable or off-contract message* -- rejected immediately, no retries.
  Retrying a malformed payload cannot help; it goes to the dead-letter queue
  where a human can look at it, and the consumer carries on.
* *Transient failure applying it* (database blip, deadlock, timeout) -- retried
  in place with exponential backoff and jitter, up to a budget, then
  dead-lettered.
* *Anything unexpected* -- logged with a stack trace and dead-lettered. The
  broker adapter also catches anything that escapes, so a bug cannot stop the
  consumer.
"""

from __future__ import annotations

import asyncio
import logging

from broker.port import Broker, IncomingMessage, Verdict
from broker.retry import RetryPolicy, is_transient
from contracts import PROGRESS_QUEUE, SCHEMA_VERSION, TaskProgress
from controlplane.config import Settings
from controlplane.services.task_updates import ApplyOutcome, ApplyResult, TaskUpdateService

logger = logging.getLogger(__name__)


class TaskUpdateConsumer:
    """Consumes :class:`TaskProgress` messages and applies them."""

    def __init__(
        self,
        broker: Broker,
        service: TaskUpdateService,
        settings: Settings,
        *,
        retry: RetryPolicy | None = None,
    ) -> None:
        self._broker = broker
        self._service = service
        self._settings = settings
        self._retry = retry or RetryPolicy(
            max_attempts=settings.consumer_max_attempts,
            base_ms=settings.consumer_backoff_base_ms,
            max_ms=settings.consumer_backoff_max_ms,
        )

    async def start(self) -> None:
        await self._broker.consume(
            PROGRESS_QUEUE,
            self.handle,
            prefetch=self._settings.consumer_prefetch,
        )

    async def handle(self, message: IncomingMessage) -> Verdict:
        """Handle one delivery. Never raises, so a bad message cannot stop the flow."""
        update = self._parse(message)
        if update is None:
            return Verdict.REJECT

        last_error: BaseException | None = None
        for attempt in range(1, self._retry.max_attempts + 1):
            try:
                result = await self._service.apply(update)
            except asyncio.CancelledError:
                # Shutdown, not a message failure. Leave the message unacked so
                # the broker redelivers it to whoever picks up next.
                raise
            except Exception as exc:
                if not is_transient(exc):
                    logger.exception(
                        "task update failed permanently; dead-lettering",
                        extra={"update_id": str(update.update_id), "task_id": str(update.task_id)},
                    )
                    return Verdict.REJECT

                last_error = exc
                if attempt < self._retry.max_attempts:
                    delay = self._retry.delay_for(attempt)
                    logger.warning(
                        "transient failure applying a task update; retrying",
                        extra={
                            "update_id": str(update.update_id),
                            "attempt": attempt,
                            "retry_in_s": round(delay, 3),
                            "error": str(exc),
                        },
                    )
                    await asyncio.sleep(delay)
                    continue
                break
            else:
                return self._verdict_for(update, result)

        logger.error(
            "giving up on a task update after exhausting the retry budget; dead-lettering",
            extra={
                "update_id": str(update.update_id),
                "task_id": str(update.task_id),
                "attempts": self._retry.max_attempts,
                "error": str(last_error),
            },
        )
        return Verdict.REJECT

    # ---------------------------------------------------------------- internals

    @staticmethod
    def _parse(message: IncomingMessage) -> TaskProgress | None:
        """Parse and version-check a delivery. ``None`` means "poison, reject"."""
        try:
            update = TaskProgress.model_validate_json(message.body)
        except ValueError as exc:
            # Covers malformed JSON, missing required fields and wrong types --
            # all of them unfixable by retrying.
            logger.warning(
                "rejecting an unparseable task update",
                extra={"message_id": message.message_id, "error": str(exc)},
            )
            return None

        if update.schema_version != SCHEMA_VERSION:
            # Refuse loudly rather than guess. A consumer that silently
            # best-effort parses a schema it does not know is how a breaking
            # change becomes a data-corruption incident.
            logger.error(
                "rejecting a task update with an unsupported schema version",
                extra={
                    "message_id": message.message_id,
                    "schema_version": update.schema_version,
                    "supported": SCHEMA_VERSION,
                },
            )
            return None

        return update

    @staticmethod
    def _verdict_for(update: TaskProgress, result: ApplyResult) -> Verdict:
        """Turn an apply outcome into an ack or a dead-letter."""
        if result.outcome is ApplyOutcome.UNKNOWN_TASK:
            logger.warning(
                "task update references a task that does not exist; dead-lettering",
                extra={"task_id": str(update.task_id), "update_id": str(update.update_id)},
            )
            return Verdict.REJECT

        logger.info(
            "applied a task update",
            extra={
                "outcome": result.outcome.value,
                "task_id": str(update.task_id),
                "update_id": str(update.update_id),
                "status": update.status.value,
                "task_status": result.task.status.value if result.task else None,
                "tenant_status": result.tenant.status.value if result.tenant else None,
            },
        )
        return Verdict.ACK
