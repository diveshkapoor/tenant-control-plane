"""An in-process broker, used by the integration tests.

It exists so the control plane's messaging *behaviour* -- idempotency, order
tolerance, retry budgets, dead-lettering -- can be tested deterministically,
without waiting on a real broker's timing. Tests can deliver a message twice,
deliver them backwards, or make a publish fail on demand, none of which is
pleasant to arrange against RabbitMQ.

It is not a RabbitMQ emulator and does not try to be. The real broker is
exercised by the end-to-end tests; this one exercises our code.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections import defaultdict
from dataclasses import dataclass, field

from broker.port import IncomingMessage, MessageHandler, OutboundMessage, Verdict


@dataclass(frozen=True, slots=True)
class _Binding:
    exchange: str
    queue: str
    pattern: str


def topic_matches(pattern: str, routing_key: str) -> bool:
    """AMQP topic matching: ``*`` is one word, ``#`` is zero or more.

    Implemented rather than stubbed out because getting bindings wrong is a
    classic way for a messaging change to quietly deliver nothing, and the tests
    should fail for the same reason production would.
    """
    pattern_parts = pattern.split(".")
    key_parts = routing_key.split(".")

    def match(pi: int, ki: int) -> bool:
        if pi == len(pattern_parts):
            return ki == len(key_parts)
        segment = pattern_parts[pi]
        if segment == "#":
            # '#' may absorb any number of remaining words, including none.
            return any(match(pi + 1, k) for k in range(ki, len(key_parts) + 1))
        if ki == len(key_parts):
            return False
        if segment in ("*", key_parts[ki]):
            return match(pi + 1, ki + 1)
        return False

    return match(0, 0)


@dataclass(slots=True)
class InMemoryBroker:
    """A :class:`~broker.port.Broker` that routes messages inside one process."""

    #: Every message handed to :meth:`publish`, in order. Test assertions read this.
    published: list[OutboundMessage] = field(default_factory=list)
    #: Messages a handler rejected, i.e. what the dead-letter queue would hold.
    dead_lettered: dict[str, list[IncomingMessage]] = field(
        default_factory=lambda: defaultdict(list)
    )
    #: Set to a positive number to make the next N publishes fail, simulating a
    #: broker blip. The outbox relay must leave those rows unpublished.
    fail_next_publishes: int = 0

    _queues: dict[str, asyncio.Queue[IncomingMessage]] = field(default_factory=dict, init=False)
    _bindings: list[_Binding] = field(default_factory=list, init=False)
    _consumers: list[asyncio.Task[None]] = field(default_factory=list, init=False)
    _connected: bool = field(default=False, init=False)

    # ---------------------------------------------------------------- lifecycle

    async def connect(self) -> None:
        if self._connected:
            return
        # Mirrors the real topology closely enough that a binding mistake in the
        # contract package shows up here too.
        from contracts import (
            PROGRESS_BINDING_PATTERN,
            PROGRESS_EXCHANGE,
            PROGRESS_QUEUE,
            TASKS_BINDING_PATTERN,
            TASKS_EXCHANGE,
            TASKS_QUEUE,
        )

        self.bind(exchange=TASKS_EXCHANGE, queue=TASKS_QUEUE, pattern=TASKS_BINDING_PATTERN)
        self.bind(
            exchange=PROGRESS_EXCHANGE,
            queue=PROGRESS_QUEUE,
            pattern=PROGRESS_BINDING_PATTERN,
        )
        self._connected = True

    async def close(self) -> None:
        for task in self._consumers:
            task.cancel()
        for task in self._consumers:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._consumers.clear()
        self._connected = False

    # ---------------------------------------------------------------- topology

    def bind(self, *, exchange: str, queue: str, pattern: str) -> None:
        """Bind a queue to an exchange with a routing pattern."""
        self._queues.setdefault(queue, asyncio.Queue())
        self._bindings.append(_Binding(exchange=exchange, queue=queue, pattern=pattern))

    # --------------------------------------------------------------- publishing

    async def publish(self, message: OutboundMessage) -> None:
        if self.fail_next_publishes > 0:
            self.fail_next_publishes -= 1
            raise ConnectionError("simulated broker failure")

        self.published.append(message)
        for binding in self._bindings:
            if binding.exchange != message.exchange:
                continue
            if not topic_matches(binding.pattern, message.routing_key):
                continue
            await self._queues[binding.queue].put(
                IncomingMessage(
                    body=message.body,
                    message_id=str(message.message_id) if message.message_id else None,
                    headers=dict(message.headers),
                )
            )

    # --------------------------------------------------------------- consuming

    async def consume(self, queue: str, handler: MessageHandler, *, prefetch: int) -> None:
        del prefetch  # the in-memory broker delivers one at a time
        target = self._queues.setdefault(queue, asyncio.Queue())

        async def pump() -> None:
            while True:
                message = await target.get()
                await self._dispatch(queue, message, handler)

        self._consumers.append(asyncio.create_task(pump()))

    async def deliver(
        self, queue: str, message: IncomingMessage, handler: MessageHandler
    ) -> Verdict:
        """Hand one message straight to a handler, bypassing the queue.

        How the tests replay a delivery, reorder two of them, or feed in a
        deliberately malformed body.
        """
        return await self._dispatch(queue, message, handler)

    async def _dispatch(
        self, queue: str, message: IncomingMessage, handler: MessageHandler
    ) -> Verdict:
        try:
            verdict = await handler(message)
        except Exception:
            # Same contract as the RabbitMQ adapter: a raising handler rejects
            # the message rather than killing the consumer.
            verdict = Verdict.REJECT
        if verdict is Verdict.REJECT:
            self.dead_lettered[queue].append(message)
        return verdict

    # ------------------------------------------------------------------- helpers

    async def drain(self, queue: str) -> list[IncomingMessage]:
        """Remove and return everything currently queued."""
        target = self._queues.setdefault(queue, asyncio.Queue())
        messages: list[IncomingMessage] = []
        while not target.empty():
            messages.append(target.get_nowait())
        return messages

    def depth(self, queue: str) -> int:
        target = self._queues.get(queue)
        return target.qsize() if target else 0
