"""RabbitMQ implementation of the :class:`~broker.port.Broker` port.

Why RabbitMQ: the two behaviours the requirements ask for are things it does
natively rather than things the application has to build. Publisher confirms
give a publish that is actually acknowledged by the broker, and a dead-letter
exchange gives somewhere for a poison message to go that is not "back on the
queue". Its management HTTP API also makes it easy for a reviewer to inject raw
messages by hand, which the negative-scenario scripts rely on.

Topology is declared by whichever process connects first, and declaration is
idempotent, so there is no ordering requirement between the control plane and
the worker starting up.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable

import aio_pika
from aio_pika.abc import (
    AbstractIncomingMessage,
    AbstractQueue,
    AbstractRobustChannel,
    AbstractRobustConnection,
    AbstractRobustExchange,
)

from broker.port import IncomingMessage, MessageHandler, OutboundMessage, Verdict
from broker.retry import RetryPolicy, is_transient
from contracts import (
    PROGRESS_BINDING_PATTERN,
    PROGRESS_DLQ,
    PROGRESS_EXCHANGE,
    PROGRESS_QUEUE,
    TASKS_BINDING_PATTERN,
    TASKS_DLQ,
    TASKS_EXCHANGE,
    TASKS_QUEUE,
)

logger = logging.getLogger(__name__)

#: Suffix for the dead-letter exchange that fronts each queue's DLQ.
_DLX_SUFFIX = ".dlx"


class RabbitBroker:
    """An AMQP broker connection with the project's topology already declared."""

    def __init__(self, url: str, *, retry: RetryPolicy | None = None) -> None:
        self._url = url
        self._retry = retry or RetryPolicy(max_attempts=10, base_ms=250, max_ms=5_000)
        self._connection: AbstractRobustConnection | None = None
        self._channel: AbstractRobustChannel | None = None
        self._exchanges: dict[str, AbstractRobustExchange] = {}
        self._queues: dict[str, AbstractQueue] = {}

    # ---------------------------------------------------------------- lifecycle

    async def connect(self) -> None:
        """Connect and declare the topology, retrying while the broker boots.

        ``connect_robust`` handles reconnection *after* a successful first
        connect, re-declaring everything it created. It does not help with the
        first connect, and in a single-command boot the broker is frequently not
        listening yet -- hence the retry loop.
        """
        if self._connection is not None and not self._connection.is_closed:
            return

        last_error: BaseException | None = None
        for attempt in range(1, self._retry.max_attempts + 1):
            try:
                self._connection = await aio_pika.connect_robust(self._url)
                break
            except Exception as exc:
                if not is_transient(exc) and not _looks_like_broker_unavailable(exc):
                    raise
                last_error = exc
                logger.warning(
                    "broker not reachable yet, retrying",
                    extra={"attempt": attempt, "error": str(exc)},
                )
                if attempt == self._retry.max_attempts:
                    raise
                await self._retry.sleep_before_retry(attempt)
        else:  # pragma: no cover - the loop always breaks or raises
            raise RuntimeError("could not connect to the broker") from last_error

        assert self._connection is not None
        channel = await self._connection.channel(publisher_confirms=True)
        self._channel = channel
        await self._declare()
        logger.info("broker connected and topology declared")

    async def close(self) -> None:
        if self._connection is not None and not self._connection.is_closed:
            await self._connection.close()
        self._connection = None
        self._channel = None
        self._exchanges.clear()
        self._queues.clear()

    # ---------------------------------------------------------------- topology

    async def _declare(self) -> None:
        """Declare both flows. Idempotent, so every process can do it on boot."""
        await self._declare_flow(
            exchange=TASKS_EXCHANGE,
            queue=TASKS_QUEUE,
            dlq=TASKS_DLQ,
            binding=TASKS_BINDING_PATTERN,
        )
        await self._declare_flow(
            exchange=PROGRESS_EXCHANGE,
            queue=PROGRESS_QUEUE,
            dlq=PROGRESS_DLQ,
            binding=PROGRESS_BINDING_PATTERN,
        )

    async def _declare_flow(self, *, exchange: str, queue: str, dlq: str, binding: str) -> None:
        channel = self._require_channel()

        main = await channel.declare_exchange(exchange, aio_pika.ExchangeType.TOPIC, durable=True)
        # A fanout dead-letter exchange in front of the DLQ. Fanout because
        # dead-lettering preserves the original routing key, and a topic DLX
        # would then need bindings that mirror every real one.
        dlx = await channel.declare_exchange(
            exchange + _DLX_SUFFIX, aio_pika.ExchangeType.FANOUT, durable=True
        )

        main_queue = await channel.declare_queue(
            queue,
            durable=True,
            arguments={"x-dead-letter-exchange": exchange + _DLX_SUFFIX},
        )
        await main_queue.bind(main, routing_key=binding)

        dead_queue = await channel.declare_queue(dlq, durable=True)
        await dead_queue.bind(dlx)

        self._exchanges[exchange] = main
        self._queues[queue] = main_queue
        self._queues[dlq] = dead_queue

    def _require_channel(self) -> AbstractRobustChannel:
        if self._channel is None:
            raise RuntimeError("broker is not connected; call connect() first")
        return self._channel

    # --------------------------------------------------------------- publishing

    async def publish(self, message: OutboundMessage) -> None:
        """Publish and wait for the broker to confirm it.

        The channel was opened with ``publisher_confirms=True``, so this await
        does not return until RabbitMQ has accepted responsibility for the
        message. Without confirms, a publish is fire-and-forget and the outbox
        relay would mark rows published that the broker never received.

        Messages are persistent, so a broker restart does not lose them.
        """
        exchange = self._exchanges.get(message.exchange)
        if exchange is None:
            raise RuntimeError(f"exchange {message.exchange!r} was not declared")

        await exchange.publish(
            aio_pika.Message(
                body=message.body,
                content_type=message.content_type,
                message_id=str(message.message_id) if message.message_id else None,
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                headers=dict(message.headers),
            ),
            routing_key=message.routing_key,
        )

    # --------------------------------------------------------------- consuming

    async def consume(self, queue: str, handler: MessageHandler, *, prefetch: int) -> None:
        """Start delivering from ``queue``, acking per the handler's verdict."""
        channel = self._require_channel()
        await channel.set_qos(prefetch_count=prefetch)

        target = self._queues.get(queue)
        if target is None:
            raise RuntimeError(f"queue {queue!r} was not declared")

        await target.consume(_deliver(handler))
        logger.info("consuming", extra={"queue": queue, "prefetch": prefetch})

    async def purge(self, queue: str) -> None:
        """Discard everything on a queue. Used by the end-to-end tests only."""
        target = self._queues.get(queue)
        if target is not None:
            await target.purge()

    async def queue_consumers(self, queue: str) -> int:
        """How many consumers are attached to a queue. Used by the e2e tests.

        A second control plane or worker attached to the same queue steals the
        messages a test is waiting for, which shows up as an unexplained
        timeout. The end-to-end suite checks this up front and says so instead.
        """
        connection = self._connection
        if connection is None:
            raise RuntimeError("broker is not connected; call connect() first")
        async with await connection.channel() as channel:
            declared = await channel.declare_queue(queue, durable=True, passive=True)
            return int(declared.declaration_result.consumer_count or 0)

    async def queue_depth(self, queue: str) -> int:
        """Current message count on a queue. Used by the end-to-end tests.

        Opens a throwaway channel rather than reusing the main one. A robust
        channel caches the queues it has declared and hands back the cached
        object, whose declaration result still carries the message count from
        when it was first declared -- which is always zero at boot. A fresh
        channel has no cache, so the passive declare returns a current count.
        """
        connection = self._connection
        if connection is None:
            raise RuntimeError("broker is not connected; call connect() first")
        async with await connection.channel() as channel:
            declared = await channel.declare_queue(queue, durable=True, passive=True)
            return int(declared.declaration_result.message_count or 0)


_RabbitCallback = Callable[[AbstractIncomingMessage], Awaitable[None]]


def _deliver(handler: MessageHandler) -> _RabbitCallback:
    """Adapt a :class:`MessageHandler` to aio-pika's callback signature."""

    async def on_message(message: AbstractIncomingMessage) -> None:
        incoming = IncomingMessage(
            body=message.body,
            message_id=message.message_id,
            redelivered=bool(message.redelivered),
            headers=dict(message.headers or {}),
        )

        try:
            verdict = await handler(incoming)
        except Exception:
            # The last line of defence. A handler that raises must not take the
            # consumer down with it: log it, reject the message so it lands on
            # the dead-letter queue, and carry on with the next delivery.
            logger.exception(
                "handler raised; dead-lettering the message",
                extra={"message_id": message.message_id},
            )
            verdict = Verdict.REJECT

        if verdict is Verdict.ACK:
            await message.ack()
        else:
            # requeue=False is the important half: with requeue=True a message
            # the handler can never process comes straight back and the consumer
            # spins on it forever.
            await message.reject(requeue=False)

    return on_message


def _looks_like_broker_unavailable(error: BaseException) -> bool:
    """Whether a first-connect failure is "not up yet" rather than "misconfigured"."""
    return isinstance(error, aio_pika.exceptions.AMQPConnectionError)
