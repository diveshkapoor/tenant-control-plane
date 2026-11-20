"""The broker port.

Deliberately tiny: publish a message, consume a queue. Everything clever --
retry budgets, idempotency, ordering -- lives above this line in code that has
no idea RabbitMQ exists, which is why it can be tested without a broker.

The handler returns a :class:`Verdict` rather than raising to signal intent, so
"this message can never be processed" is an explicit decision in the handler
rather than an exception that happens to escape.
"""

from __future__ import annotations

import enum
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any, Protocol
from uuid import UUID


@dataclass(frozen=True, slots=True)
class OutboundMessage:
    """A message to publish."""

    exchange: str
    routing_key: str
    body: bytes
    #: Carried as the AMQP message id. Set to the event's own id so the broker's
    #: own tooling shows something traceable.
    message_id: UUID | None = None
    content_type: str = "application/json"
    headers: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class IncomingMessage:
    """A message received from a queue."""

    body: bytes
    message_id: str | None = None
    #: True if the broker has delivered this message before. Diagnostic only --
    #: correctness must never depend on it, because a *different* broker node or
    #: a republish can present a duplicate with this flag unset.
    redelivered: bool = False
    headers: dict[str, Any] = field(default_factory=dict)


class Verdict(enum.StrEnum):
    """What the consumer decided about a message."""

    #: Handled, or deliberately ignored. Remove it from the queue.
    ACK = "ack"
    #: Unprocessable, now and forever. Park it on the dead-letter queue; never
    #: requeue, because requeuing a poison message is how a consumer ends up in
    #: a hot loop that looks like an outage.
    REJECT = "reject"


MessageHandler = Callable[[IncomingMessage], Awaitable[Verdict]]


class Broker(Protocol):
    """What the control plane and the worker need from a message broker."""

    async def connect(self) -> None:
        """Establish the connection and declare the topology. Idempotent."""
        ...

    async def publish(self, message: OutboundMessage) -> None:
        """Publish one message, waiting for the broker to confirm it."""
        ...

    async def consume(self, queue: str, handler: MessageHandler, *, prefetch: int) -> None:
        """Start delivering messages from ``queue`` to ``handler``."""
        ...

    async def close(self) -> None:
        """Release the connection."""
        ...
