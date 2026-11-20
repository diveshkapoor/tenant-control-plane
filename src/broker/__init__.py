"""Broker infrastructure, shared by the control plane and the worker.

Layering in this repository runs strictly one way:

    contracts   wire schema and topology names; depends on nothing
        |
    broker      the Broker port and its implementations; depends on contracts
        |
        +-- controlplane   the service: API, repositories, relay, consumer
        +-- worker         the simulator

The control plane and the worker are separate processes that share only these
two bottom layers -- the message schema and an AMQP client. Neither imports the
other, so either could be rewritten in another language without the other
noticing.
"""

from broker.memory import InMemoryBroker
from broker.port import Broker, IncomingMessage, MessageHandler, OutboundMessage, Verdict
from broker.rabbit import RabbitBroker
from broker.retry import TRANSIENT_ERRORS, RetryPolicy, is_transient

__all__ = [
    "TRANSIENT_ERRORS",
    "Broker",
    "InMemoryBroker",
    "IncomingMessage",
    "MessageHandler",
    "OutboundMessage",
    "RabbitBroker",
    "RetryPolicy",
    "Verdict",
    "is_transient",
]
