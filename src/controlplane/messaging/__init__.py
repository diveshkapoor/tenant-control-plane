"""Messaging wiring specific to the control plane.

The broker-agnostic parts live in the shared :mod:`broker` package. These two
components are the control plane's own: one drains the transactional outbox onto
the broker, the other applies inbound progress updates to the database.
"""

from controlplane.messaging.consumer import TaskUpdateConsumer
from controlplane.messaging.relay import OutboxRelay

__all__ = ["OutboxRelay", "TaskUpdateConsumer"]
