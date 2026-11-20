"""Broker topology: the exchange, queue and routing-key names both sides use.

Kept in the shared contract package because a name mismatch between publisher
and consumer is the single most common way a messaging integration silently
does nothing. One definition, imported by both processes.

Layout (RabbitMQ, two independent flows):

    control plane --> [control-plane.tasks]         topic exchange
                        routing key task.deploy|update|destroy
                      --> control-plane.tasks       queue   --> worker
                          dead-letters to           control-plane.tasks.dlq

    worker        --> [control-plane.task-updates]  topic exchange
                        routing key task.progress
                      --> control-plane.task-updates queue  --> control plane
                          dead-letters to           control-plane.task-updates.dlq

Each queue has a dead-letter queue. A message the consumer cannot ever handle
(unparseable, unknown schema version, or still failing after the retry budget)
is parked there instead of being requeued forever or killing the consumer.
"""

from __future__ import annotations

from contracts.messages import TaskType

DLQ_SUFFIX = ".dlq"

# --- outbound: tasks dispatched to workers --------------------------------
TASKS_EXCHANGE = "control-plane.tasks"
TASKS_QUEUE = "control-plane.tasks"
TASKS_DLQ = TASKS_QUEUE + DLQ_SUFFIX
# The worker binds to every task type; the per-type routing key exists so a
# future deployment can route `destroy` to a different pool without a code change.
TASKS_BINDING_PATTERN = "task.*"

# --- inbound: progress reported back by workers ---------------------------
PROGRESS_EXCHANGE = "control-plane.task-updates"
PROGRESS_QUEUE = "control-plane.task-updates"
PROGRESS_DLQ = PROGRESS_QUEUE + DLQ_SUFFIX
PROGRESS_ROUTING_KEY = "task.progress"
PROGRESS_BINDING_PATTERN = "task.progress"


def task_routing_key(task_type: TaskType) -> str:
    """Routing key a dispatched task is published with."""
    return f"task.{task_type.value}"
