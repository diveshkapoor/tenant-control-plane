"""AMQP topic matching in the in-memory broker.

A binding that matches nothing is a silent failure -- messages simply vanish --
so the matcher the tests rely on is itself tested against the project's real
patterns.
"""

from __future__ import annotations

import pytest

from broker.memory import topic_matches
from contracts import (
    PROGRESS_BINDING_PATTERN,
    PROGRESS_ROUTING_KEY,
    TASKS_BINDING_PATTERN,
    TaskType,
    task_routing_key,
)

pytestmark = pytest.mark.unit


@pytest.mark.parametrize("task_type", list(TaskType))
def test_the_worker_binding_matches_every_task_type(task_type: TaskType) -> None:
    assert topic_matches(TASKS_BINDING_PATTERN, task_routing_key(task_type))


def test_the_progress_binding_matches_the_progress_routing_key() -> None:
    assert topic_matches(PROGRESS_BINDING_PATTERN, PROGRESS_ROUTING_KEY)


def test_the_two_flows_do_not_cross() -> None:
    """A dispatched task must never land on the progress queue, or vice versa."""
    assert not topic_matches(PROGRESS_BINDING_PATTERN, task_routing_key(TaskType.DEPLOY))


@pytest.mark.parametrize(
    ("pattern", "key", "expected"),
    [
        ("task.*", "task.deploy", True),
        ("task.*", "task", False),
        ("task.*", "task.deploy.extra", False),  # '*' is exactly one word
        ("task.#", "task", True),  # '#' matches zero words
        ("task.#", "task.deploy.extra", True),
        ("#", "anything.at.all", True),
        ("a.*.c", "a.b.c", True),
        ("a.*.c", "a.c", False),
        ("exact", "exact", True),
        ("exact", "different", False),
    ],
)
def test_topic_matching_rules(pattern: str, key: str, expected: bool) -> None:
    assert topic_matches(pattern, key) is expected
