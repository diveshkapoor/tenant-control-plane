"""The worker's per-task random decisions.

Seeding is per-task rather than per-process, which is the only way a seeded run
stays reproducible once tasks are worked concurrently. Pure, so it is a unit
test.
"""

from __future__ import annotations

from uuid import UUID, uuid4

import pytest

from broker.memory import InMemoryBroker
from worker.config import WorkerConfig
from worker.simulator import WorkerSimulator

pytestmark = pytest.mark.unit


def simulator(**overrides: object) -> WorkerSimulator:
    defaults: dict[str, object] = {
        "broker_url": "memory://",
        "concurrency": 1,
        "fail_rate": 0.0,
        "min_delay_ms": 100,
        "max_delay_ms": 200,
        "duplicate_rate": 0.0,
        "out_of_order_rate": 0.0,
        "drop_in_progress_rate": 0.0,
        "seed": None,
        "log_level": "WARNING",
        "log_json": False,
    }
    config = WorkerConfig(**{**defaults, **overrides})  # type: ignore[arg-type]
    return WorkerSimulator(InMemoryBroker(), config)


def test_a_seeded_plan_is_reproducible_for_the_same_task() -> None:
    task_id = uuid4()
    first = simulator(seed=42)._plan(task_id)
    second = simulator(seed=42)._plan(task_id)
    assert first == second


def test_a_seeded_plan_is_independent_of_the_order_tasks_arrive_in() -> None:
    """A single shared generator would make this fail under concurrency.

    With one stream, which task draws which number depends on scheduling, so a
    seeded run is not actually reproducible. Seeding from (seed, task_id) means
    a task's verdict depends only on its own id.
    """
    ids = [uuid4() for _ in range(5)]
    worker = simulator(seed=42, fail_rate=0.5)

    forwards = [worker._plan(task_id) for task_id in ids]
    backwards = [worker._plan(task_id) for task_id in reversed(ids)]

    assert forwards == list(reversed(backwards))


def test_different_seeds_give_different_verdicts_somewhere() -> None:
    ids = [uuid4() for _ in range(20)]
    one = [simulator(seed=1, fail_rate=0.5)._plan(i).will_fail for i in ids]
    two = [simulator(seed=2, fail_rate=0.5)._plan(i).will_fail for i in ids]
    assert one != two


@pytest.mark.parametrize("rate", [0.0, 1.0])
def test_the_extreme_rates_are_exact_not_probabilistic(rate: float) -> None:
    """--fail-rate=1 must fail *every* task, so a demo is never a coin toss."""
    worker = simulator(
        fail_rate=rate, duplicate_rate=rate, out_of_order_rate=rate, drop_in_progress_rate=rate
    )
    for _ in range(50):
        plan = worker._plan(uuid4())
        assert plan.will_fail is (rate == 1.0)
        assert plan.duplicate is (rate == 1.0)
        assert plan.out_of_order is (rate == 1.0)
        assert plan.drop_in_progress is (rate == 1.0)


def test_the_delay_stays_within_the_configured_bounds() -> None:
    worker = simulator(min_delay_ms=300, max_delay_ms=700)
    for _ in range(100):
        assert 0.3 <= worker._plan(uuid4()).delay_s <= 0.7


def test_a_zero_delay_range_produces_no_delay() -> None:
    worker = simulator(min_delay_ms=0, max_delay_ms=0)
    assert worker._plan(UUID(int=1)).delay_s == 0.0
