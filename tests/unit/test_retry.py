"""The retry policy's backoff curve and its notion of a transient failure."""

from __future__ import annotations

import asyncpg
import pytest

from broker.retry import RetryPolicy, is_transient

pytestmark = pytest.mark.unit


def test_backoff_doubles_until_it_hits_the_cap() -> None:
    policy = RetryPolicy(base_ms=100, max_ms=1_000, jitter=0.0)
    delays = [policy.delay_for(attempt) for attempt in range(1, 7)]
    assert delays == [0.1, 0.2, 0.4, 0.8, 1.0, 1.0]


def test_backoff_never_exceeds_the_cap_however_many_attempts() -> None:
    policy = RetryPolicy(base_ms=100, max_ms=5_000, jitter=0.0)
    assert policy.delay_for(50) == 5.0


def test_jitter_only_ever_shortens_the_wait() -> None:
    """Jitter spreads retries out; it must not push one past the configured cap."""
    policy = RetryPolicy(base_ms=100, max_ms=1_000, jitter=0.2)
    for attempt in range(1, 10):
        no_jitter = RetryPolicy(base_ms=100, max_ms=1_000, jitter=0.0).delay_for(attempt)
        assert policy.delay_for(attempt, rand=lambda: 0.0) == pytest.approx(no_jitter)
        assert policy.delay_for(attempt, rand=lambda: 1.0) == pytest.approx(no_jitter * 0.8)


def test_jitter_stays_inside_its_band_for_any_draw() -> None:
    policy = RetryPolicy(base_ms=200, max_ms=10_000, jitter=0.25)
    for draw in (0.0, 0.1, 0.5, 0.9, 1.0):
        delay = policy.delay_for(3, rand=lambda d=draw: d)
        assert 0.6 <= delay <= 0.8  # 800ms, minus up to 25%


def test_attempts_are_one_based() -> None:
    with pytest.raises(ValueError, match="1-based"):
        RetryPolicy().delay_for(0)


@pytest.mark.parametrize(
    "error",
    [
        asyncpg.PostgresConnectionError("connection reset"),
        asyncpg.TooManyConnectionsError("too many clients"),
        ConnectionError("broker went away"),
        TimeoutError(),
        OSError("network unreachable"),
    ],
)
def test_infrastructure_failures_are_retried(error: BaseException) -> None:
    assert is_transient(error)


@pytest.mark.parametrize(
    "error",
    [
        ValueError("not a uuid"),
        KeyError("missing"),
        TypeError("wrong type"),
        asyncpg.UniqueViolationError("duplicate key"),
    ],
)
def test_bugs_and_constraint_violations_are_not_retried(error: BaseException) -> None:
    """Retrying a malformed payload or a logic error only delays the diagnosis."""
    assert not is_transient(error)
