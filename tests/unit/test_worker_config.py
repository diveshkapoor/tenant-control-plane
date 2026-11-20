"""Worker configuration: CLI arguments, environment fallbacks, validation.

Entirely pure, so it belongs in the unit suite. These knobs are how a reviewer
reproduces a failure scenario, which makes "the flag is read from the right
place" worth asserting rather than assuming.
"""

from __future__ import annotations

import pytest

from worker.config import WorkerConfig, parse_args

pytestmark = pytest.mark.unit


@pytest.fixture(autouse=True)
def _clear_worker_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Start from a clean environment so the host's settings cannot leak in."""
    for name in list(__import__("os").environ):
        if name.startswith("WORKER_"):
            monkeypatch.delenv(name, raising=False)


# ---------------------------------------------------------------------------
# Defaults
# ---------------------------------------------------------------------------


def test_defaults_describe_a_well_behaved_worker() -> None:
    """Out of the box: nothing fails, nothing is duplicated, nothing reorders."""
    config = parse_args([])

    assert config.fail_rate == 0.0
    assert config.duplicate_rate == 0.0
    assert config.out_of_order_rate == 0.0
    assert config.drop_in_progress_rate == 0.0
    assert config.min_delay_ms <= config.max_delay_ms
    assert config.concurrency >= 1
    assert config.seed is None


# ---------------------------------------------------------------------------
# Command-line arguments
# ---------------------------------------------------------------------------


def test_arguments_override_defaults() -> None:
    config = parse_args(
        [
            "--fail-rate=0.25",
            "--min-delay-ms=10",
            "--max-delay-ms=20",
            "--concurrency=4",
            "--duplicate-rate=1",
            "--out-of-order-rate=0.5",
            "--drop-in-progress-rate=0.1",
            "--seed=42",
            "--broker-url=amqp://user:pass@broker:5672/",
        ]
    )

    assert config.fail_rate == 0.25
    assert config.min_delay_ms == 10
    assert config.max_delay_ms == 20
    assert config.concurrency == 4
    assert config.duplicate_rate == 1.0
    assert config.out_of_order_rate == 0.5
    assert config.drop_in_progress_rate == 0.1
    assert config.seed == 42
    assert config.broker_url == "amqp://user:pass@broker:5672/"


def test_log_json_can_be_turned_off_explicitly() -> None:
    assert parse_args([]).log_json is True
    assert parse_args(["--no-log-json"]).log_json is False
    assert parse_args(["--log-json"]).log_json is True


# ---------------------------------------------------------------------------
# Environment fallbacks
# ---------------------------------------------------------------------------


def test_every_knob_can_be_set_from_the_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """docker-compose sets these; the CLI and the env must agree on meaning."""
    monkeypatch.setenv("WORKER_BROKER_URL", "amqp://env-host:5672/")
    monkeypatch.setenv("WORKER_FAIL_RATE", "0.5")
    monkeypatch.setenv("WORKER_MIN_DELAY_MS", "11")
    monkeypatch.setenv("WORKER_MAX_DELAY_MS", "22")
    monkeypatch.setenv("WORKER_CONCURRENCY", "3")
    monkeypatch.setenv("WORKER_DUPLICATE_RATE", "0.75")
    monkeypatch.setenv("WORKER_OUT_OF_ORDER_RATE", "0.25")
    monkeypatch.setenv("WORKER_DROP_IN_PROGRESS_RATE", "0.125")
    monkeypatch.setenv("WORKER_SEED", "7")
    monkeypatch.setenv("WORKER_LOG_JSON", "false")
    monkeypatch.setenv("WORKER_LOG_LEVEL", "DEBUG")

    config = parse_args([])

    assert config.broker_url == "amqp://env-host:5672/"
    assert config.fail_rate == 0.5
    assert config.min_delay_ms == 11
    assert config.max_delay_ms == 22
    assert config.concurrency == 3
    assert config.duplicate_rate == 0.75
    assert config.out_of_order_rate == 0.25
    assert config.drop_in_progress_rate == 0.125
    assert config.seed == 7
    assert config.log_json is False
    assert config.log_level == "DEBUG"


def test_an_argument_beats_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("WORKER_FAIL_RATE", "0.5")
    assert parse_args(["--fail-rate=1"]).fail_rate == 1.0


@pytest.mark.parametrize("value", ["", "   "])
def test_a_blank_environment_variable_falls_back_to_the_default(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    """Compose writes an empty string for an unset variable; that is not a zero."""
    monkeypatch.setenv("WORKER_BROKER_URL", value)
    monkeypatch.setenv("WORKER_SEED", "")
    config = parse_args([])
    assert config.broker_url.startswith("amqp://")
    assert config.seed is None


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("1", True),
        ("true", True),
        ("TRUE", True),
        ("yes", True),
        ("on", True),
        ("0", False),
        ("false", False),
        ("no", False),
        ("anything else", False),
    ],
)
def test_boolean_environment_parsing(
    monkeypatch: pytest.MonkeyPatch, raw: str, expected: bool
) -> None:
    monkeypatch.setenv("WORKER_LOG_JSON", raw)
    assert parse_args([]).log_json is expected


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "flag",
    ["--fail-rate", "--duplicate-rate", "--out-of-order-rate", "--drop-in-progress-rate"],
)
@pytest.mark.parametrize("value", ["-0.1", "1.1", "2", "100"])
def test_probabilities_outside_zero_to_one_are_refused(flag: str, value: str) -> None:
    """Refused at startup, rather than silently clamped and quietly wrong."""
    with pytest.raises(SystemExit):
        parse_args([f"{flag}={value}"])


def test_a_non_numeric_rate_is_refused() -> None:
    with pytest.raises(SystemExit):
        parse_args(["--fail-rate=soon"])


def test_an_inverted_delay_range_is_refused() -> None:
    with pytest.raises(ValueError, match="min-delay-ms"):
        parse_args(["--min-delay-ms=5000", "--max-delay-ms=100"])


def test_an_equal_delay_range_is_allowed() -> None:
    """Zero jitter is a legitimate configuration, and the tests rely on it."""
    config = parse_args(["--min-delay-ms=0", "--max-delay-ms=0"])
    config.validate()
    assert config.min_delay_ms == config.max_delay_ms == 0


def test_the_config_is_immutable_once_built() -> None:
    """Behaviour is fixed at process start; there is no runtime control channel."""
    config = parse_args([])
    with pytest.raises((AttributeError, TypeError)):
        config.fail_rate = 1.0  # type: ignore[misc]


def test_the_config_is_constructible_directly_for_tests() -> None:
    config = WorkerConfig(
        broker_url="memory://",
        concurrency=1,
        fail_rate=0.0,
        min_delay_ms=0,
        max_delay_ms=0,
        duplicate_rate=0.0,
        out_of_order_rate=0.0,
        drop_in_progress_rate=0.0,
        seed=1,
        log_level="WARNING",
        log_json=False,
    )
    config.validate()
    assert config.seed == 1
