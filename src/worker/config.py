"""Worker configuration: CLI arguments, each with an environment-variable default.

Everything that changes the worker's behaviour is set once at process start, as
the requirements ask. There is no runtime control channel and no way to flip a
fault mode on a running worker -- you restart it with different arguments. That
makes a reproduction a single shell command somebody can paste.

Each flag reads its default from ``WORKER_*``, so the same knobs work from
``docker-compose.yml`` and from an interactive shell.
"""

from __future__ import annotations

import argparse
import os
from dataclasses import dataclass


def _env(name: str) -> str | None:
    """An environment variable's value, or ``None`` if it is absent or blank.

    Blank matters: ``docker compose`` passes an unset variable through as an
    empty string, so ``WORKER_SEED=`` has to mean "not set" rather than an
    invalid integer. Whitespace is stripped for the same reason -- a value that
    arrived from a YAML line with trailing spaces is not a value.
    """
    raw = os.environ.get(name)
    if raw is None:
        return None
    stripped = raw.strip()
    return stripped or None


def _env_str(name: str, default: str) -> str:
    return _env(name) or default


def _env_float(name: str, default: float) -> float:
    raw = _env(name)
    return default if raw is None else float(raw)


def _env_int(name: str, default: int) -> int:
    raw = _env(name)
    return default if raw is None else int(raw)


def _env_bool(name: str, default: bool) -> bool:
    raw = _env(name)
    return default if raw is None else raw.lower() in {"1", "true", "yes", "on"}


def _rate(value: str) -> float:
    """A probability. Rejected at parse time rather than silently clamped."""
    number = float(value)
    if not 0.0 <= number <= 1.0:
        raise argparse.ArgumentTypeError(f"must be between 0 and 1, got {number}")
    return number


@dataclass(frozen=True, slots=True)
class WorkerConfig:
    broker_url: str
    concurrency: int
    fail_rate: float
    min_delay_ms: int
    max_delay_ms: int
    duplicate_rate: float
    out_of_order_rate: float
    drop_in_progress_rate: float
    seed: int | None
    log_level: str
    log_json: bool

    def validate(self) -> None:
        if self.min_delay_ms > self.max_delay_ms:
            raise ValueError(
                f"--min-delay-ms ({self.min_delay_ms}) must not exceed "
                f"--max-delay-ms ({self.max_delay_ms})"
            )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="worker-simulator",
        description=(
            "Simulates provisioning work. Consumes tasks published by the control "
            "plane and reports progress back over the broker."
        ),
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
        epilog=(
            "Examples:\n"
            "  worker-simulator                           normal operation\n"
            "  worker-simulator --fail-rate=1             every task fails\n"
            "  worker-simulator --duplicate-rate=1        publish every update twice\n"
            "  worker-simulator --out-of-order-rate=1     report done before in_progress\n"
            "  worker-simulator --min-delay-ms=5000 --max-delay-ms=8000   slow provisioning\n"
        ),
    )

    parser.add_argument(
        "--broker-url",
        default=_env_str("WORKER_BROKER_URL", "amqp://guest:guest@localhost:5672/"),
        help="AMQP URL of the broker. [env: WORKER_BROKER_URL]",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=_env_int("WORKER_CONCURRENCY", 8),
        help="How many tasks to work on at once (the broker prefetch). [env: WORKER_CONCURRENCY]",
    )

    behaviour = parser.add_argument_group("outcome and timing")
    behaviour.add_argument(
        "--fail-rate",
        type=_rate,
        default=_env_float("WORKER_FAIL_RATE", 0.0),
        help="Probability 0..1 that a task fails rather than succeeds. [env: WORKER_FAIL_RATE]",
    )
    behaviour.add_argument(
        "--min-delay-ms",
        type=int,
        default=_env_int("WORKER_MIN_DELAY_MS", 250),
        help="Lower bound on simulated provisioning time. [env: WORKER_MIN_DELAY_MS]",
    )
    behaviour.add_argument(
        "--max-delay-ms",
        type=int,
        default=_env_int("WORKER_MAX_DELAY_MS", 1500),
        help="Upper bound on simulated provisioning time. [env: WORKER_MAX_DELAY_MS]",
    )

    faults = parser.add_argument_group(
        "delivery fault injection",
        description=(
            "These make the worker misbehave in the ways a real at-least-once "
            "broker eventually will, so the control plane's idempotency and "
            "order-tolerance can be demonstrated rather than asserted."
        ),
    )
    faults.add_argument(
        "--duplicate-rate",
        type=_rate,
        default=_env_float("WORKER_DUPLICATE_RATE", 0.0),
        help="Probability of publishing each progress update twice. [env: WORKER_DUPLICATE_RATE]",
    )
    faults.add_argument(
        "--out-of-order-rate",
        type=_rate,
        default=_env_float("WORKER_OUT_OF_ORDER_RATE", 0.0),
        help=(
            "Probability of publishing the terminal update before in_progress, "
            "so a stale update arrives after a terminal one. [env: WORKER_OUT_OF_ORDER_RATE]"
        ),
    )
    faults.add_argument(
        "--drop-in-progress-rate",
        type=_rate,
        default=_env_float("WORKER_DROP_IN_PROGRESS_RATE", 0.0),
        help=(
            "Probability of never publishing in_progress at all, so the control "
            "plane sees a task jump straight to done. [env: WORKER_DROP_IN_PROGRESS_RATE]"
        ),
    )

    parser.add_argument(
        "--seed",
        type=int,
        default=(_env_int("WORKER_SEED", 0) or None),
        help="Seed the random choices so a run is reproducible. [env: WORKER_SEED]",
    )
    parser.add_argument(
        "--log-level",
        default=_env_str("WORKER_LOG_LEVEL", "INFO"),
        help="[env: WORKER_LOG_LEVEL]",
    )
    parser.add_argument(
        "--log-json",
        action=argparse.BooleanOptionalAction,
        default=_env_bool("WORKER_LOG_JSON", True),
        help="Emit JSON logs. [env: WORKER_LOG_JSON]",
    )
    return parser


def parse_args(argv: list[str] | None = None) -> WorkerConfig:
    args = build_parser().parse_args(argv)
    config = WorkerConfig(
        broker_url=args.broker_url,
        concurrency=args.concurrency,
        fail_rate=args.fail_rate,
        min_delay_ms=args.min_delay_ms,
        max_delay_ms=args.max_delay_ms,
        duplicate_rate=args.duplicate_rate,
        out_of_order_rate=args.out_of_order_rate,
        drop_in_progress_rate=args.drop_in_progress_rate,
        seed=args.seed,
        log_level=args.log_level,
        log_json=args.log_json,
    )
    config.validate()
    return config
