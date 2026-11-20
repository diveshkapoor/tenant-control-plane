"""Retry policy for transient failures.

Separated out as a pure, synchronous object so the backoff curve can be unit
tested without sleeping and without a broker. The consumer and the broker
connector both use it.
"""

from __future__ import annotations

import asyncio
import random
from collections.abc import Callable
from dataclasses import dataclass

import asyncpg

#: Failures worth retrying: the dependency is briefly unavailable or the write
#: lost a race, and the same message will probably succeed shortly.
#:
#: Everything else -- a bad payload, a programming error -- is not retried,
#: because retrying it just delays the moment someone notices.
TRANSIENT_ERRORS: tuple[type[BaseException], ...] = (
    asyncpg.PostgresConnectionError,
    asyncpg.TooManyConnectionsError,
    asyncpg.DeadlockDetectedError,
    asyncpg.SerializationError,
    ConnectionError,
    TimeoutError,
    OSError,
)


def is_transient(error: BaseException) -> bool:
    return isinstance(error, TRANSIENT_ERRORS)


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Truncated exponential backoff with full jitter.

    ``delay_for`` is deterministic when handed a fixed ``rand``, which is how it
    is tested. Jitter matters in production: without it every consumer that
    failed on the same broker blip retries at the same instant and recreates the
    blip.
    """

    max_attempts: int = 5
    base_ms: int = 100
    max_ms: int = 5_000
    jitter: float = 0.2

    def delay_for(self, attempt: int, rand: Callable[[], float] | None = None) -> float:
        """Seconds to wait before attempt ``attempt + 1``. ``attempt`` is 1-based."""
        if attempt < 1:
            raise ValueError("attempt is 1-based")
        # A left shift rather than 2 ** n: mypy types int ** int as Any, because
        # pow() can return a complex number, and this function promises a float.
        exponential: int = self.base_ms * (1 << (attempt - 1))
        capped: int = min(exponential, self.max_ms)
        if self.jitter <= 0:
            return capped / 1000
        draw = rand() if rand is not None else random.random()  # noqa: S311  jitter, not crypto
        # Full-jitter-style spread: between (1 - jitter) and 1.0 of the cap.
        factor = 1.0 - self.jitter * draw
        return capped * factor / 1000

    async def sleep_before_retry(self, attempt: int) -> None:
        await asyncio.sleep(self.delay_for(attempt))
