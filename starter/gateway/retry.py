"""Stage 2: retries with exponential backoff.

call_with_retry(fn, ...) calls fn() and returns its result.

- Retryable errors: RetryableError, TimeoutError, ConnectionError (and their
  subclasses). On one of these, wait, then call fn() again.
- The wait before retry n (n = 1, 2, 3...) is base_delay * 2 ** (n - 1),
  capped at max_delay. No jitter.
- Wait only through `sleep`, never through time.sleep directly.
- Any other exception is raised to the caller straight away, with no retry.
- max_attempts counts every call to fn(), including the first one.
- After max_attempts failed attempts, raise RetriesExhausted. Don't sleep
  after the last attempt.
"""
from __future__ import annotations

import time
from collections.abc import Callable
from typing import TypeVar

T = TypeVar("T")


class RetryableError(Exception):
    """A tool failure worth retrying, such as a 5xx response."""


RETRYABLE: tuple[type[BaseException], ...] = (RetryableError, TimeoutError, ConnectionError)


class RetriesExhausted(Exception):
    def __init__(self, attempts: int, last_error: BaseException) -> None:
        super().__init__(f"gave up after {attempts} attempts: {last_error!r}")
        self.attempts = attempts
        self.last_error = last_error


def call_with_retry(
    fn: Callable[[], T],
    *,
    max_attempts: int = 3,
    base_delay: float = 0.1,
    max_delay: float = 2.0,
    sleep: Callable[[float], None] = time.sleep,
) -> T:
    if max_attempts < 1:
        raise ValueError("max_attempts must be >= 1")

    # Double-and-cap instead of base_delay * 2 ** (n - 1): same values, but the
    # power form raises OverflowError for very large n.
    delay = min(base_delay, max_delay)
    last_error: BaseException | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            return fn()
        except RETRYABLE as e:
            last_error = e  # `e` is unbound when the except block ends
        if attempt < max_attempts:  # never sleep after the last attempt
            sleep(delay)
            delay = min(delay * 2, max_delay)

    assert last_error is not None
    raise RetriesExhausted(max_attempts, last_error) from last_error
