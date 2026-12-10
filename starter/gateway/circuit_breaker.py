"""Stage 5: circuit breaker.

Wraps calls to one tool. When the tool keeps failing, stop calling it for a
while and fail fast instead.

States, as reported by the `state` property:

    "closed"     normal. Every call runs fn().
    "open"       the tool is failing. call() raises CircuitOpen straight away
                 and does not run fn().
    "half_open"  the cooldown has passed. The next call is a probe.

Rules:

- Any exception from fn() is a failure. A success resets the failure count.
- After `failure_threshold` failures in a row, the breaker opens.
- It stays open for `cooldown_seconds` (read time only through `clock`).
  After that, state reports "half_open".
- In half_open, exactly ONE caller runs fn() as a probe. Every other caller
  that arrives while the probe is running gets CircuitOpen.
- Probe succeeds: back to "closed" with the count reset.
  Probe fails: "open" again, with a fresh cooldown.
- call() re-raises fn()'s exception unchanged, and returns its result.
- Thread-safe. Don't run fn() while holding a lock.
"""
from __future__ import annotations

import threading
import time
from collections.abc import Callable
from typing import TypeVar

T = TypeVar("T")


class CircuitOpen(Exception):
    """The breaker is open (or a probe is already running); the tool was not called."""


class CircuitBreaker:
    def __init__(
        self,
        failure_threshold: int = 5,
        cooldown_seconds: float = 30.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.failure_threshold = failure_threshold
        self.cooldown_seconds = cooldown_seconds
        self.clock = clock
        self._lock = threading.Lock()
        self._failures = 0
        self._opened_at: float | None = None  # None means closed
        self._probing = False

    @property
    def state(self) -> str:
        with self._lock:
            if self._opened_at is None:
                return "closed"
            if self.clock() - self._opened_at >= self.cooldown_seconds:
                return "half_open"
            return "open"

    def call(self, fn: Callable[[], T]) -> T:
        # 1. Decide, under the lock, whether this call may run and whether it is the probe.
        with self._lock:
            is_probe = False
            if self._opened_at is not None:
                cooling = self.clock() - self._opened_at < self.cooldown_seconds
                if cooling or self._probing:
                    raise CircuitOpen("circuit open")
                self._probing = True  # we are the one probe
                is_probe = True

        # 2. Run fn() with no lock held.
        try:
            result = fn()
        except BaseException:
            # BaseException: a probe interrupted by Ctrl-C must still clear _probing.
            with self._lock:
                if is_probe:
                    self._probing = False
                    self._opened_at = self.clock()  # reopen with a fresh cooldown
                else:
                    self._failures += 1
                    if self._failures >= self.failure_threshold and self._opened_at is None:
                        self._opened_at = self.clock()
            raise

        # 3. Success resets the count. Only the probe closes an open breaker: a
        #    slow call that started before the breaker opened must not close it.
        with self._lock:
            self._failures = 0
            if is_probe:
                self._probing = False
                self._opened_at = None
        return result
