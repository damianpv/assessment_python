"""Stage 1: sliding-window rate limiter.

At most `limit` allowed calls per key in any window of `window_seconds`.

- Sliding window: a call allowed at time t counts against every check made
  before t + window_seconds, and stops counting at exactly t + window_seconds.
- Denied calls don't count against the limit.
- Keys are independent: one agent hitting its limit doesn't affect another.
- Thread-safe: if 50 threads call allow() for the same key at the same moment
  with limit=10, exactly 10 get True.
- Read the time only through `clock`, never through the `time` module directly.
"""
from __future__ import annotations

import threading
import time
from collections import deque
from collections.abc import Callable


class RateLimiter:
    def __init__(
        self,
        limit: int,
        window_seconds: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if limit < 0:
            raise ValueError("limit must be >= 0")
        if window_seconds <= 0:
            raise ValueError("window_seconds must be > 0")
        self.limit = limit
        self.window_seconds = window_seconds
        self.clock = clock
        # key -> timestamps of *allowed* calls, oldest first. One lock for all
        # keys: the critical section is tiny (amortized O(1)), so striping or
        # per-key locks would add complexity without a measurable win.
        self._lock = threading.Lock()
        self._calls: dict[str, deque[float]] = {}
        self._last_sweep: float | None = None

    def allow(self, key: str) -> bool:
        """Return True and record the call if `key` is under its limit, else False."""
        with self._lock:
            # Read the clock under the lock: timestamps are then appended in
            # clock order, so each deque stays sorted and eviction from the
            # left is correct. Read outside, two threads could append out of
            # order.
            now = self.clock()
            self._maybe_sweep(now)

            calls = self._calls.get(key)
            if calls is None:
                calls = self._calls[key] = deque()
            self._evict(calls, now)

            if len(calls) >= self.limit:
                return False  # denied calls are never recorded
            calls.append(now)
            return True

    def _evict(self, calls: deque[float], now: float) -> None:
        # A call at t stops counting at exactly t + window. Written as
        # `t + window <= now`, the same form as the spec, to avoid rounding
        # differences from `t <= now - window`.
        window = self.window_seconds
        while calls and calls[0] + window <= now:
            calls.popleft()

    def _maybe_sweep(self, now: float) -> None:
        # Keys only get evicted when they are called, so idle keys would pile
        # up forever. At most once per window, drop every key with no live
        # calls: memory stays bounded by the keys active in roughly the last
        # two windows, and the O(keys) cost is paid once per window.
        if self._last_sweep is None:
            self._last_sweep = now
            return
        if now - self._last_sweep < self.window_seconds:
            return
        self._last_sweep = now
        for key in list(self._calls):
            calls = self._calls[key]
            self._evict(calls, now)
            if not calls:
                del self._calls[key]
