"""Stage 6: per-tool concurrency cap (a "bulkhead").

The rate limiter caps calls per minute. This caps calls running AT THE SAME
TIME, so one slow tool can't tie up every worker in the gateway.

- call(fn) runs fn() while holding one of `max_concurrent` slots, and returns
  its result (or re-raises its exception).
- If every slot is taken, wait up to `acquire_timeout` seconds for one to free
  up. Still none: raise ToolBusy without running fn(). acquire_timeout=0 means
  don't wait at all.
- A slot is always given back, whatever fn() does. A leaked slot shrinks the
  tool's capacity for good.
- `in_flight` is how many slots are taken right now.
- Thread-safe.
"""
from __future__ import annotations

import threading
from collections.abc import Callable
from typing import TypeVar

T = TypeVar("T")


class ToolBusy(Exception):
    """No free slot within acquire_timeout; the tool was not called."""


class Bulkhead:
    def __init__(self, max_concurrent: int, acquire_timeout: float = 0.0) -> None:
        self.max_concurrent = max_concurrent
        self.acquire_timeout = acquire_timeout
        # BoundedSemaphore raises if released more often than acquired, so a
        # double release is a loud bug instead of silently growing capacity.
        self._slots = threading.BoundedSemaphore(max_concurrent)
        self._count_lock = threading.Lock()
        self._in_flight = 0

    @property
    def in_flight(self) -> int:
        with self._count_lock:
            return self._in_flight

    def call(self, fn: Callable[[], T]) -> T:
        if self.acquire_timeout > 0:
            acquired = self._slots.acquire(timeout=self.acquire_timeout)
        else:
            acquired = self._slots.acquire(blocking=False)
        if not acquired:
            raise ToolBusy(f"all {self.max_concurrent} slots busy")

        with self._count_lock:
            self._in_flight += 1
        try:
            return fn()
        finally:
            # Always give the slot back, whatever fn() did.
            with self._count_lock:
                self._in_flight -= 1
            self._slots.release()
