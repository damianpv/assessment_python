"""Stage 3: idempotency.

execute(key, payload, fn) runs fn() at most once per key.

- First time a key is seen: run fn() and return its result.
- Same key and an equal payload again: return the stored result without
  running fn() again.
- That also holds while the first call is still running: the duplicate waits
  for it to finish and returns the same result.
- Same key and a different payload: raise IdempotencyConflict. (Payloads are
  JSON-like dicts; two dicts that compare equal are the same payload.)
- If fn() raises: the caller gets that exception, every caller waiting on the
  same key gets it too, and the key is freed so a later call can run fn() again.
- Thread-safe. Don't run fn() while holding a lock that blocks calls for
  *other* keys.
"""
from __future__ import annotations

import copy
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, TypeVar

T = TypeVar("T")


class IdempotencyConflict(Exception):
    """The key was already used with a different payload."""


@dataclass
class _Entry:
    payload: dict[str, Any]  # private deep copy, never mutated after creation
    done: threading.Event = field(default_factory=threading.Event)
    result: Any = None
    error: BaseException | None = None


class IdempotencyStore:
    def __init__(self) -> None:
        # Guards only the key -> entry map. Never held while fn() runs.
        self._lock = threading.Lock()
        self._entries: dict[str, _Entry] = {}

    def execute(self, key: str, payload: dict[str, Any], fn: Callable[[], T]) -> T:
        snapshot = copy.deepcopy(payload)  # copy outside the lock to keep it short
        with self._lock:
            entry = self._entries.get(key)
            owner = entry is None
            if entry is None:
                entry = _Entry(snapshot)
                self._entries[key] = entry

        if not owner:
            # entry.payload is immutable, so comparing outside the lock is safe.
            # A mismatched payload fails fast, even while the first call runs.
            if entry.payload != payload:
                raise IdempotencyConflict(f"key {key!r} was used with a different payload")
            entry.done.wait()
            if entry.error is not None:
                raise entry.error
            return copy.deepcopy(entry.result)  # replays can't corrupt the stored result

        try:
            result = fn()
            # Snapshot inside the try: if copying fails, waiters must still wake.
            stored = copy.deepcopy(result)
        except BaseException as e:  # KeyboardInterrupt etc. must free the key too
            entry.error = e
            with self._lock:
                if self._entries.get(key) is entry:
                    del self._entries[key]  # free the key before waking waiters
            entry.done.set()
            raise

        entry.result = stored  # the owner gets the original object
        entry.done.set()  # writes above happen-before the waiters' wait() returns
        return result
