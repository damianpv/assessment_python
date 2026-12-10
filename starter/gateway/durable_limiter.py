"""Stage 8: a rate limiter that survives restarts and works across processes.

Stage 1 keeps its state in memory. Restart the gateway and every agent gets a
fresh budget; run four gateway processes and each one has its own limit. This
stage fixes both, using SQLite (the `sqlite3` module in the standard library)
as shared storage.

Same rules as stage 1 (sliding window, denied calls don't count, keys are
independent), plus:

- Several processes, each with its own SqliteRateLimiter on the same file,
  together allow at most `limit` calls per key per window. Exactly, not
  roughly: 4 processes x 10 calls at once with limit=10 gives exactly 10 True.
- A new SqliteRateLimiter on an existing file remembers earlier calls.
- Old rows don't pile up forever.
- `clock` defaults to wall-clock time, because a monotonic clock isn't shared
  between processes.

Hint: SQLite allows one writer at a time. Think about which statements have to
happen inside one transaction, and what kind of transaction.
"""
from __future__ import annotations

import sqlite3
import time
from collections.abc import Callable

_SCHEMA = """
CREATE TABLE IF NOT EXISTS calls (key TEXT NOT NULL, ts REAL NOT NULL);
CREATE INDEX IF NOT EXISTS calls_key_ts ON calls (key, ts);
CREATE INDEX IF NOT EXISTS calls_ts ON calls (ts);
"""


class SqliteRateLimiter:
    def __init__(
        self,
        path: str,
        limit: int,
        window_seconds: float,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.path = path
        self.limit = limit
        self.window_seconds = window_seconds
        self.clock = clock
        conn = self._connect()
        try:
            conn.executescript(_SCHEMA)
        finally:
            conn.close()

    def _connect(self) -> sqlite3.Connection:
        # A connection per call: sqlite3 connections shouldn't be shared across
        # threads, and opening a local file is cheap. isolation_level=None
        # turns off the module's implicit transactions, so BEGIN/COMMIT below
        # are exactly what runs. timeout: wait for another writer, don't fail.
        return sqlite3.connect(self.path, timeout=30, isolation_level=None)

    def allow(self, key: str) -> bool:
        conn = self._connect()
        try:
            # IMMEDIATE takes the write lock now, before we read. With a plain
            # (deferred) BEGIN, two processes could both count 9 and both
            # insert. With IMMEDIATE, delete + count + insert run one process
            # at a time.
            conn.execute("BEGIN IMMEDIATE")
            try:
                now = self.clock()  # read under the lock, like stage 1
                # Old rows for every key go away here, so the table stays small.
                conn.execute("DELETE FROM calls WHERE ts <= ?", (now - self.window_seconds,))
                (count,) = conn.execute(
                    "SELECT COUNT(*) FROM calls WHERE key = ?", (key,)
                ).fetchone()
                allowed = count < self.limit
                if allowed:
                    conn.execute("INSERT INTO calls (key, ts) VALUES (?, ?)", (key, now))
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
            return allowed
        finally:
            conn.close()
