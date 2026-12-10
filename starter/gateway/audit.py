"""Stage 4: tamper-evident audit log.

Every record in `self.records` is a dict with these keys:

    seq        1, 2, 3... in the order records were appended
    entry      the dict passed to append()
    prev_hash  the hash of the record before it ("" for the first record)
    hash       the hash of this record

- The hash must cover seq, entry and prev_hash, so changing any of them is
  caught. Use hashlib.sha256. Dict key order must not change the hash.
- verify() walks the chain and returns None if it's intact, or the seq of the
  first record that fails a check.
- It must catch a record edited in place (any field), and a record deleted
  from the middle of the list. For a deleted record, report the seq of the
  record that now sits in its place.
- The tests tamper with `self.records` directly, the way someone with database
  access would. Keep the records there.
- Thread-safe: many threads append at once, and no two records may share a
  seq or a prev_hash.
"""
from __future__ import annotations

import copy
import hashlib
import json
import threading
from typing import Any


def _record_hash(seq: Any, entry: Any, prev_hash: Any) -> str:
    """sha256 over canonical JSON: sorted keys, no whitespace, so key order can't matter."""
    canonical = json.dumps(
        {"seq": seq, "entry": entry, "prev_hash": prev_hash},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class AuditLog:
    def __init__(self) -> None:
        self.records: list[dict[str, Any]] = []
        # The chain head lives here, not in records[-1]: if someone deletes the
        # last record, the next append still links to the true head, so the
        # gap stays visible, and verify() can detect truncation of the tail.
        self._lock = threading.Lock()
        self._last_seq = 0
        self._last_hash = ""

    def append(self, entry: dict[str, Any]) -> dict[str, Any]:
        """Add a record for `entry` to the chain and return the stored record."""
        # Private copy, taken outside the lock: a caller mutating its dict later
        # must not look like tampering.
        entry = copy.deepcopy(entry)
        with self._lock:
            # Reading the head, hashing and appending is one atomic step, so
            # two appends can never share a seq or a prev_hash (no fork).
            seq = self._last_seq + 1
            prev_hash = self._last_hash
            # Raises TypeError for non-JSON entries before any state changes.
            record_hash = _record_hash(seq, entry, prev_hash)
            record = {"seq": seq, "entry": entry, "prev_hash": prev_hash, "hash": record_hash}
            self.records.append(record)
            self._last_seq = seq
            self._last_hash = record_hash
        return record

    def verify(self) -> int | None:
        """Return None if the chain is intact, else the seq of the first bad record."""
        with self._lock:
            # Consistent snapshot: list and head from the same moment, so a
            # concurrent append can't look like truncation.
            records = list(self.records)
            last_seq, last_hash = self._last_seq, self._last_hash

        prev_hash = ""
        for position, record in enumerate(records, start=1):
            # 1. Is the record internally consistent? If not, its own seq field
            #    can't be trusted, so report where it sits. Every record before
            #    it checked out, so that position is its true seq.
            try:
                intact = record["hash"] == _record_hash(
                    record["seq"], record["entry"], record["prev_hash"]
                )
            except (KeyError, TypeError, ValueError):
                intact = False  # malformed record: missing field, not a dict, not JSON
            if not intact:
                return position

            # 2. Does it link to the record before it? An intact record's seq
            #    is covered by its hash, so it is trustworthy: this is how a
            #    deletion reports "the record that now sits in its place".
            if record["prev_hash"] != prev_hash or record["seq"] != position:
                return record["seq"]
            prev_hash = record["hash"]

        # 3. Records missing from the end: the walk was clean but stopped
        #    short of the real head. Report the first missing seq.
        if prev_hash != last_hash or len(records) != last_seq:
            return len(records) + 1
        return None
