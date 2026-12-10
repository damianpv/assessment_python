import threading
import time

import pytest
from conftest import run_at_once

from gateway.bulkhead import Bulkhead, ToolBusy


class PeakTracker:
    """A fake slow tool that records the most calls it ever saw at once."""

    def __init__(self, delay=0.05):
        self.delay = delay
        self.now = 0
        self.peak = 0
        self.lock = threading.Lock()

    def __call__(self):
        with self.lock:
            self.now += 1
            self.peak = max(self.peak, self.now)
        time.sleep(self.delay)
        with self.lock:
            self.now -= 1
        return "ok"


def test_never_more_than_the_cap_at_once():
    bh = Bulkhead(max_concurrent=5, acquire_timeout=5)
    tool = PeakTracker()
    results = run_at_once(20, lambda i: bh.call(tool))
    assert results == ["ok"] * 20
    assert tool.peak == 5
    assert bh.in_flight == 0


def test_full_and_no_wait_raises_tool_busy():
    bh = Bulkhead(max_concurrent=2, acquire_timeout=0)
    tool = PeakTracker(delay=0.3)

    def attempt(i):
        try:
            return bh.call(tool)
        except ToolBusy:
            return "busy"

    results = run_at_once(6, attempt)
    assert results.count("ok") == 2
    assert results.count("busy") == 4


def test_slot_is_released_when_fn_raises():
    bh = Bulkhead(max_concurrent=1)

    def boom():
        raise RuntimeError("tool crashed")

    for _ in range(3):
        with pytest.raises(RuntimeError):
            bh.call(boom)
    assert bh.in_flight == 0
    assert bh.call(lambda: "still works") == "still works"
