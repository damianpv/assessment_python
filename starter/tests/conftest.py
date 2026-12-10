import sys
import threading

import pytest


class FakeClock:
    """A clock the tests move by hand."""

    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture(autouse=True)
def eager_thread_switching():
    """Make the interpreter switch threads very often, so races show up."""
    old = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    yield
    sys.setswitchinterval(old)


def run_at_once(n, fn):
    """Run fn(i) in n threads that all start at the same moment. Return results in order."""
    barrier = threading.Barrier(n + 1)
    go = [False]
    results = [None] * n
    errors = []

    def worker(i):
        barrier.wait()
        while not go[0]:  # spin, so every thread is runnable when we say go
            pass
        try:
            results[i] = fn(i)
        except BaseException as e:  # noqa: BLE001 - surface any error to the test
            errors.append(e)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    barrier.wait()
    go[0] = True
    for t in threads:
        t.join(timeout=10)
    if errors:
        raise errors[0]
    return results
