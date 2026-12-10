import threading

import pytest
from conftest import run_at_once

from gateway.circuit_breaker import CircuitBreaker, CircuitOpen


def fail():
    raise ConnectionError("down")


def trip(cb, n):
    for _ in range(n):
        with pytest.raises(ConnectionError):
            cb.call(fail)


def test_opens_after_threshold_and_fails_fast(clock):
    cb = CircuitBreaker(failure_threshold=3, cooldown_seconds=10, clock=clock)
    trip(cb, 3)
    assert cb.state == "open"
    calls = []
    with pytest.raises(CircuitOpen):
        cb.call(lambda: calls.append(1))
    assert calls == []


def test_success_resets_the_count(clock):
    cb = CircuitBreaker(failure_threshold=3, cooldown_seconds=10, clock=clock)
    trip(cb, 2)
    assert cb.call(lambda: "ok") == "ok"
    trip(cb, 2)
    assert cb.state == "closed"


def test_half_open_probe_success_closes(clock):
    cb = CircuitBreaker(failure_threshold=2, cooldown_seconds=10, clock=clock)
    trip(cb, 2)
    clock.advance(10)
    assert cb.state == "half_open"
    assert cb.call(lambda: "ok") == "ok"
    assert cb.state == "closed"


def test_half_open_probe_failure_reopens_with_fresh_cooldown(clock):
    cb = CircuitBreaker(failure_threshold=2, cooldown_seconds=10, clock=clock)
    trip(cb, 2)
    clock.advance(10)
    trip(cb, 1)
    assert cb.state == "open"
    clock.advance(9)
    assert cb.state == "open"
    clock.advance(1)
    assert cb.state == "half_open"


def test_only_one_probe_at_a_time(clock):
    cb = CircuitBreaker(failure_threshold=1, cooldown_seconds=10, clock=clock)
    trip(cb, 1)
    clock.advance(10)
    release = threading.Event()
    calls = []

    def probe():
        calls.append(1)
        release.wait(5)
        return "ok"

    def attempt(i):
        try:
            return cb.call(probe)
        except CircuitOpen:
            return "rejected"

    t = threading.Timer(0.3, release.set)
    t.start()
    results = run_at_once(20, attempt)
    assert len(calls) == 1
    assert results.count("ok") == 1
    assert results.count("rejected") == 19
    assert cb.state == "closed"
