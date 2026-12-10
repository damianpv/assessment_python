import pytest

from gateway.audit import AuditLog
from gateway.gateway import Gateway, PermissionDenied, RateLimited
from gateway.idempotency import IdempotencyStore
from gateway.rate_limiter import RateLimiter
from gateway.retry import RetriesExhausted, RetryableError


class CountingTool:
    def __init__(self, fail_times=0):
        self.calls = 0
        self.fail_times = fail_times

    def __call__(self, payload):
        self.calls += 1
        if self.calls <= self.fail_times:
            raise RetryableError("503")
        return {"echo": payload, "n": self.calls}


@pytest.fixture
def setup(clock):
    search = CountingTool()
    flaky = CountingTool(fail_times=100)
    gw = Gateway(
        tools={"search": search, "flaky": flaky, "admin": CountingTool()},
        permissions={"a1": {"search", "flaky"}, "a2": {"search"}},
        rate_limiter=RateLimiter(limit=2, window_seconds=60, clock=clock),
        idempotency=IdempotencyStore(),
        audit=AuditLog(),
        retry_kwargs={"max_attempts": 3, "sleep": lambda s: None},
    )
    return gw, search, flaky


def outcomes(gw):
    return [r["entry"]["outcome"] for r in gw.audit.records]


def test_happy_path_and_replay(setup):
    gw, search, _ = setup
    first = gw.call("a1", "search", {"q": "x"}, "k1")
    again = gw.call("a1", "search", {"q": "x"}, "k1")
    assert first == again
    assert search.calls == 1
    assert outcomes(gw) == ["ok", "replayed"]


def test_permission_denied(setup):
    gw, _, _ = setup
    with pytest.raises(PermissionDenied):
        gw.call("a2", "admin", {}, "k1")
    with pytest.raises(PermissionDenied):
        gw.call("a2", "no-such-tool", {}, "k2")
    assert outcomes(gw) == ["denied", "denied"]


def test_rate_limit_and_replays_do_not_use_budget(setup):
    gw, search, _ = setup
    gw.call("a1", "search", {}, "k1")
    gw.call("a1", "search", {}, "k1")  # replay: free
    gw.call("a1", "search", {}, "k2")
    with pytest.raises(RateLimited):
        gw.call("a1", "search", {}, "k3")
    assert search.calls == 2
    assert outcomes(gw) == ["ok", "replayed", "ok", "rate_limited"]


def test_same_key_from_two_agents_does_not_collide(setup):
    gw, search, _ = setup
    gw.call("a1", "search", {"q": "x"}, "shared")
    gw.call("a2", "search", {"q": "x"}, "shared")
    assert search.calls == 2


def test_failed_after_retries(setup):
    gw, _, flaky = setup
    with pytest.raises(RetriesExhausted):
        gw.call("a1", "flaky", {}, "k1")
    assert flaky.calls == 3
    assert outcomes(gw) == ["failed"]
    assert gw.audit.verify() is None


# ---------- breaker and concurrency cap ----------

def _gw(clock, tools, **kw):
    return Gateway(
        tools=tools,
        permissions={"a1": set(tools)},
        rate_limiter=RateLimiter(limit=1000, window_seconds=60, clock=clock),
        idempotency=IdempotencyStore(),
        audit=AuditLog(),
        retry_kwargs={"max_attempts": 5, "sleep": lambda s: None},
        clock=clock,
        **kw,
    )


def test_retries_stop_when_the_breaker_opens(clock):
    from gateway.circuit_breaker import CircuitOpen

    dead = CountingTool(fail_times=10**6)
    gw = _gw(clock, {"dead": dead}, breaker_threshold=3, breaker_cooldown=30)
    with pytest.raises(CircuitOpen):
        gw.call("a1", "dead", {}, "k1")
    assert dead.calls == 3  # attempts 1-3 trip the breaker; attempt 4 is refused
    with pytest.raises(CircuitOpen):
        gw.call("a1", "dead", {}, "k2")
    assert dead.calls == 3
    assert outcomes(gw) == ["circuit_open", "circuit_open"]


def test_breakers_are_per_tool(clock):
    dead, fine = CountingTool(fail_times=10**6), CountingTool()
    gw = _gw(clock, {"dead": dead, "fine": fine}, breaker_threshold=2)
    with pytest.raises(Exception):
        gw.call("a1", "dead", {}, "k1")
    assert gw.call("a1", "fine", {}, "k2")["n"] == 1


def test_concurrency_cap_per_tool(clock):
    import threading
    import time

    from conftest import run_at_once

    class Slow:
        def __init__(self):
            self.now = self.peak = 0
            self.lock = threading.Lock()

        def __call__(self, payload):
            with self.lock:
                self.now += 1
                self.peak = max(self.peak, self.now)
            time.sleep(0.2)
            with self.lock:
                self.now -= 1
            return {"ok": True}

    slow = Slow()
    gw = _gw(clock, {"slow": slow}, max_concurrent=3, acquire_timeout=0)

    def attempt(i):
        try:
            gw.call("a1", "slow", {"i": i}, f"k{i}")
            return "ok"
        except Exception as e:  # noqa: BLE001
            return type(e).__name__

    results = run_at_once(10, attempt)
    assert slow.peak <= 3
    assert results.count("ok") == 3
    assert results.count("ToolBusy") == 7
    assert sorted(outcomes(gw)) == ["busy"] * 7 + ["ok"] * 3
