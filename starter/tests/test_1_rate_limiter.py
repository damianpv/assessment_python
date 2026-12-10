from conftest import run_at_once

from gateway.rate_limiter import RateLimiter


def test_allows_up_to_the_limit_then_denies(clock):
    rl = RateLimiter(limit=3, window_seconds=60, clock=clock)
    assert [rl.allow("a") for _ in range(5)] == [True, True, True, False, False]


def test_keys_are_independent(clock):
    rl = RateLimiter(limit=1, window_seconds=60, clock=clock)
    assert rl.allow("a") is True
    assert rl.allow("b") is True
    assert rl.allow("a") is False


def test_window_slides(clock):
    rl = RateLimiter(limit=2, window_seconds=60, clock=clock)
    assert rl.allow("a")          # t=0
    clock.advance(30)
    assert rl.allow("a")          # t=30
    assert not rl.allow("a")      # full
    clock.advance(30)             # t=60: the call from t=0 stops counting
    assert rl.allow("a")
    assert not rl.allow("a")


def test_fifty_threads_at_once_exactly_ten_allowed(clock):
    # Races are rare per run, so we try many times.
    for trial in range(50):
        rl = RateLimiter(limit=10, window_seconds=60, clock=clock)
        results = run_at_once(50, lambda i: rl.allow("agent-1:search"))
        assert results.count(True) == 10, f"trial {trial}: {results.count(True)} allowed"
