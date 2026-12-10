import pytest

from gateway.retry import RetriesExhausted, RetryableError, call_with_retry


class Flaky:
    """Fails with the given errors in order, then returns "ok"."""

    def __init__(self, *errors):
        self.errors = list(errors)
        self.calls = 0

    def __call__(self):
        self.calls += 1
        if self.errors:
            raise self.errors.pop(0)
        return "ok"


def test_returns_result_without_retry_on_success():
    sleeps = []
    fn = Flaky()
    assert call_with_retry(fn, max_attempts=3, sleep=sleeps.append) == "ok"
    assert fn.calls == 1
    assert sleeps == []


def test_retries_with_exponential_backoff():
    sleeps = []
    fn = Flaky(RetryableError(), TimeoutError(), ConnectionError())
    result = call_with_retry(fn, max_attempts=5, base_delay=0.1, max_delay=10, sleep=sleeps.append)
    assert result == "ok"
    assert fn.calls == 4
    assert sleeps == pytest.approx([0.1, 0.2, 0.4])


def test_gives_up_after_max_attempts():
    sleeps = []
    fn = Flaky(*[RetryableError("boom")] * 10)
    with pytest.raises(RetriesExhausted) as exc:
        call_with_retry(fn, max_attempts=3, base_delay=0.1, sleep=sleeps.append)
    assert fn.calls == 3
    assert exc.value.attempts == 3
    assert isinstance(exc.value.last_error, RetryableError)


def test_does_not_retry_other_errors():
    sleeps = []
    fn = Flaky(ValueError("bad input"))
    with pytest.raises(ValueError):
        call_with_retry(fn, max_attempts=3, sleep=sleeps.append)
    assert fn.calls == 1
    assert sleeps == []
