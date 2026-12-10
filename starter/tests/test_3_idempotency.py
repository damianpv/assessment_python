import threading

import pytest

from gateway.idempotency import IdempotencyConflict, IdempotencyStore


def test_second_call_returns_stored_result_without_running():
    store = IdempotencyStore()
    calls = []

    def fn():
        calls.append(1)
        return {"id": len(calls)}

    assert store.execute("k1", {"q": "x"}, fn) == {"id": 1}
    assert store.execute("k1", {"q": "x"}, fn) == {"id": 1}
    assert len(calls) == 1


def test_different_keys_both_run():
    store = IdempotencyStore()
    assert store.execute("k1", {}, lambda: 1) == 1
    assert store.execute("k2", {}, lambda: 2) == 2


def test_same_key_different_payload_conflicts():
    store = IdempotencyStore()
    store.execute("k1", {"q": "x"}, lambda: 1)
    with pytest.raises(IdempotencyConflict):
        store.execute("k1", {"q": "y"}, lambda: 2)


def test_duplicate_while_first_call_is_running_waits_and_shares_result():
    store = IdempotencyStore()
    started = threading.Event()
    release = threading.Event()
    calls = []

    def slow():
        calls.append(1)
        started.set()
        release.wait(5)
        return "done"

    results = {}
    first = threading.Thread(target=lambda: results.update(a=store.execute("k", {}, slow)))
    first.start()
    assert started.wait(5)

    second = threading.Thread(target=lambda: results.update(b=store.execute("k", {}, slow)))
    second.start()
    second.join(0.2)
    assert second.is_alive(), "the duplicate should wait for the first call"

    release.set()
    first.join(5)
    second.join(5)
    assert results == {"a": "done", "b": "done"}
    assert len(calls) == 1


def test_failure_is_not_stored():
    store = IdempotencyStore()

    def boom():
        raise RuntimeError("tool down")

    with pytest.raises(RuntimeError):
        store.execute("k", {}, boom)
    assert store.execute("k", {}, lambda: "ok") == "ok"
