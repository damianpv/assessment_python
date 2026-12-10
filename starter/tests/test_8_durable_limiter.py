import multiprocessing as mp

from gateway.durable_limiter import SqliteRateLimiter


def test_basic_limit(tmp_path, clock):
    rl = SqliteRateLimiter(str(tmp_path / "rl.db"), limit=2, window_seconds=60, clock=clock)
    assert [rl.allow("a") for _ in range(3)] == [True, True, False]
    assert rl.allow("b") is True
    clock.advance(60)
    assert rl.allow("a") is True


def test_survives_a_restart(tmp_path, clock):
    path = str(tmp_path / "rl.db")
    first = SqliteRateLimiter(path, limit=3, window_seconds=60, clock=clock)
    assert all(first.allow("a") for _ in range(3))
    del first
    second = SqliteRateLimiter(path, limit=3, window_seconds=60, clock=clock)
    assert second.allow("a") is False


def _worker(path, barrier, calls, out):
    try:
        rl = SqliteRateLimiter(path, limit=10, window_seconds=60)
        barrier.wait(30)
        out.put(sum(rl.allow("agent-1:search") for _ in range(calls)))
    except BaseException as e:  # noqa: BLE001 - report it instead of hanging the test
        out.put(f"{type(e).__name__}: {e}")


def test_exact_across_processes(tmp_path):
    path = str(tmp_path / "rl.db")
    SqliteRateLimiter(path, limit=10, window_seconds=60)  # let one process create the schema
    ctx = mp.get_context("spawn")
    barrier = ctx.Barrier(4)
    out = ctx.Queue()
    procs = [ctx.Process(target=_worker, args=(path, barrier, 10, out)) for _ in range(4)]
    for p in procs:
        p.start()
    counts = [out.get(timeout=60) for _ in procs]
    for p in procs:
        p.join(30)
    errors = [c for c in counts if isinstance(c, str)]
    assert not errors, f"a worker process failed: {errors[0]}"
    assert sum(counts) == 10
