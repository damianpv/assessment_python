# Agent Tool Gateway: senior coding round

AI agents call tools: look up a customer, create a ticket, search documents. A **gateway** sits between the agents and the tools. Every tool call goes through it first. It has to stay correct when many calls arrive at once, when tools fail or hang, and when someone tampers with its records.

**There's about two hours of work here and you have 30 minutes of coding time.** That's on purpose. Nobody is expected to finish. We want to see how far you get, how you choose what to do, and whether what you ship is correct and yours.

We're looking at how you write Python, how you reason about concurrency and failure, how you direct and check an AI tool, and how you talk through trade-offs.

## Schedule

| Time | What happens |
|---|---|
| 0:00–0:05 | Intro. You share your screen and run the tests once. |
| 0:05–0:10 | Read this file. Skim the docstrings. Ask questions. Tell us your plan. |
| 0:10–0:40 | Code, with AI if you like. Talk out loud as you go. |
| 0:40–0:50 | **Live change, AI off.** We ask for one small change to your code. |
| 0:50–1:00 | We talk through your code and a few what-ifs. |

## Rules

- Python 3.11 or later. Standard library only, plus `pytest`.
- **Use AI as much as you like until 0:40**: Claude Code, Copilot, ChatGPT, anything. We expect you to.
- **You own whether the code is correct**, not the AI. Read what it writes. A passing test isn't always proof, especially for thread safety.
- When you catch the AI getting something wrong, say so out loud. We'll ask about it at the end.
- Understand everything you keep.
- Think out loud. We care about your reasoning as much as the code.
- Ask us anything. Where the spec is vague, pick something, say it out loud, and move on.
- Stages 1–4 first. After that, pick your own order and tell us why.
- You can add tests. You can't change the tests we gave you.

## Setup

```bash
cd starter
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
pytest
```

Every test fails with `NotImplementedError` at the start. That's expected.

Run one stage at a time with `pytest tests/test_1_rate_limiter.py`.

## The stages

| # | File | What | Points |
|---|---|---|---|
| 1 | `gateway/rate_limiter.py` | Sliding-window rate limiter | 10 |
| 2 | `gateway/retry.py` | Retries with exponential backoff | 10 |
| 3 | `gateway/idempotency.py` | Never run the same call twice | 15 |
| 4 | `gateway/audit.py` | Tamper-evident audit log | 10 |
| 5 | `gateway/circuit_breaker.py` | Circuit breaker with a single half-open probe | 15 |
| 6 | `gateway/bulkhead.py` | Per-tool concurrency cap | 10 |
| 7 | `gateway/gateway.py` | Wire it all together | 15 |
| 8 | `gateway/durable_limiter.py` | Rate limiter that's exact across processes and restarts | 15 |
| | | **Total** | **100** |

**Points count only for stages whose tests pass and that you can explain.** Forty proven points beat eighty you can't walk us through.

Each file's docstring has the full spec. The short version is below.

Every class may be used from many threads at once. Assume that, and make it safe.

### 1. Rate limiter

`RateLimiter(limit, window_seconds, clock)`. `allow(key)` returns `True` if the call may go ahead.

- At most `limit` allowed calls per key in any window of `window_seconds`. Sliding window, not fixed buckets.
- Denied calls don't count.
- 50 threads at the same moment with a limit of 10: exactly 10 get `True`.

### 2. Retries

`call_with_retry(fn, max_attempts, base_delay, max_delay, sleep)`.

- Retry `RetryableError`, `TimeoutError` and `ConnectionError` with doubling waits, capped at `max_delay`. No jitter.
- Anything else goes straight to the caller.
- After `max_attempts`, raise `RetriesExhausted`. Don't wait after the last attempt.

### 3. Idempotency

`IdempotencyStore.execute(key, payload, fn)`.

- Same key and payload: return the stored result and don't run `fn` again, **even while the first call is still running**.
- Same key, different payload: `IdempotencyConflict`.
- If `fn` raises, everyone waiting gets the exception and the key is freed.

### 4. Audit log

`AuditLog.append(entry)` and `AuditLog.verify()`.

- Each record links to the hash of the one before it.
- `verify()` catches a record edited in place or deleted from the middle.
- Concurrent appends must never fork the chain.

### 5. Circuit breaker

`CircuitBreaker(failure_threshold, cooldown_seconds, clock)`. `call(fn)`.

- After N failures in a row, fail fast with `CircuitOpen` for the cooldown.
- After the cooldown, let **exactly one** probe through. Success closes the breaker; failure reopens it.

### 6. Concurrency cap

`Bulkhead(max_concurrent, acquire_timeout)`. `call(fn)`.

- Never more than `max_concurrent` calls running at once. When full, wait up to `acquire_timeout`, then raise `ToolBusy`.
- A slot is always given back, whatever `fn` does.

### 7. The gateway

`Gateway.call(agent_id, tool_name, payload, idempotency_key)` uses stages 1–6 together: permissions, rate limit, idempotency, retries, and a breaker and a cap for each tool. **Every retry attempt takes a slot and goes through the breaker.** Every call writes exactly one audit record. Think about the order of the checks.

### 8. Durable rate limiter

`SqliteRateLimiter(path, limit, window_seconds, clock)`. Same rules as stage 1, but state lives in SQLite. Four processes sharing one file must together allow exactly `limit` calls, and a restart must not reset anyone's budget.

## At 0:40: the live change

Close your AI tool and turn off AI autocomplete. We ask for one small change to the code you wrote, about 10 minutes of work. You make it on your own, with your editor, the docs and the web.

## In the last 10 minutes

We'll ask about your code, where the AI went wrong, and a few what-ifs, for example: what changes when there are five gateway processes instead of one?
