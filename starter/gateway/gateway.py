"""Stage 7: the gateway.

Gateway.call(agent_id, tool_name, payload, idempotency_key) runs one tool call
using stages 1-6.

- Permissions: an agent may call only the tools listed for it in
  `permissions`. Anything else (including an unknown tool) raises
  PermissionDenied.
- Rate limit: `rate_limiter` is applied per agent *and* tool. Over the limit
  raises RateLimited.
- Idempotency: a repeated idempotency key returns the stored result without
  calling the tool again. Two different agents may use the same key without
  colliding. The same agent reusing a key for a different tool or payload is
  rejected (IdempotencyConflict).
- A replayed call must not use up rate-limit budget.
- Tools are called through call_with_retry with `retry_kwargs`. A tool is a
  function that takes the payload dict and returns a result dict.
  RetriesExhausted goes back to the caller.
- Each tool has its own CircuitBreaker (breaker_threshold, breaker_cooldown,
  clock) and its own Bulkhead (max_concurrent, acquire_timeout).
- **Every attempt counts**, retries included: each attempt holds a bulkhead
  slot, and each attempt goes through the breaker. So a retry loop against a
  dead tool stops as soon as the breaker opens. CircuitOpen and ToolBusy are
  not retried; they go back to the caller.
- Audit: every call to call() writes exactly one audit record with at least
  agent_id, tool, and outcome, where outcome is one of:
      "ok", "replayed", "denied", "rate_limited", "circuit_open", "busy",
      "failed"
- Think about the order of the checks, and be ready to say why.
"""
from __future__ import annotations

import json
import time
from collections.abc import Callable
from typing import Any

from .audit import AuditLog
from .bulkhead import Bulkhead, ToolBusy
from .circuit_breaker import CircuitBreaker, CircuitOpen
from .idempotency import IdempotencyStore
from .rate_limiter import RateLimiter
from .retry import call_with_retry

Tool = Callable[[dict[str, Any]], dict[str, Any]]


class PermissionDenied(Exception):
    pass


class RateLimited(Exception):
    pass


class Gateway:
    def __init__(
        self,
        tools: dict[str, Tool],
        permissions: dict[str, set[str]],
        rate_limiter: RateLimiter,
        idempotency: IdempotencyStore,
        audit: AuditLog,
        retry_kwargs: dict[str, Any] | None = None,
        *,
        max_concurrent: int = 5,
        acquire_timeout: float = 0.0,
        breaker_threshold: int = 5,
        breaker_cooldown: float = 30.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.tools = tools
        self.permissions = permissions
        self.rate_limiter = rate_limiter
        self.idempotency = idempotency
        self.audit = audit
        self.retry_kwargs = retry_kwargs or {}
        self.max_concurrent = max_concurrent
        self.acquire_timeout = acquire_timeout
        self.breaker_threshold = breaker_threshold
        self.breaker_cooldown = breaker_cooldown
        self.clock = clock
        # One breaker and one bulkhead per tool, created up front so there is
        # no lazy-creation race between threads.
        self.breakers = {
            name: CircuitBreaker(breaker_threshold, breaker_cooldown, clock) for name in tools
        }
        self.bulkheads = {name: Bulkhead(max_concurrent, acquire_timeout) for name in tools}

    def call(
        self,
        agent_id: str,
        tool_name: str,
        payload: dict[str, Any],
        idempotency_key: str,
    ) -> dict[str, Any]:
        outcome = "failed"
        error = None
        try:
            # 1. Permissions first: cheapest check, and an agent that isn't
            #    allowed must not use budget or see cached results.
            if tool_name not in self.tools or tool_name not in self.permissions.get(agent_id, ()):
                raise PermissionDenied(f"{agent_id} may not call {tool_name}")

            ran = False

            def run() -> dict[str, Any]:
                nonlocal ran
                ran = True
                # 3. Rate limit inside the idempotent function, so a replay
                #    (which never runs this) costs no budget. A RateLimited
                #    raise frees the key, so the agent can retry later.
                if not self.rate_limiter.allow(_key(agent_id, tool_name)):
                    raise RateLimited(f"{agent_id} over the limit for {tool_name}")
                return call_with_retry(
                    lambda: self._attempt(tool_name, payload), **self.retry_kwargs
                )

            # 2. Idempotency, scoped per agent: two agents can use the same
            #    key. The tool name is part of the payload, so one agent
            #    reusing a key for another tool is a conflict.
            result = self.idempotency.execute(
                _key(agent_id, idempotency_key),
                {"tool": tool_name, "payload": payload},
                run,
            )
            outcome = "ok" if ran else "replayed"
            return result
        except PermissionDenied as e:
            outcome, error = "denied", e
            raise
        except RateLimited as e:
            outcome, error = "rate_limited", e
            raise
        except CircuitOpen as e:
            outcome, error = "circuit_open", e
            raise
        except ToolBusy as e:
            outcome, error = "busy", e
            raise
        except BaseException as e:  # RetriesExhausted, IdempotencyConflict, tool errors...
            outcome, error = "failed", e
            raise
        finally:
            # Exactly one audit record per call, whatever happened.
            entry = {"agent_id": agent_id, "tool": tool_name, "outcome": outcome}
            if error is not None:
                entry["error"] = type(error).__name__
            self.audit.append(entry)

    def _attempt(self, tool_name: str, payload: dict[str, Any]) -> dict[str, Any]:
        # One attempt = one bulkhead slot + one pass through the breaker.
        # Bulkhead OUTSIDE the breaker: a ToolBusy must not count as a tool
        # failure and trip the breaker. CircuitOpen and ToolBusy are not
        # retryable errors, so call_with_retry passes them straight up.
        tool = self.tools[tool_name]
        breaker = self.breakers[tool_name]
        return self.bulkheads[tool_name].call(lambda: breaker.call(lambda: tool(payload)))


def _key(*parts: str) -> str:
    # JSON instead of "a:b", so an agent id containing ":" can't collide.
    return json.dumps(parts)
