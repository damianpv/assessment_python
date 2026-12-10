"""The gateway as an MCP server.

    python -m gateway.server --config examples/gateway.example.json

Agents connect with any MCP client over Streamable HTTP at
http://HOST:PORT/mcp, sending `Authorization: Bearer <token>`. The token picks
the agent; each agent's token is read from the environment variable named in
the config, so no secret lives in the file.

- tools/list shows an agent only the tools it may call.
- tools/call goes through Gateway.call (permissions, rate limit,
  idempotency, retries, breaker, bulkhead, audit), then to the upstream MCP
  server that owns the tool.
- An agent can pass an idempotency key as `params._meta.idempotencyKey`.
  Without one, every call is treated as new.

How gateway outcomes reach the agent. Following the MCP spec, protocol
problems are JSON-RPC errors, and failures the model should see and react to
are tool results with isError: true. The gateway's own error code and whether
a retry later can help are in the result's `_meta.gateway`:

    unknown tool         JSON-RPC -32602 "Unknown tool"
    denied               isError, not retryable (the tool exists, this agent
                         may not call it)
    idempotency conflict JSON-RPC -32602
    rate_limited         isError, retryable
    circuit_open         isError, retryable
    busy                 isError, retryable
    upstream_unavailable isError, retryable   (retries exhausted, e.g. 503s;
                         _meta.gateway.reason is http_<status>, timeout or
                         unreachable)
    upstream_error       isError, not retryable (e.g. upstream says 401)

Messages to agents never carry upstream internals (URLs, errno values,
exception text); those go to the gateway log.

The HTTP status stays 200 in all these cases: a 503 from the gateway would
tell the agent the *gateway* is down, when only one tool behind it is.

GET /healthz reports breaker state and bulkhead load per tool, and whether
the audit chain verifies.
"""
from __future__ import annotations

import argparse
import dataclasses
import hashlib
import json
import logging
import os
import signal
import threading
import time
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from .audit import AuditLog
from .bulkhead import ToolBusy
from .circuit_breaker import CircuitOpen
from .durable_limiter import SqliteRateLimiter
from .gateway import Gateway, PermissionDenied, RateLimited, Tool
from .idempotency import IdempotencyConflict, IdempotencyStore
from .mcp import (
    INVALID_PARAMS,
    MCPClient,
    MCPServer,
    RPCError,
    UpstreamError,
    UpstreamHTTPError,
    serve,
)
from .rate_limiter import RateLimiter
from .retry import RetriesExhausted, RetryableError

IDEMPOTENCY_META_KEY = "idempotencyKey"
MAX_IDEMPOTENCY_KEY_LEN = 256
DISCOVERY_RETRY_SECONDS = 30.0

log = logging.getLogger("gateway.server")


class ConfigError(Exception):
    pass


# --------------------------------------------------------------------------
# Config
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class Upstream:
    name: str
    url: str
    tools: tuple[str, ...]
    timeout: float


@dataclass(frozen=True)
class Config:
    host: str
    port: int
    allowed_origins: frozenset[str]
    agents: dict[str, tuple[str, frozenset[str]]]  # agent id -> (token env var, tools)
    upstreams: tuple[Upstream, ...]
    rate_limit: dict[str, Any]
    retry: dict[str, Any] = field(default_factory=dict)
    breaker: dict[str, Any] = field(default_factory=dict)
    bulkhead: dict[str, Any] = field(default_factory=dict)


def load_config(path: str) -> Config:
    with open(path, encoding="utf-8") as f:
        raw = json.load(f)
    try:
        listen = raw.get("listen", {})
        upstreams = tuple(
            Upstream(
                name=name,
                url=u["url"],
                tools=tuple(u["tools"]),
                timeout=float(u.get("timeout", 10.0)),
            )
            for name, u in raw["upstreams"].items()
        )
        agents = {
            agent_id: (a["token_env"], frozenset(a["tools"]))
            for agent_id, a in raw["agents"].items()
        }
        config = Config(
            host=listen.get("host", "127.0.0.1"),
            port=int(listen.get("port", 8765)),
            allowed_origins=frozenset(listen.get("allowed_origins", [])),
            agents=agents,
            upstreams=upstreams,
            rate_limit=dict(raw["rate_limit"]),
            retry=dict(raw.get("retry", {})),
            breaker=dict(raw.get("breaker", {})),
            bulkhead=dict(raw.get("bulkhead", {})),
        )
    except (KeyError, TypeError, ValueError, AttributeError) as e:
        raise ConfigError(f"{path}: bad or missing setting: {e!r}") from None

    owners: dict[str, str] = {}
    for up in config.upstreams:
        for tool in up.tools:
            if tool in owners:
                raise ConfigError(f"tool {tool!r} is in both {owners[tool]!r} and {up.name!r}")
            owners[tool] = up.name
    for agent_id, (_, tools) in config.agents.items():
        unknown = sorted(tools - owners.keys())
        if unknown:
            raise ConfigError(f"agent {agent_id!r} lists tools no upstream has: {unknown}")
    return config


# --------------------------------------------------------------------------
# The MCP app
# --------------------------------------------------------------------------


def upstream_tool(client: MCPClient, name: str) -> Tool:
    """A gateway Tool that runs `name` on an upstream MCP server.

    Transport failures (503, refused connection, timeout) come out of
    MCPClient as retryable errors, so the gateway retries them and the
    breaker counts them. A JSON-RPC error means the upstream is up and
    rejected this particular call (bad arguments, say): that goes back to the
    agent as a tool error and must not trip the breaker.
    """

    def tool(payload: dict[str, Any]) -> dict[str, Any]:
        try:
            return client.call_tool(name, payload)
        except RPCError as e:
            return {
                "isError": True,
                "content": [{"type": "text", "text": f"{name} rejected the call: {e.message}"}],
            }

    return tool


class _Catalog:
    """Tool descriptors (description, inputSchema...) fetched from upstreams.

    Fetched lazily and cached. If an upstream can't be reached, its tools are
    listed by name with a permissive schema, and discovery is tried again
    after DISCOVERY_RETRY_SECONDS, so an outage doesn't hide tools.
    """

    def __init__(self, upstreams: dict[str, tuple[Upstream, MCPClient]]) -> None:
        self._upstreams = upstreams
        self._lock = threading.Lock()
        self._descriptors: dict[str, dict[str, Any]] = {}
        self._fetched: set[str] = set()
        self._last_try: dict[str, float] = {}

    def describe(self, tool_names: set[str], owner_of: Mapping[str, str]) -> list[dict[str, Any]]:
        for up_name in sorted({owner_of[t] for t in tool_names}):
            self._discover(up_name)
        with self._lock:
            return [
                self._descriptors.get(t, {"name": t, "inputSchema": {"type": "object"}})
                for t in sorted(tool_names)
            ]

    def _discover(self, up_name: str) -> None:
        with self._lock:
            if up_name in self._fetched:
                return
            last = self._last_try.get(up_name)
            if last is not None and time.monotonic() - last < DISCOVERY_RETRY_SECONDS:
                return
            self._last_try[up_name] = time.monotonic()
        upstream, client = self._upstreams[up_name]
        try:
            listed = client.list_tools()
        except (RetryableError, ConnectionError, TimeoutError, UpstreamError, RPCError) as e:
            log.warning("tool discovery on %s failed: %r", up_name, e)
            return
        wanted = set(upstream.tools)
        with self._lock:
            for d in listed:
                if d.get("name") in wanted:
                    self._descriptors[d["name"]] = d
            self._fetched.add(up_name)


class GatewayApp:
    server_name = "agent-tool-gateway"

    def __init__(
        self,
        gateway: Gateway,
        tokens: dict[str, str],
        owner_of: dict[str, str],
        catalog: _Catalog,
    ) -> None:
        # Keyed by sha256 of the token, so a lookup doesn't compare secrets
        # byte by byte and the raw tokens aren't kept around.
        self._agent_by_token_hash = {_sha256(tok): agent for tok, agent in tokens.items()}
        self.gateway = gateway
        self.owner_of = owner_of
        self.catalog = catalog

    def authenticate(self, headers: Any) -> str | None:
        scheme, _, token = (headers.get("Authorization") or "").partition(" ")
        if scheme.lower() != "bearer" or not token:
            return None
        return self._agent_by_token_hash.get(_sha256(token.strip()))

    def list_tools(self, principal: str) -> list[dict[str, Any]]:
        allowed = set(self.gateway.permissions.get(principal, ())) & self.owner_of.keys()
        return self.catalog.describe(allowed, self.owner_of)

    def call_tool(
        self, principal: str, name: str, arguments: dict[str, Any], meta: dict[str, Any]
    ) -> dict[str, Any]:
        key = meta.get(IDEMPOTENCY_META_KEY)
        if key is None:
            key = f"auto:{uuid.uuid4().hex}"  # no key from the agent: never a replay
        elif not isinstance(key, str) or not key or len(key) > MAX_IDEMPOTENCY_KEY_LEN:
            raise RPCError(INVALID_PARAMS, f"_meta.{IDEMPOTENCY_META_KEY} must be a short string")
        else:
            key = f"agent:{key}"  # can't collide with generated keys

        try:
            result = self.gateway.call(principal, name, arguments, key)
        except PermissionDenied:
            if name not in self.gateway.tools:
                self._log(principal, name, "unknown_tool")
                raise RPCError(INVALID_PARAMS, f"Unknown tool: {name}") from None
            return self._error(
                principal, name, "denied", f"Permission denied: you may not call {name}.", False
            )
        except IdempotencyConflict:
            self._log(principal, name, "idempotency_conflict")
            raise RPCError(
                INVALID_PARAMS, "idempotency key was already used with a different tool or arguments"
            ) from None
        except RateLimited:
            return self._error(principal, name, "rate_limited", "Rate limit reached for this tool.", True)
        except CircuitOpen:
            return self._error(
                principal, name, "circuit_open", f"{name} is failing; calls are paused for now.", True
            )
        except ToolBusy:
            return self._error(principal, name, "busy", f"{name} is at capacity.", True)
        except RetriesExhausted as e:
            reason, cause = _describe_failure(e.last_error)
            log.warning(
                "agent=%s tool=%s gave up after %d attempts: %r", principal, name, e.attempts, e.last_error
            )
            return self._error(
                principal,
                name,
                "upstream_unavailable",
                f"{name} is temporarily unavailable: {cause}. "
                f"Tried {e.attempts} times; try again later.",
                True,
                reason=reason,
                attempts=e.attempts,
            )
        except UpstreamError as e:
            log.warning("agent=%s tool=%s upstream error: %s", principal, name, e)
            return self._error(
                principal, name, "upstream_error", f"{name} failed: the service rejected the request.", False
            )
        self._log(principal, name, "ok")
        return result

    def health(self) -> dict[str, Any]:
        gw = self.gateway
        return {
            "status": "ok",
            "tools": {
                name: {"breaker": gw.breakers[name].state, "in_flight": gw.bulkheads[name].in_flight}
                for name in sorted(gw.tools)
            },
            "audit": {"records": len(gw.audit.records), "intact": gw.audit.verify() is None},
        }

    def _error(
        self, principal: str, tool: str, code: str, message: str, retryable: bool, **extra: Any
    ) -> dict[str, Any]:
        self._log(principal, tool, code)
        return {
            "isError": True,
            "content": [{"type": "text", "text": message}],
            "_meta": {"gateway": {"error": code, "retryable": retryable, **extra}},
        }

    @staticmethod
    def _log(agent: str, tool: str, outcome: str) -> None:
        log.info("agent=%s tool=%s outcome=%s", agent, tool, outcome)


def _describe_failure(err: BaseException) -> tuple[str, str]:
    """(machine reason, agent-safe cause) for the last error before giving up."""
    if isinstance(err, UpstreamHTTPError):
        return f"http_{err.status}", f"the service returned HTTP {err.status}"
    if isinstance(err, TimeoutError):
        return "timeout", "the service did not respond in time"
    if isinstance(err, ConnectionError):
        return "unreachable", "the service could not be reached"
    return "error", "the service failed"


def _sha256(s: str) -> str:
    return hashlib.sha256(s.encode()).hexdigest()


# --------------------------------------------------------------------------
# Wiring
# --------------------------------------------------------------------------


def build_server(config: Config, environ: Mapping[str, str] = os.environ) -> MCPServer:
    tokens: dict[str, str] = {}
    for agent_id, (env_var, _) in config.agents.items():
        token = environ.get(env_var)
        if not token:
            raise ConfigError(f"agent {agent_id!r}: environment variable {env_var} is not set")
        if token in tokens:
            raise ConfigError(f"agents {tokens[token]!r} and {agent_id!r} share a token")
        tokens[token] = agent_id

    upstreams = {u.name: (u, MCPClient(u.url, timeout=u.timeout)) for u in config.upstreams}
    owner_of = {tool: u.name for u in config.upstreams for tool in u.tools}
    tools = {tool: upstream_tool(upstreams[owner][1], tool) for tool, owner in owner_of.items()}

    rl = config.rate_limit
    if rl.get("sqlite_path"):
        limiter: Any = SqliteRateLimiter(rl["sqlite_path"], int(rl["limit"]), float(rl["window_seconds"]))
    else:
        limiter = RateLimiter(int(rl["limit"]), float(rl["window_seconds"]))

    gateway = Gateway(
        tools=tools,
        permissions={agent: set(tools_) for agent, (_, tools_) in config.agents.items()},
        rate_limiter=limiter,
        idempotency=IdempotencyStore(),
        audit=AuditLog(),
        retry_kwargs=config.retry,
        max_concurrent=int(config.bulkhead.get("max_concurrent", 5)),
        acquire_timeout=float(config.bulkhead.get("acquire_timeout", 0.0)),
        breaker_threshold=int(config.breaker.get("threshold", 5)),
        breaker_cooldown=float(config.breaker.get("cooldown_seconds", 30.0)),
    )
    app = GatewayApp(gateway, tokens, owner_of, _Catalog(upstreams))
    return serve(app, config.host, config.port, allowed_origins=config.allowed_origins)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the agent tool gateway as an MCP server.")
    parser.add_argument("--config", required=True, help="path to the gateway JSON config")
    parser.add_argument("--host", help="override listen.host")
    parser.add_argument("--port", type=int, help="override listen.port")
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args(argv)
    logging.basicConfig(level=args.log_level.upper(), format="%(asctime)s %(levelname)s %(name)s %(message)s")

    try:
        config = load_config(args.config)
        overrides = {k: v for k, v in (("host", args.host), ("port", args.port)) if v is not None}
        if overrides:
            config = dataclasses.replace(config, **overrides)
        server = build_server(config)
    except (ConfigError, OSError) as e:
        log.error("%s", e)
        return 2

    # SIGTERM: stop like Ctrl-C. shutdown() must run off the serving thread.
    signal.signal(signal.SIGTERM, lambda *_: threading.Thread(target=server.shutdown).start())
    host, port = server.server_address[:2]
    log.info("MCP gateway listening on http://%s:%s/mcp", host, port)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        log.info("stopped")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
