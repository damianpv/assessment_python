"""The gateway over real MCP connections.

    test (agent, MCP client) -> gateway MCP server -> customers MCP server

Every test gets its own pair of server processes on free ports, so breaker,
idempotency and outage state never leak between tests. The customers server
is switched into outage mode (every request gets HTTP 503) with SIGUSR1.
"""
from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path
from typing import Any

import pytest

from gateway.mcp import MCPClient, RPCError, UpstreamError

pytestmark = pytest.mark.skipif(not hasattr(signal, "SIGUSR1"), reason="outage toggle needs SIGUSR1")

STARTER = Path(__file__).resolve().parent.parent
BREAKER_THRESHOLD = 5
BREAKER_COOLDOWN = 1.0
MAX_ATTEMPTS = 3
TOKENS = {"agent-1": "token-agent-1", "agent-2": "token-agent-2"}


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _get_json(url: str) -> dict[str, Any]:
    with urllib.request.urlopen(url, timeout=2) as r:
        return json.loads(r.read())


def _wait_until(pred, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if pred():
                return
        except OSError:
            pass  # server not listening yet
        time.sleep(0.02)
    raise TimeoutError("condition not met in time")


class Stack:
    """A customers MCP server and a gateway MCP server in front of it."""

    def __init__(self, tmp: Path) -> None:
        self.up_port, self.gw_port = _free_port(), _free_port()
        self.up_log = tmp / "upstream.log"
        config = {
            "listen": {"host": "127.0.0.1", "port": self.gw_port},
            "upstreams": {
                "customers": {
                    "url": f"http://127.0.0.1:{self.up_port}/mcp",
                    "tools": ["lookup_customer"],
                    "timeout": 2,
                }
            },
            "agents": {
                "agent-1": {"token_env": "T9_TOKEN_1", "tools": ["lookup_customer"]},
                "agent-2": {"token_env": "T9_TOKEN_2", "tools": []},
            },
            "rate_limit": {"limit": 100, "window_seconds": 60},
            "retry": {"max_attempts": MAX_ATTEMPTS, "base_delay": 0.01, "max_delay": 0.05},
            "breaker": {"threshold": BREAKER_THRESHOLD, "cooldown_seconds": BREAKER_COOLDOWN},
            "bulkhead": {"max_concurrent": 5, "acquire_timeout": 0.5},
        }
        (tmp / "gateway.json").write_text(json.dumps(config))
        env = {**os.environ, "T9_TOKEN_1": TOKENS["agent-1"], "T9_TOKEN_2": TOKENS["agent-2"]}

        # The children inherit the log files; the parent's handles close at once.
        with self.up_log.open("w") as up_out, (tmp / "gateway.log").open("w") as gw_out:
            self.upstream = subprocess.Popen(
                [sys.executable, "-m", "examples.customers_server", "--port", str(self.up_port)],
                cwd=STARTER, stdout=up_out, stderr=subprocess.STDOUT,
            )
            self.gateway = subprocess.Popen(
                [sys.executable, "-m", "gateway.server", "--config", str(tmp / "gateway.json")],
                cwd=STARTER, env=env, stdout=gw_out, stderr=subprocess.STDOUT,
            )
        self.url = f"http://127.0.0.1:{self.gw_port}/mcp"
        try:
            _wait_until(lambda: self.upstream_status() == "ok")
            _wait_until(lambda: self.health()["status"] == "ok")
        except BaseException:
            self.stop()
            raise

    def agent(self, agent_id: str, token: str | None = None) -> MCPClient:
        token = token or TOKENS[agent_id]
        return MCPClient(self.url, headers={"Authorization": f"Bearer {token}"}, client_name=agent_id)

    def health(self) -> dict[str, Any]:
        return _get_json(f"http://127.0.0.1:{self.gw_port}/healthz")

    def breaker(self) -> str:
        return self.health()["tools"]["lookup_customer"]["breaker"]

    def upstream_status(self) -> str:
        return _get_json(f"http://127.0.0.1:{self.up_port}/healthz")["status"]

    def lookups(self) -> int:
        """How many tool calls the customers server actually ran."""
        return self.up_log.read_text().count("lookup_customer id=")

    def served_503(self) -> int:
        return self.up_log.read_text().count("503 (simulated outage)")

    def blip(self) -> None:
        """The next 2 requests to the customers server get HTTP 503."""
        self.upstream.send_signal(signal.SIGUSR2)
        _wait_until(lambda: _get_json(f"http://127.0.0.1:{self.up_port}/healthz")["blip_pending"] > 0)

    def served_blip_503(self) -> int:
        return self.up_log.read_text().count("503 (simulated blip)")

    def set_outage(self, down: bool) -> None:
        if (self.upstream_status() == "down") != down:
            self.upstream.send_signal(signal.SIGUSR1)
        _wait_until(lambda: self.upstream_status() == ("down" if down else "ok"))

    def stop(self) -> None:
        for p in (self.gateway, self.upstream):
            if p.poll() is None:
                p.terminate()
                p.wait(5)


@pytest.fixture
def stack(tmp_path):
    s = Stack(tmp_path)
    yield s
    s.stop()


def lookup(client: MCPClient, customer_id: Any, key: str | None = None) -> dict[str, Any]:
    meta = {"idempotencyKey": key} if key else None
    return client.call_tool("lookup_customer", {"id": customer_id}, meta)


def gateway_error(result: dict[str, Any]) -> str | None:
    return result.get("_meta", {}).get("gateway", {}).get("error")


# --- healthy path -------------------------------------------------------------


def test_agent_sees_only_permitted_tools_with_upstream_schema(stack):
    tools = stack.agent("agent-1").list_tools()
    assert [t["name"] for t in tools] == ["lookup_customer"]
    assert tools[0]["inputSchema"]["required"] == ["id"]  # fetched from the customers server
    assert stack.agent("agent-2").list_tools() == []


def test_call_goes_through_to_the_customers_server(stack):
    result = lookup(stack.agent("agent-1"), 42)
    assert result["structuredContent"] == {"id": 42, "name": "Ada Lovelace"}
    assert stack.lookups() == 1


def test_replay_returns_stored_result_without_calling_upstream(stack):
    agent = stack.agent("agent-1")
    first = lookup(agent, 42, key="req-1")
    again = lookup(agent, 42, key="req-1")
    assert again == first
    assert stack.lookups() == 1


def test_key_reused_with_other_arguments_is_rejected(stack):
    agent = stack.agent("agent-1")
    lookup(agent, 42, key="req-1")
    with pytest.raises(RPCError) as e:
        lookup(agent, 7, key="req-1")
    assert e.value.code == -32602
    assert stack.lookups() == 1


# --- errors that are not outages --------------------------------------------------


def test_upstream_tool_error_is_passed_through(stack):
    result = lookup(stack.agent("agent-1"), 99)
    assert result["isError"] is True
    assert "No customer 99" in result["content"][0]["text"]
    assert gateway_error(result) is None  # the tool answered; nothing failed
    assert stack.breaker() == "closed"


def test_upstream_rejecting_arguments_does_not_trip_breaker(stack):
    agent = stack.agent("agent-1")
    for _ in range(BREAKER_THRESHOLD + 1):
        result = lookup(agent, "not-a-number")
        assert result["isError"] is True
        assert "id must be an integer" in result["content"][0]["text"]
    assert stack.breaker() == "closed"


def test_agent_without_permission_is_denied(stack):
    result = lookup(stack.agent("agent-2"), 42)
    assert result["isError"] is True
    assert result["_meta"]["gateway"] == {"error": "denied", "retryable": False}
    assert result["content"][0]["text"] == "Permission denied: you may not call lookup_customer."
    assert stack.lookups() == 0


def test_tool_that_does_not_exist_is_unknown(stack):
    with pytest.raises(RPCError) as e:
        stack.agent("agent-1").call_tool("delete_customer", {"id": 42})
    assert e.value.code == -32602
    assert e.value.message == "Unknown tool: delete_customer"


def test_bad_token_is_rejected(stack):
    with pytest.raises(UpstreamError, match="401"):
        stack.agent("agent-1", token="wrong").list_tools()


# --- customers server down ---------------------------------------------------------


def test_short_503_blip_is_absorbed_by_retries(stack):
    stack.blip()
    result = lookup(stack.agent("agent-1"), 42)
    assert result["structuredContent"] == {"id": 42, "name": "Ada Lovelace"}
    assert "isError" not in result
    assert stack.served_blip_503() == 2  # attempts 1 and 2; attempt 3 succeeded
    assert stack.breaker() == "closed"


def test_503_is_retried_then_reported_as_upstream_unavailable(stack):
    stack.set_outage(True)
    result = lookup(stack.agent("agent-1"), 7)
    assert result["_meta"]["gateway"] == {
        "error": "upstream_unavailable",
        "retryable": True,
        "reason": "http_503",
        "attempts": MAX_ATTEMPTS,
    }
    assert result["content"][0]["text"] == (
        "lookup_customer is temporarily unavailable: the service returned HTTP 503. "
        f"Tried {MAX_ATTEMPTS} times; try again later."
    )
    assert stack.served_503() == MAX_ATTEMPTS


def test_503s_open_the_breaker_and_later_calls_fail_fast(stack):
    agent = stack.agent("agent-1")
    stack.set_outage(True)

    assert gateway_error(lookup(agent, 7)) == "upstream_unavailable"  # attempts 1-3
    assert gateway_error(lookup(agent, 7)) == "circuit_open"  # 4, 5: breaker opens, 6 never sent
    assert stack.served_503() == BREAKER_THRESHOLD
    assert stack.breaker() == "open"

    assert gateway_error(lookup(agent, 7)) == "circuit_open"
    assert stack.served_503() == BREAKER_THRESHOLD  # the open breaker sent nothing upstream


def test_breaker_closes_once_the_customers_server_recovers(stack):
    agent = stack.agent("agent-1")
    stack.set_outage(True)
    lookup(agent, 7)
    lookup(agent, 7)
    assert stack.breaker() == "open"

    stack.set_outage(False)
    _wait_until(lambda: stack.breaker() == "half_open", timeout=BREAKER_COOLDOWN + 5)
    result = lookup(agent, 7)
    assert result["structuredContent"] == {"id": 7, "name": "Alan Turing"}
    assert stack.breaker() == "closed"


def test_failed_call_can_be_retried_with_the_same_key(stack):
    agent = stack.agent("agent-1")
    stack.set_outage(True)
    assert gateway_error(lookup(agent, 42, key="req-1")) == "upstream_unavailable"
    stack.set_outage(False)
    result = lookup(agent, 42, key="req-1")  # failures are not stored
    assert result["structuredContent"]["name"] == "Ada Lovelace"


def test_customers_server_process_gone_is_retried(stack):
    stack.upstream.terminate()
    stack.upstream.wait(5)
    result = lookup(stack.agent("agent-1"), 42)
    assert result["_meta"]["gateway"]["reason"] == "unreachable"
    text = result["content"][0]["text"]
    assert text == (
        "lookup_customer is temporarily unavailable: the service could not be reached. "
        f"Tried {MAX_ATTEMPTS} times; try again later."
    )
    # Upstream internals stay in the gateway log, not in what the agent sees.
    assert "Errno" not in text and str(stack.up_port) not in text


def test_every_call_is_audited_and_the_chain_verifies(stack):
    agent = stack.agent("agent-1")
    lookup(agent, 42, key="k")
    lookup(agent, 42, key="k")
    stack.set_outage(True)
    lookup(agent, 7)
    lookup(stack.agent("agent-2"), 42)
    audit = stack.health()["audit"]
    assert audit == {"records": 4, "intact": True}
