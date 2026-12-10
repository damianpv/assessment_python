"""End-to-end check over real MCP connections:

    this script (agent, MCP client) -> gateway MCP server -> customers MCP server

It starts both servers as subprocesses on free ports, plays an agent, and
switches the customers server into outage mode (every request gets HTTP 503)
to watch retries, the circuit breaker and recovery.

    cd starter && python test_damian.py
"""
from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path
from typing import Any

from gateway.mcp import MCPClient, RPCError

HERE = Path(__file__).resolve().parent
BREAKER_COOLDOWN = 2.0

results: list[bool] = []


def check(name: str, ok: bool, detail: Any = "") -> None:
    results.append(ok)
    print(f"  {'PASS' if ok else 'FAIL'} {name}" + (f"   [{detail}]" if detail != "" else ""))


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def get_json(url: str) -> dict[str, Any]:
    with urllib.request.urlopen(url, timeout=2) as r:
        return json.loads(r.read())


def wait_until(pred, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if pred():
                return
        except OSError:
            pass  # server not up yet
        time.sleep(0.05)
    raise TimeoutError("condition not met in time")


def upstream_log_count(log_path: Path, text: str) -> int:
    return log_path.read_text().count(text)


def gateway_error(result: dict[str, Any]) -> str | None:
    return result.get("_meta", {}).get("gateway", {}).get("error")


def main() -> int:
    tmp = Path(tempfile.mkdtemp(prefix="gateway-e2e-"))
    up_port, gw_port = free_port(), free_port()
    up_log = tmp / "upstream.log"
    config = {
        "listen": {"host": "127.0.0.1", "port": gw_port},
        "upstreams": {
            "customers": {"url": f"http://127.0.0.1:{up_port}/mcp", "tools": ["lookup_customer"], "timeout": 2}
        },
        "agents": {
            "agent-1": {"token_env": "E2E_TOKEN_1", "tools": ["lookup_customer"]},
            "agent-2": {"token_env": "E2E_TOKEN_2", "tools": []},
        },
        "rate_limit": {"limit": 100, "window_seconds": 60},
        "retry": {"max_attempts": 3, "base_delay": 0.05, "max_delay": 0.2},
        "breaker": {"threshold": 5, "cooldown_seconds": BREAKER_COOLDOWN},
        "bulkhead": {"max_concurrent": 5, "acquire_timeout": 0.5},
    }
    (tmp / "gateway.json").write_text(json.dumps(config))
    env = {**os.environ, "E2E_TOKEN_1": "token-agent-1", "E2E_TOKEN_2": "token-agent-2"}

    # The children inherit the log files; the parent's handles can close at once.
    with up_log.open("w") as up_out, (tmp / "gateway.log").open("w") as gw_out:
        upstream = subprocess.Popen(
            [sys.executable, "-m", "examples.customers_server", "--port", str(up_port)],
            cwd=HERE, stdout=up_out, stderr=subprocess.STDOUT,
        )
        gateway = subprocess.Popen(
            [sys.executable, "-m", "gateway.server", "--config", str(tmp / "gateway.json")],
            cwd=HERE, env=env, stdout=gw_out, stderr=subprocess.STDOUT,
        )
    up_health = f"http://127.0.0.1:{up_port}/healthz"
    gw_health = f"http://127.0.0.1:{gw_port}/healthz"
    gw_url = f"http://127.0.0.1:{gw_port}/mcp"

    def set_outage(down: bool) -> None:
        upstream.send_signal(signal.SIGUSR1)
        wait_until(lambda: get_json(up_health)["status"] == ("down" if down else "ok"))

    try:
        wait_until(lambda: get_json(up_health)["status"] == "ok")
        wait_until(lambda: get_json(gw_health)["status"] == "ok")
        print(f"customers MCP on :{up_port}, gateway MCP on :{gw_port}  (logs in {tmp})")

        agent1 = MCPClient(gw_url, headers={"Authorization": "Bearer token-agent-1"}, client_name="agent-1")
        agent2 = MCPClient(gw_url, headers={"Authorization": "Bearer token-agent-2"}, client_name="agent-2")

        def call(client: MCPClient, args: dict[str, Any], key: str | None = None) -> dict[str, Any]:
            return client.call_tool("lookup_customer", args, {"idempotencyKey": key} if key else None)

        print("\n1. discovery through the gateway")
        tools = agent1.list_tools()
        check("agent-1 sees lookup_customer with the upstream schema",
              [t["name"] for t in tools] == ["lookup_customer"] and "id" in tools[0]["inputSchema"]["properties"])
        check("agent-2 sees no tools", agent2.list_tools() == [])

        print("\n2. healthy call, then replay")
        r = call(agent1, {"id": 42}, "req-1")
        check("lookup 42 -> Ada Lovelace", r.get("structuredContent") == {"id": 42, "name": "Ada Lovelace"}, r)
        hits = upstream_log_count(up_log, "lookup_customer id=")
        r = call(agent1, {"id": 42}, "req-1")
        check("same key replays the stored result", r.get("structuredContent", {}).get("name") == "Ada Lovelace")
        check("replay did not reach the customers server", upstream_log_count(up_log, "lookup_customer id=") == hits)

        print("\n3. errors that are not outages")
        r = call(agent1, {"id": 99})
        check("unknown customer -> isError from upstream", r.get("isError") is True and gateway_error(r) is None, r)
        try:
            call(agent1, {"id": 7}, "req-1")
            check("key reused with other args -> conflict", False)
        except RPCError as e:
            check("key reused with other args -> JSON-RPC -32602", e.code == -32602, e.message)
        before = upstream_log_count(up_log, "lookup_customer id=")
        r = call(agent2, {"id": 42})
        check("agent-2 gets permission denied", gateway_error(r) == "denied", r["content"][0]["text"])
        check("denied call never reached the customers server", upstream_log_count(up_log, "lookup_customer id=") == before)
        try:
            agent1.call_tool("delete_customer", {"id": 42})
            check("tool that does not exist -> JSON-RPC -32602", False)
        except RPCError as e:
            check("tool that does not exist -> JSON-RPC -32602", e.code == -32602 and "Unknown tool" in e.message, e.message)

        print("\n4. customers server down: every request gets HTTP 503")
        set_outage(True)
        r = call(agent1, {"id": 7})
        check("call 1: 3 attempts, then upstream_unavailable (reason http_503)",
              gateway_error(r) == "upstream_unavailable" and r["_meta"]["gateway"]["reason"] == "http_503",
              r["content"][0]["text"])
        r = call(agent1, {"id": 7})
        check("call 2: breaker opens at failure 5 -> circuit_open", gateway_error(r) == "circuit_open")
        t0 = time.monotonic()
        r = call(agent1, {"id": 7})
        ms = (time.monotonic() - t0) * 1000
        check("call 3: fails fast while open", gateway_error(r) == "circuit_open" and ms < 100, f"{ms:.1f} ms")
        served = upstream_log_count(up_log, "503 (simulated outage)")
        check("customers server answered exactly 5 times with 503", served == 5, served)
        check("gateway health shows breaker open", get_json(gw_health)["tools"]["lookup_customer"]["breaker"] == "open")

        print("\n5. customers server back up")
        set_outage(False)
        wait_until(lambda: get_json(gw_health)["tools"]["lookup_customer"]["breaker"] == "half_open",
                   timeout=BREAKER_COOLDOWN + 5)
        r = call(agent1, {"id": 7})
        check("probe call succeeds -> Alan Turing", r.get("structuredContent", {}).get("name") == "Alan Turing", r)
        health = get_json(gw_health)
        check("breaker closed again", health["tools"]["lookup_customer"]["breaker"] == "closed")
        check("audit chain intact", health["audit"]["intact"], health["audit"])

        print("\n6. customers server process gone (connection refused)")
        upstream.terminate()
        upstream.wait(5)
        r = call(agent1, {"id": 42})
        check("retried, then upstream_unavailable (reason unreachable)",
              gateway_error(r) == "upstream_unavailable" and r["_meta"]["gateway"]["reason"] == "unreachable",
              r["content"][0]["text"])
        check("agent message has no internals (errno, host, port)",
              not any(x in r["content"][0]["text"] for x in ("Errno", "127.0.0.1", str(up_port))))
    finally:
        for p in (gateway, upstream):
            if p.poll() is None:
                p.terminate()
                p.wait(5)

    print(f"\n{sum(results)}/{len(results)} passed")
    return 0 if all(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
