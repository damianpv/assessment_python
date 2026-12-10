"""End-to-end check over real MCP connections:

    this script (agent, MCP client) -> gateway MCP server -> customers MCP server

It starts both servers as subprocesses on free ports and plays the agents.
First the good paths (lookups, replays, parallel calls, a short 503 blip the
gateway absorbs, reconnecting after a restart), then the requests the gateway
must refuse, then a real outage: retries, the circuit breaker and recovery.

    cd starter && python gateway-implementation.py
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
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from gateway.mcp import MCPClient, RPCError

HERE = Path(__file__).resolve().parent
BREAKER_COOLDOWN = 2.0
MAX_ATTEMPTS = 3

passed_ok: list[bool] = []  # checks of things that should work
passed_expected: list[bool] = []  # checks of refusals and errors we want to see


def check(name: str, ok: bool, detail: Any = "", expect: str = "") -> None:
    """Print one check. `expect` explains a refusal or error the test wants to see."""
    (passed_expected if expect else passed_ok).append(ok)
    line = f"  {'PASS' if ok else 'FAIL'} {name}"
    if expect:
        line += f"   (expected: {expect})"
    if detail != "":
        line += f"\n         -> {detail}"
    print(line)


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


def name_of(result: dict[str, Any]) -> str | None:
    return result.get("structuredContent", {}).get("name")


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
            "agent-3": {"token_env": "E2E_TOKEN_3", "tools": ["lookup_customer"]},
        },
        "rate_limit": {"limit": 100, "window_seconds": 60},
        "retry": {"max_attempts": MAX_ATTEMPTS, "base_delay": 0.05, "max_delay": 0.2},
        "breaker": {"threshold": 5, "cooldown_seconds": BREAKER_COOLDOWN},
        "bulkhead": {"max_concurrent": 5, "acquire_timeout": 0.5},
    }
    (tmp / "gateway.json").write_text(json.dumps(config))
    env = {**os.environ, "E2E_TOKEN_1": "token-agent-1", "E2E_TOKEN_2": "token-agent-2", "E2E_TOKEN_3": "token-agent-3"}

    def start_upstream(mode: str) -> subprocess.Popen:
        # The child inherits the log file; the parent's handle can close at once.
        with up_log.open(mode) as out:
            return subprocess.Popen(
                [sys.executable, "-m", "examples.customers_server", "--port", str(up_port)],
                cwd=HERE, stdout=out, stderr=subprocess.STDOUT,
            )

    upstream = start_upstream("w")
    with (tmp / "gateway.log").open("w") as gw_out:
        gateway = subprocess.Popen(
            [sys.executable, "-m", "gateway.server", "--config", str(tmp / "gateway.json")],
            cwd=HERE, env=env, stdout=gw_out, stderr=subprocess.STDOUT,
        )
    up_health = f"http://127.0.0.1:{up_port}/healthz"
    gw_health = f"http://127.0.0.1:{gw_port}/healthz"
    gw_url = f"http://127.0.0.1:{gw_port}/mcp"

    def breaker() -> str:
        return get_json(gw_health)["tools"]["lookup_customer"]["breaker"]

    def set_outage(down: bool) -> None:
        upstream.send_signal(signal.SIGUSR1)
        wait_until(lambda: get_json(up_health)["status"] == ("down" if down else "ok"))

    def start_blip() -> None:
        upstream.send_signal(signal.SIGUSR2)
        wait_until(lambda: get_json(up_health)["blip_pending"] > 0)

    def lookups() -> int:
        return upstream_log_count(up_log, "lookup_customer id=")

    try:
        wait_until(lambda: get_json(up_health)["status"] == "ok")
        wait_until(lambda: get_json(gw_health)["status"] == "ok")
        print(f"customers MCP on :{up_port}, gateway MCP on :{gw_port}  (logs in {tmp})")

        def agent(n: int) -> MCPClient:
            return MCPClient(gw_url, headers={"Authorization": f"Bearer token-agent-{n}"}, client_name=f"agent-{n}")

        agent1, agent2, agent3 = agent(1), agent(2), agent(3)

        def call(client: MCPClient, args: dict[str, Any], key: str | None = None) -> dict[str, Any]:
            return client.call_tool("lookup_customer", args, {"idempotencyKey": key} if key else None)

        # ------------------------------------------------------------------
        print("\n1. discovery through the gateway")
        tools = agent1.list_tools()
        check("agent-1 sees lookup_customer with the upstream schema",
              [t["name"] for t in tools] == ["lookup_customer"] and "id" in tools[0]["inputSchema"]["properties"],
              tools[0].get("description", ""))
        check("agent-3 sees lookup_customer too", [t["name"] for t in agent3.list_tools()] == ["lookup_customer"])
        check("agent-2 sees no tools", agent2.list_tools() == [], expect="agent-2 is allowed no tools")

        # ------------------------------------------------------------------
        print("\n2. good paths: lookups through the gateway (should all work)")
        for cid, expected_name in ((42, "Ada Lovelace"), (7, "Alan Turing"), (1, "Grace Hopper")):
            r = call(agent1, {"id": cid})
            check(f"lookup {cid} -> {expected_name}", name_of(r) == expected_name, r.get("structuredContent"))
        r = call(agent3, {"id": 2})
        check("agent-3 looks up 2 -> Katherine Johnson", name_of(r) == "Katherine Johnson", r.get("structuredContent"))

        print("\n3. good paths: idempotency (should all work)")
        r1 = call(agent1, {"id": 42}, "req-1")
        hits = lookups()
        r2 = call(agent1, {"id": 42}, "req-1")
        check("same key returns the same result", r2 == r1 and name_of(r2) == "Ada Lovelace", r2.get("structuredContent"))
        check("replay was served by the gateway, the tool did not run twice", lookups() == hits)
        ra = call(agent1, {"id": 42}, "order-1")
        rb = call(agent3, {"id": 7}, "order-1")
        check("two agents can use the same key without colliding",
              name_of(ra) == "Ada Lovelace" and name_of(rb) == "Alan Turing",
              f"agent-1 -> {name_of(ra)}, agent-3 -> {name_of(rb)}")

        print("\n4. good paths: parallel calls (should all work)")
        ids = [1, 2, 3, 7, 42]
        with ThreadPoolExecutor(len(ids)) as pool:
            names = list(pool.map(lambda cid: name_of(call(agent1, {"id": cid})), ids))
        check(f"{len(ids)} calls at once, within the bulkhead limit, all succeed",
              all(names) and len(set(names)) == len(ids), ", ".join(names))
        check("nothing left in flight afterwards", get_json(gw_health)["tools"]["lookup_customer"]["in_flight"] == 0)

        print("\n5. good path: a short 503 blip is absorbed by retries (should work)")
        blips_before = upstream_log_count(up_log, "503 (simulated blip)")
        start_blip()
        r = call(agent1, {"id": 3})
        blips = upstream_log_count(up_log, "503 (simulated blip)") - blips_before
        check("agent gets Margaret Hamilton, never sees an error",
              name_of(r) == "Margaret Hamilton" and not r.get("isError"), r.get("structuredContent"))
        check(f"behind the scenes: {blips} x 503, then success on attempt {blips + 1}", blips == 2, blips)
        check("breaker stays closed (the success reset the failure count)", breaker() == "closed")

        # ------------------------------------------------------------------
        print("\n6. requests the gateway must refuse or report (all expected)")
        r = call(agent1, {"id": 99})
        check("unknown customer -> isError from upstream", r.get("isError") is True and gateway_error(r) is None, r,
              expect="customer 99 does not exist")
        try:
            call(agent1, {"id": 7}, "req-1")
            check("key reused with other args -> conflict", False)
        except RPCError as e:
            check("key reused with other args -> JSON-RPC -32602", e.code == -32602, e.message,
                  expect="one key, one request")
        before = lookups()
        r = call(agent2, {"id": 42})
        check("agent-2 gets permission denied", gateway_error(r) == "denied", r["content"][0]["text"],
              expect="agent-2 may not call lookup_customer")
        check("denied call never reached the customers server", lookups() == before,
              expect="permissions are checked first")
        try:
            agent1.call_tool("delete_customer", {"id": 42})
            check("tool that does not exist -> JSON-RPC -32602", False)
        except RPCError as e:
            check("tool that does not exist -> JSON-RPC -32602", e.code == -32602 and "Unknown tool" in e.message,
                  e.message, expect="delete_customer does not exist")

        # ------------------------------------------------------------------
        print("\n7. customers server down on purpose: every request gets HTTP 503 (errors expected)")
        set_outage(True)
        r = call(agent1, {"id": 7})
        check(f"call 1: {MAX_ATTEMPTS} attempts, then upstream_unavailable (reason http_503)",
              gateway_error(r) == "upstream_unavailable" and r["_meta"]["gateway"]["reason"] == "http_503",
              r["content"][0]["text"], expect="the service is down")
        r = call(agent1, {"id": 7})
        check("call 2: breaker opens at failure 5 -> circuit_open", gateway_error(r) == "circuit_open",
              expect="5 failures in a row trip the breaker")
        t0 = time.monotonic()
        r = call(agent1, {"id": 7})
        ms = (time.monotonic() - t0) * 1000
        check("call 3: fails fast while open", gateway_error(r) == "circuit_open" and ms < 100, f"{ms:.1f} ms",
              expect="no request sent while the breaker is open")
        served = upstream_log_count(up_log, "503 (simulated outage)")
        check("customers server answered exactly 5 times with 503", served == 5, served,
              expect="the breaker stopped the 6th")
        check("gateway health shows breaker open", breaker() == "open", expect="still inside the cooldown")

        print("\n8. customers server back up (should work again)")
        set_outage(False)
        wait_until(lambda: breaker() == "half_open", timeout=BREAKER_COOLDOWN + 5)
        r = call(agent1, {"id": 7})
        check("probe call succeeds -> Alan Turing", name_of(r) == "Alan Turing", r.get("structuredContent"))
        check("breaker closed again", breaker() == "closed")
        r = call(agent3, {"id": 1})
        check("other agents are served normally again", name_of(r) == "Grace Hopper", r.get("structuredContent"))

        print("\n9. customers server process stopped on purpose: connection refused (error expected)")
        upstream.terminate()
        upstream.wait(5)
        r = call(agent1, {"id": 42})
        check("retried, then upstream_unavailable (reason unreachable)",
              gateway_error(r) == "upstream_unavailable" and r["_meta"]["gateway"]["reason"] == "unreachable",
              r["content"][0]["text"], expect="the service process is gone")
        check("agent message has no internals (errno, host, port)",
              not any(x in r["content"][0]["text"] for x in ("Errno", "127.0.0.1", str(up_port))))

        print("\n10. customers server restarted (should work again)")
        upstream = start_upstream("a")
        wait_until(lambda: get_json(up_health)["status"] == "ok")
        r = call(agent1, {"id": 42})
        check("gateway reconnects with a new MCP session, lookup succeeds", name_of(r) == "Ada Lovelace",
              r.get("structuredContent"))
        health = get_json(gw_health)
        check("breaker closed, nothing in flight",
              health["tools"]["lookup_customer"] == {"breaker": "closed", "in_flight": 0})
        check("every call audited, chain intact", health["audit"]["intact"], health["audit"])
    finally:
        for p in (gateway, upstream):
            if p.poll() is None:
                p.terminate()
                p.wait(5)

    results = passed_ok + passed_expected
    print(f"\n{sum(results)}/{len(results)} passed: "
          f"{sum(passed_ok)}/{len(passed_ok)} success cases, "
          f"{sum(passed_expected)}/{len(passed_expected)} expected refusals and errors")
    if all(results):
        print("Every refusal and error above was expected: each one is the gateway behaving correctly.")
    return 0 if all(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
