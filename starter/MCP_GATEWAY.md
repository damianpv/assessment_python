# Running the gateway as an MCP server

The gateway (stages 1-8) can run as an MCP server. Agents connect to it over MCP (Streamable HTTP), and it forwards each tool call to the upstream MCP server that owns the tool:

```
agent (MCP client)  ->  gateway MCP server :8765  ->  customers MCP server :9001
```

Every `tools/call` goes through `Gateway.call`: permissions, rate limit, idempotency, retries, circuit breaker, bulkhead and audit. Everything is standard library only. The only extra dependency is `pytest`, for the tests.

All commands below run from the `starter/` folder.

## 1. Setup (once)

```bash
cd starter
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

Python 3.11 or later.

## 2. Quick check: run the end-to-end script

```bash
python3 gateway-implementation.py
```

The script starts its own customers server and gateway on free ports, plays several agents against them, and stops both servers at the end. You don't need to start anything first. Expected ending:

```
33/33 passed: 21/21 success cases, 12/12 expected refusals and errors
Every refusal and error above was expected: each one is the gateway behaving correctly.
```

Lines marked `(expected: ...)` are refusals or errors the script provokes on purpose (no permission, unknown tool, the service down) to check that the gateway handles them correctly. The first line of output names a temp folder holding that run's `gateway.log`, `upstream.log` and `gateway.json`.

The same flows run as pytest tests:

```bash
python3 -m pytest tests/test_9_mcp_gateway.py -v
```

## 3. Start the servers by hand

Use two terminals, both in `starter/` with the venv active.

**Terminal 1: the customers MCP server** (the demo upstream, one tool: `lookup_customer`)

```bash
python3 -m examples.customers_server --port 9001
```

**Terminal 2: the gateway MCP server**

Each agent's token comes from the environment variable named in the config, so no secret lives in the file. [examples/gateway.example.json](examples/gateway.example.json) defines `agent-1` (may call `lookup_customer`) and `agent-2` (may call nothing).

```bash
export GATEWAY_TOKEN_AGENT_1=tok-agent-1
export GATEWAY_TOKEN_AGENT_2=tok-agent-2
python3 -m gateway.server --config examples/gateway.example.json
```

It prints `MCP gateway listening on http://127.0.0.1:8765/mcp`. Options: `--host`, `--port` and `--log-level DEBUG`.

**Check that both are up**

```bash
curl -s http://127.0.0.1:9001/healthz
curl -s http://127.0.0.1:8765/healthz
```

The gateway's health shows each tool's breaker state and in-flight calls, and whether the audit chain verifies.

> Opening `http://127.0.0.1:8765/mcp` in a browser returns **405 Method Not Allowed**. That is correct: an MCP endpoint only takes JSON-RPC over POST. Use `/healthz` to check that a server is running.

## 4. Call the gateway as an agent

Any MCP client works: point it at `http://127.0.0.1:8765/mcp` with the header `Authorization: Bearer tok-agent-1`.

With curl, in a third terminal:

```bash
GW=http://127.0.0.1:8765/mcp
AUTH="Authorization: Bearer tok-agent-1"

# 1. Open a session; the session id comes back in the Mcp-Session-Id header
SID=$(curl -s -D - -o /dev/null -X POST $GW -H "$AUTH" -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"curl","version":"1"}}}' \
  | awk -F': ' 'tolower($1)=="mcp-session-id"{print $2}' | tr -d '\r')
curl -s -X POST $GW -H "$AUTH" -H "Mcp-Session-Id: $SID" -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","method":"notifications/initialized"}'

# 2. List the tools this agent may call
curl -s -X POST $GW -H "$AUTH" -H "Mcp-Session-Id: $SID" -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/list"}'

# 3. Call a tool (the idempotency key is optional)
curl -s -X POST $GW -H "$AUTH" -H "Mcp-Session-Id: $SID" -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"lookup_customer","arguments":{"id":42},"_meta":{"idempotencyKey":"req-1"}}}'
```

The last call returns `{"id": 42, "name": "Ada Lovelace"}` in `structuredContent`. Demo customers: 1, 2, 3, 7 and 42.

To repeat a call, run only the last command again. Use a new `idempotencyKey` for a new request. Reusing a key returns the stored result without calling the customers server.

From Python, use the client in `gateway/mcp.py`:

```python
from gateway.mcp import MCPClient

agent = MCPClient("http://127.0.0.1:8765/mcp", headers={"Authorization": "Bearer tok-agent-1"})
print(agent.list_tools())
print(agent.call_tool("lookup_customer", {"id": 42}, {"idempotencyKey": "req-1"}))
```

## 5. Simulate failures

The customers server's process id is `lsof -ti tcp:9001 -sTCP:LISTEN` (`-sTCP:LISTEN` matters: without it the gateway's own connections to port 9001 match too, and the signal would hit the gateway).

| Command | Effect |
|---|---|
| `kill -USR2 $(lsof -ti tcp:9001 -sTCP:LISTEN)` | **Blip**: only the next 2 requests get HTTP 503. The gateway retries and the agent still gets its answer. |
| `kill -USR1 $(lsof -ti tcp:9001 -sTCP:LISTEN)` | **Outage**: every request gets HTTP 503 until you send `-USR1` again. |
| Ctrl-C in terminal 1 | **Server gone**: connection refused. |

During an outage, repeat the `tools/call` from step 4 a few times:

1. The first call: 3 attempts, then a tool error with `_meta.gateway.error = "upstream_unavailable"`, `reason = "http_503"`.
2. The next call: the breaker opens after 5 failures in a row, `circuit_open`.
3. Later calls: answered at once with `circuit_open`. Nothing reaches the customers server.
4. End the outage (`kill -USR1` again), wait for the cooldown (30 s in the example config), and call again. It succeeds and the breaker closes. `curl -s http://127.0.0.1:8765/healthz` shows the breaker state at each step.

The gateway still answers HTTP 200 in all these cases. The failure is in the MCP result (`isError: true`), so the agent can tell "this tool is down" apart from "the gateway is down".

## 6. What an agent gets back

| Situation | Response |
|---|---|
| Success | the tool's result (`content`, `structuredContent`) |
| Upstream 503, unreachable or timed out | `isError`, `_meta.gateway = {error: "upstream_unavailable", retryable: true, reason, attempts}` |
| Breaker open | `isError`, `circuit_open`, retryable |
| Rate limit reached / tool at capacity | `isError`, `rate_limited` / `busy`, retryable |
| Tool exists, agent not allowed | `isError`, `denied`, not retryable |
| Tool does not exist | JSON-RPC error `-32602 Unknown tool` |
| Idempotency key reused with other arguments | JSON-RPC error `-32602` |
| Missing or wrong token | HTTP 401 |

Messages to agents never include upstream internals (hosts, ports, error numbers). Those go to the gateway log.

## 7. Logs

Both servers log to the terminal:

- **Gateway**: one line per call, `agent=agent-1 tool=lookup_customer outcome=ok` (or `denied`, `circuit_open` and so on), plus a WARNING with the full cause when retries run out.
- **Customers server**: each lookup, each simulated 503, and outage mode switching on and off.

To keep them in files:

```bash
python3 -m examples.customers_server --port 9001 > upstream.log 2>&1
python3 -m gateway.server --config examples/gateway.example.json > gateway.log 2>&1
```

## 8. Stop

Press Ctrl-C in each terminal. If a server runs in the background:

```bash
kill $(lsof -ti tcp:8765 -sTCP:LISTEN) $(lsof -ti tcp:9001 -sTCP:LISTEN)
```

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `environment variable GATEWAY_TOKEN_AGENT_1 is not set` | Export both tokens in the gateway's terminal (step 3). |
| `Address already in use` | A server is still running on that port. Stop it (step 8) or pass `--port`. |
| `405` on `/mcp` | Expected for GET. Use POST, or `/healthz` to check health. |
| `401 Unauthorized` | Missing or wrong `Authorization: Bearer ...` header. |
| `404` with `Session not found` | The session id is unknown, for example after a gateway restart. Open a new session (step 4.1). |
| `ModuleNotFoundError: No module named 'gateway'` | Run from `starter/`, and use `python3 -m ...` as shown. |
| `No module named pytest` | Activate the venv (`source .venv/bin/activate`). |
