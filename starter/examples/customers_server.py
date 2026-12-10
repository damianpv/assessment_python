"""A demo upstream MCP server with one tool, lookup_customer.

    python -m examples.customers_server --port 9001     (from starter/)

Simulate an outage without stopping the process: send SIGUSR1 to flip
between healthy and "down", where every request gets HTTP 503.

    kill -USR1 <pid>

Or start it down with --down.
"""
from __future__ import annotations

import argparse
import json
import logging
import signal
import threading
from typing import Any

from gateway.mcp import INVALID_PARAMS, MCPRequestHandler, MCPServer, RPCError

CUSTOMERS = {42: "Ada Lovelace", 7: "Alan Turing"}

LOOKUP_CUSTOMER = {
    "name": "lookup_customer",
    "description": "Look up a customer by numeric id.",
    "inputSchema": {
        "type": "object",
        "properties": {"id": {"type": "integer", "description": "Customer id"}},
        "required": ["id"],
    },
}

log = logging.getLogger("customers")


class CustomersApp:
    server_name = "customers"

    def authenticate(self, headers: Any) -> str | None:
        return "anyone"  # demo upstream: no auth

    def list_tools(self, principal: str) -> list[dict[str, Any]]:
        return [LOOKUP_CUSTOMER]

    def call_tool(
        self, principal: str, name: str, arguments: dict[str, Any], meta: dict[str, Any]
    ) -> dict[str, Any]:
        if name != "lookup_customer":
            raise RPCError(INVALID_PARAMS, f"Unknown tool: {name}")
        cid = arguments.get("id")
        if not isinstance(cid, int) or isinstance(cid, bool):
            raise RPCError(INVALID_PARAMS, "id must be an integer")
        log.info("lookup_customer id=%s", cid)
        if cid not in CUSTOMERS:
            return {"isError": True, "content": [{"type": "text", "text": f"No customer {cid}"}]}
        data = {"id": cid, "name": CUSTOMERS[cid]}
        return {"content": [{"type": "text", "text": json.dumps(data)}], "structuredContent": data}

    def health(self) -> dict[str, Any]:
        return {"status": "down" if outage.is_set() else "ok"}


outage = threading.Event()


class OutageHandler(MCPRequestHandler):
    def do_POST(self) -> None:
        if outage.is_set():
            self._skip_body()
            log.info("503 (simulated outage)")
            return self._send_json(503, {"error": "Service Unavailable"}, {"Retry-After": "5"})
        super().do_POST()


class CustomersServer(MCPServer):
    handler_class = OutageHandler


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9001)
    parser.add_argument("--down", action="store_true", help="start in outage mode (HTTP 503)")
    args = parser.parse_args()
    logging.basicConfig(level="INFO", format="%(asctime)s %(levelname)s %(name)s %(message)s")

    if args.down:
        outage.set()

    def toggle(*_: Any) -> None:
        if outage.is_set():
            outage.clear()
        else:
            outage.set()
        log.info("outage mode %s", "ON (503)" if outage.is_set() else "OFF")

    signal.signal(signal.SIGUSR1, toggle)
    signal.signal(signal.SIGTERM, lambda *_: threading.Thread(target=server.shutdown).start())
    server = CustomersServer((args.host, args.port), CustomersApp())
    log.info("customers MCP server on http://%s:%s/mcp (outage=%s)", args.host, args.port, outage.is_set())
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
