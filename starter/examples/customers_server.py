"""A demo upstream MCP server with one tool, lookup_customer.

    python -m examples.customers_server --port 9001     (from starter/)

Simulate failures without stopping the process:

    kill -USR1 <pid>   outage: flip between healthy and "down", where every
                       request gets HTTP 503 (or start down with --down)
    kill -USR2 <pid>   blip: only the next 2 requests get HTTP 503, then it
                       recovers by itself (a short hiccup that retries absorb)
"""
from __future__ import annotations

import argparse
import json
import logging
import signal
import threading
from typing import Any

from gateway.mcp import INVALID_PARAMS, MCPRequestHandler, MCPServer, RPCError

CUSTOMERS = {
    1: "Grace Hopper",
    2: "Katherine Johnson",
    3: "Margaret Hamilton",
    7: "Alan Turing",
    42: "Ada Lovelace",
}
BLIP_REQUESTS = 2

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
        with blip_lock:
            pending = blip_pending[0]
        return {"status": "down" if outage.is_set() else "ok", "blip_pending": pending}


outage = threading.Event()
blip_lock = threading.Lock()
blip_pending = [0]  # requests still to fail in the current blip


def _take_blip() -> bool:
    with blip_lock:
        if blip_pending[0] > 0:
            blip_pending[0] -= 1
            return True
        return False


class OutageHandler(MCPRequestHandler):
    def do_POST(self) -> None:
        if outage.is_set():
            return self._unavailable("503 (simulated outage)")
        if _take_blip():
            return self._unavailable("503 (simulated blip)")
        super().do_POST()

    def _unavailable(self, message: str) -> None:
        self._skip_body()
        log.info(message)
        self._send_json(503, {"error": "Service Unavailable"}, {"Retry-After": "5"})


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

    def blip(*_: Any) -> None:
        with blip_lock:
            blip_pending[0] = BLIP_REQUESTS
        log.info("blip: the next %d requests get 503", BLIP_REQUESTS)

    signal.signal(signal.SIGUSR1, toggle)
    signal.signal(signal.SIGUSR2, blip)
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
