"""MCP over Streamable HTTP (JSON-RPC 2.0), standard library only.

Two halves:

- MCPClient: talks to an upstream MCP server. It maps transport failures to
  the exceptions the retry stage already understands, so the gateway's retry
  and breaker logic needs no HTTP knowledge:

      HTTP 5xx, 408, 429      -> UpstreamHTTPError, a RetryableError (retried)
      connection refused etc. -> ConnectionError  (retried)
      read timeout            -> TimeoutError     (retried)
      any other HTTP 4xx      -> UpstreamError    (not retried)
      JSON-RPC error reply    -> RPCError         (not a transport failure)

- serve(): a small threaded MCP server. An MCPApp supplies authentication and
  the tools; this module handles sessions, protocol versions, Origin checks
  and JSON-RPC framing.

Only the request/response part of Streamable HTTP is implemented: POST
answers with application/json, and GET (the optional server-to-client SSE
stream) returns 405, which the spec allows. The client also accepts SSE
responses, since many servers answer POST that way.
"""
from __future__ import annotations

import http.client
import itertools
import json
import logging
import threading
import urllib.error
import urllib.request
import uuid
from collections import OrderedDict
from collections.abc import Iterator
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Protocol

from .retry import RetryableError

PROTOCOL_VERSION = "2025-06-18"
SUPPORTED_VERSIONS = ("2025-06-18", "2025-03-26")

PARSE_ERROR = -32700
INVALID_REQUEST = -32600
METHOD_NOT_FOUND = -32601
INVALID_PARAMS = -32602
INTERNAL_ERROR = -32603

log = logging.getLogger(__name__)


class UpstreamHTTPError(RetryableError):
    """The upstream answered with a status worth retrying (5xx, 408, 429)."""

    def __init__(self, status: int, reason: str) -> None:
        super().__init__(f"HTTP {status} {reason}")
        self.status = status


class UpstreamError(Exception):
    """The upstream answered in a way that retrying won't fix (e.g. HTTP 401)."""


class RPCError(Exception):
    """A JSON-RPC error object, from an upstream or raised by an MCPApp."""

    def __init__(self, code: int, message: str, data: Any = None) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.data = data

    def to_json(self) -> dict[str, Any]:
        err: dict[str, Any] = {"code": self.code, "message": self.message}
        if self.data is not None:
            err["data"] = self.data
        return err


class _SessionExpired(Exception):
    pass


# --------------------------------------------------------------------------
# Client
# --------------------------------------------------------------------------


class MCPClient:
    """Thread-safe client for one upstream MCP server.

    The session is opened lazily on first use and reopened once if the server
    says it has expired (HTTP 404), as the spec requires.
    """

    def __init__(
        self,
        url: str,
        *,
        timeout: float = 10.0,
        headers: dict[str, str] | None = None,
        client_name: str = "agent-tool-gateway",
    ) -> None:
        self.url = url
        self.timeout = timeout
        self.extra_headers = dict(headers or {})
        self.client_name = client_name
        self._ids = itertools.count(1)
        self._ids_lock = threading.Lock()
        # Guards _session. Held across the handshake, so a burst of first
        # calls opens one session instead of one each.
        self._lock = threading.Lock()
        self._session: _Session | None = None

    def call_tool(
        self, name: str, arguments: dict[str, Any], meta: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        """Run tools/call and return the MCP result (content, isError, ...).

        `meta` is sent as params._meta (e.g. {"idempotencyKey": ...}).
        """
        params: dict[str, Any] = {"name": name, "arguments": arguments}
        if meta:
            params["_meta"] = meta
        return self._request("tools/call", params)

    def list_tools(self) -> list[dict[str, Any]]:
        tools: list[dict[str, Any]] = []
        cursor: str | None = None
        while True:
            params = {"cursor": cursor} if cursor else {}
            result = self._request("tools/list", params)
            tools.extend(result.get("tools", []))
            cursor = result.get("nextCursor")
            if not cursor:
                return tools

    def close(self) -> None:
        """End the session (DELETE), ignoring errors: the server may be gone."""
        with self._lock:
            session, self._session = self._session, None
        if session and session.id:
            req = urllib.request.Request(
                self.url,
                method="DELETE",
                headers={**self.extra_headers, "Mcp-Session-Id": session.id},
            )
            try:
                urllib.request.urlopen(req, timeout=self.timeout).close()
            except (OSError, http.client.HTTPException):
                pass

    # -- internals --------------------------------------------------------

    def _request(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        for attempt in (1, 2):
            session = self._ensure_session()
            try:
                return self._rpc(session, method, params)
            except _SessionExpired:
                with self._lock:
                    # Only drop the session that expired: another thread may
                    # already have opened a fresh one.
                    if self._session is session:
                        self._session = None
                if attempt == 2:
                    raise UpstreamError("upstream keeps rejecting new sessions") from None
        raise AssertionError("unreachable")

    def _ensure_session(self) -> _Session:
        with self._lock:
            if self._session is not None:
                return self._session
            handshake = _Session(None, None)
            result = self._rpc(
                handshake,
                "initialize",
                {
                    "protocolVersion": PROTOCOL_VERSION,
                    "capabilities": {},
                    "clientInfo": {"name": self.client_name, "version": "1.0"},
                },
            )
            version = result.get("protocolVersion")
            if version not in SUPPORTED_VERSIONS:
                raise UpstreamError(f"upstream speaks unsupported protocol {version!r}")
            session = _Session(handshake.id, version)
            self._post(session, {"jsonrpc": "2.0", "method": "notifications/initialized"})
            self._session = session
            return session

    def _rpc(self, session: _Session, method: str, params: dict[str, Any]) -> dict[str, Any]:
        with self._ids_lock:
            msg_id = next(self._ids)
        message = {"jsonrpc": "2.0", "id": msg_id, "method": method, "params": params}
        reply = self._post(session, message)
        if reply is None:
            raise UpstreamError(f"no response to {method}")
        if "error" in reply:
            err = reply["error"]
            raise RPCError(err.get("code", INTERNAL_ERROR), err.get("message", ""), err.get("data"))
        result = reply.get("result")
        if not isinstance(result, dict):
            raise UpstreamError(f"malformed response to {method}")
        return result

    def _post(self, session: _Session, message: dict[str, Any]) -> dict[str, Any] | None:
        headers = {
            **self.extra_headers,
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        if session.id:
            headers["Mcp-Session-Id"] = session.id
        if session.version:
            headers["MCP-Protocol-Version"] = session.version
        req = urllib.request.Request(
            self.url, data=json.dumps(message).encode(), headers=headers, method="POST"
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                if message.get("method") == "initialize":
                    session.id = resp.headers.get("Mcp-Session-Id")
                if "id" not in message or resp.status == 202:
                    return None
                if resp.headers.get_content_type() == "text/event-stream":
                    return _read_sse_reply(resp, message["id"])
                return json.loads(resp.read())
        except urllib.error.HTTPError as e:
            e.close()
            if e.code == 404 and session.id:
                raise _SessionExpired from None
            if e.code >= 500 or e.code in (408, 429):
                raise UpstreamHTTPError(e.code, e.reason) from None
            raise UpstreamError(f"HTTP {e.code} {e.reason}") from None
        except urllib.error.URLError as e:
            if isinstance(e.reason, TimeoutError):
                raise TimeoutError(f"upstream timed out: {self.url}") from None
            raise ConnectionError(f"upstream unreachable: {e.reason}") from None
        except TimeoutError:  # timed out while reading the body
            raise TimeoutError(f"upstream timed out: {self.url}") from None
        except (ConnectionError, http.client.HTTPException, json.JSONDecodeError) as e:
            # Dropped connection, truncated or garbled response.
            raise ConnectionError(f"upstream connection broken: {e!r}") from None


@dataclass
class _Session:
    id: str | None
    version: str | None


def _read_sse_reply(resp: Any, msg_id: int) -> dict[str, Any]:
    """Return the JSON-RPC response with id `msg_id` from an SSE stream."""
    for data in _sse_events(resp):
        try:
            msg = json.loads(data)
        except json.JSONDecodeError:
            continue
        if isinstance(msg, dict) and msg.get("id") == msg_id and ("result" in msg or "error" in msg):
            return msg
    raise ConnectionError("SSE stream ended before the response arrived")


def _sse_events(resp: Any) -> Iterator[str]:
    data: list[str] = []
    for raw in resp:
        line = raw.decode("utf-8").rstrip("\r\n")
        if not line:
            if data:
                yield "\n".join(data)
                data = []
        elif line.startswith("data:"):
            data.append(line[5:].removeprefix(" "))
    if data:
        yield "\n".join(data)


# --------------------------------------------------------------------------
# Server
# --------------------------------------------------------------------------


class MCPApp(Protocol):
    """What serve() needs from an application.

    authenticate() returns a principal (any hashable, e.g. an agent id) or
    None to reject the request with 401. list_tools() and call_tool() may
    raise RPCError to send a JSON-RPC error back.
    """

    server_name: str

    def authenticate(self, headers: Any) -> str | None: ...
    def list_tools(self, principal: str) -> list[dict[str, Any]]: ...
    def call_tool(
        self, principal: str, name: str, arguments: dict[str, Any], meta: dict[str, Any]
    ) -> dict[str, Any]: ...
    def health(self) -> dict[str, Any]: ...


class _Sessions:
    """Session id -> principal. Bounded: the oldest sessions are dropped, and
    their clients get a 404 and start a new one, as the spec intends."""

    def __init__(self, max_sessions: int) -> None:
        self._max = max_sessions
        self._lock = threading.Lock()
        self._items: OrderedDict[str, str] = OrderedDict()

    def create(self, principal: str) -> str:
        sid = uuid.uuid4().hex
        with self._lock:
            self._items[sid] = principal
            while len(self._items) > self._max:
                self._items.popitem(last=False)
        return sid

    def owner(self, sid: str) -> str | None:
        with self._lock:
            principal = self._items.get(sid)
            if principal is not None:
                self._items.move_to_end(sid)
            return principal

    def delete(self, sid: str) -> bool:
        with self._lock:
            return self._items.pop(sid, None) is not None


class MCPRequestHandler(BaseHTTPRequestHandler):
    server: MCPServer
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:
        log.debug("%s %s", self.address_string(), format % args)

    # -- HTTP verbs -------------------------------------------------------

    def do_GET(self) -> None:
        if self.path == "/healthz":
            return self._send_json(200, self.server.app.health())
        if self.path == self.server.mcp_path:
            # No server-initiated SSE stream; the spec allows 405 here.
            return self._send_empty(405, {"Allow": "POST, DELETE"})
        self._send_empty(404)

    def do_DELETE(self) -> None:
        if self.path != self.server.mcp_path:
            return self._send_empty(404)
        principal = self._guard()
        if principal is None:
            return
        sid = self.headers.get("Mcp-Session-Id")
        if not sid or self.server.sessions.owner(sid) != principal:
            return self._send_empty(404)
        self.server.sessions.delete(sid)
        self._send_empty(200)

    def do_POST(self) -> None:
        if self.path != self.server.mcp_path:
            self._skip_body()
            return self._send_empty(404)
        principal = self._guard()
        if principal is None:
            return

        length = self._content_length()
        if length is None:
            self.close_connection = True
            return self._send_empty(411)
        if length > self.server.max_body_bytes:
            self.close_connection = True
            return self._send_empty(413)
        try:
            msg = json.loads(self.rfile.read(length))
        except (json.JSONDecodeError, UnicodeDecodeError):
            return self._send_rpc_error(400, None, RPCError(PARSE_ERROR, "Parse error"))
        if not isinstance(msg, dict) or msg.get("jsonrpc") != "2.0":
            # Includes batches, which 2025-06-18 removed.
            return self._send_rpc_error(400, None, RPCError(INVALID_REQUEST, "Invalid Request"))

        method = msg.get("method")
        if not isinstance(method, str) or "id" not in msg:
            # A notification or a response from the client: accept, no body.
            return self._send_empty(202)
        msg_id = msg["id"]
        params = msg.get("params") or {}
        if not isinstance(params, dict):
            return self._send_rpc_error(400, msg_id, RPCError(INVALID_REQUEST, "params must be an object"))

        if method == "initialize":
            return self._initialize(principal, msg_id, params)

        sid = self.headers.get("Mcp-Session-Id")
        if not sid:
            return self._send_rpc_error(400, msg_id, RPCError(INVALID_REQUEST, "Missing Mcp-Session-Id"))
        if self.server.sessions.owner(sid) != principal:
            # Unknown, expired, or someone else's session: all look the same.
            return self._send_rpc_error(404, msg_id, RPCError(INVALID_REQUEST, "Session not found"))
        version = self.headers.get("MCP-Protocol-Version")
        if version is not None and version not in SUPPORTED_VERSIONS:
            return self._send_rpc_error(
                400, msg_id, RPCError(INVALID_REQUEST, f"Unsupported protocol version {version}")
            )

        try:
            result = self._dispatch(principal, method, params)
        except RPCError as e:
            return self._send_rpc_error(200, msg_id, e)
        except Exception:
            log.exception("internal error in %s", method)
            return self._send_rpc_error(200, msg_id, RPCError(INTERNAL_ERROR, "Internal error"))
        self._send_json(200, {"jsonrpc": "2.0", "id": msg_id, "result": result})

    # -- MCP methods ------------------------------------------------------

    def _initialize(self, principal: str, msg_id: Any, params: dict[str, Any]) -> None:
        requested = params.get("protocolVersion")
        version = requested if requested in SUPPORTED_VERSIONS else PROTOCOL_VERSION
        sid = self.server.sessions.create(principal)
        result = {
            "protocolVersion": version,
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": self.server.app.server_name, "version": "1.0"},
        }
        self._send_json(
            200, {"jsonrpc": "2.0", "id": msg_id, "result": result}, {"Mcp-Session-Id": sid}
        )

    def _dispatch(self, principal: str, method: str, params: dict[str, Any]) -> dict[str, Any]:
        app = self.server.app
        if method == "ping":
            return {}
        if method == "tools/list":
            return {"tools": app.list_tools(principal)}
        if method == "tools/call":
            name = params.get("name")
            arguments = params.get("arguments") or {}
            meta = params.get("_meta") or {}
            if not isinstance(name, str) or not isinstance(arguments, dict) or not isinstance(meta, dict):
                raise RPCError(INVALID_PARAMS, "tools/call needs a string name and object arguments")
            return app.call_tool(principal, name, arguments, meta)
        raise RPCError(METHOD_NOT_FOUND, f"Method not found: {method}")

    # -- helpers ----------------------------------------------------------

    def _guard(self) -> str | None:
        """Origin check (DNS-rebinding defence) and authentication."""
        origin = self.headers.get("Origin")
        if origin is not None and origin not in self.server.allowed_origins:
            self._skip_body()
            self._send_empty(403)
            return None
        principal = self.server.app.authenticate(self.headers)
        if principal is None:
            self._skip_body()
            self._send_empty(401, {"WWW-Authenticate": 'Bearer realm="mcp"'})
            return None
        return principal

    def _content_length(self) -> int | None:
        try:
            length = int(self.headers.get("Content-Length", ""))
        except ValueError:
            return None
        return length if length >= 0 else None

    def _skip_body(self) -> None:
        """Consume the body of a request we reject without reading it.

        On a kept-alive connection, unread bytes would be parsed as the next
        request. Small bodies are drained so the connection stays usable;
        anything else closes it (and the response says so).
        """
        length = self._content_length()
        if length is not None and length <= self.server.max_body_bytes:
            self.rfile.read(length)
        else:
            self.close_connection = True

    def _send_rpc_error(self, status: int, msg_id: Any, err: RPCError) -> None:
        self._send_json(status, {"jsonrpc": "2.0", "id": msg_id, "error": err.to_json()})

    def _send_json(self, status: int, body: Any, headers: dict[str, str] | None = None) -> None:
        data = json.dumps(body).encode()
        self.send_response(status)
        if self.close_connection:
            self.send_header("Connection", "close")
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def _send_empty(self, status: int, headers: dict[str, str] | None = None) -> None:
        self.send_response(status)
        if self.close_connection:
            self.send_header("Connection", "close")
        self.send_header("Content-Length", "0")
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()


class MCPServer(ThreadingHTTPServer):
    daemon_threads = True
    handler_class: type[MCPRequestHandler] = MCPRequestHandler

    def __init__(
        self,
        address: tuple[str, int],
        app: MCPApp,
        *,
        path: str = "/mcp",
        allowed_origins: frozenset[str] = frozenset(),
        max_sessions: int = 10_000,
        max_body_bytes: int = 1 << 20,
    ) -> None:
        super().__init__(address, self.handler_class)
        self.app = app
        self.mcp_path = path
        self.allowed_origins = allowed_origins
        self.sessions = _Sessions(max_sessions)
        self.max_body_bytes = max_body_bytes


def serve(app: MCPApp, host: str, port: int, **kwargs: Any) -> MCPServer:
    """Bind an MCPServer; the caller runs serve_forever() on it."""
    return MCPServer((host, port), app, **kwargs)
