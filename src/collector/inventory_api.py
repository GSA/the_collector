"""One query service for the inventory, shared by the CLI, the localhost HTTP API, and the MCP tool.

Every surface calls `InventoryService`, so all three return identical results for the same query.
The service is read-only. The CUI audience is fixed when the service is created (by the operator who
starts a server), never chosen by a request.
"""

from __future__ import annotations

import ipaddress
import json
import re
import socket
import urllib.parse
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import TYPE_CHECKING, Any

from collector.constants import (
    INVENTORY_DEFAULT_LIMIT,
    INVENTORY_HTTP_HOST,
    INVENTORY_HTTP_PORT,
    INVENTORY_HTTP_PREFIX,
    INVENTORY_HTTP_TIMEOUT_SECONDS,
    INVENTORY_MAX_LIMIT,
    INVENTORY_PLATFORMS,
    INVENTORY_STATES,
)
from collector.inventory import InventoryError, InventoryNotReady, get_item, list_items

if TYPE_CHECKING:
    from collector.bucket import CollectorBucket

# name -> (type, description). The single source for CLI flags, HTTP query parameters, and MCP schemas.
FILTERS: dict[str, tuple[str, str]] = {
    "platform": ("platform", "Platform: " + ", ".join(sorted(INVENTORY_PLATFORMS))),
    "collection": ("string", "Collection, for example my-drive, shared-with-me, shared-drive, attachment"),
    "container": ("string", "Shared-drive ID, Confluence space, Jira project, or mailbox"),
    "mime": ("string", "Exact MIME type"),
    "state": ("state", "observed or unobserved (lost access is unobserved, never deleted)"),
    "trashed": ("boolean", "Only trashed (true) or only not trashed (false) items"),
    "collected": ("boolean", "Only items that have a receipt (true) or none (false)"),
    "limit": ("integer", f"Page size, 1-{INVENTORY_MAX_LIMIT} (default {INVENTORY_DEFAULT_LIMIT})"),
    "offset": ("integer", "Page offset, 0 or more"),
}
INTEGER_RE = re.compile(r"^[+-]?[0-9]+$")
_TRUE = {"true", "1", "yes"}
_FALSE = {"false", "0", "no"}


class QueryError(InventoryError):
    """A request used an unknown or malformed parameter."""


def _coerce(name: str, kind: str, value: Any) -> Any:
    if kind == "boolean":
        if isinstance(value, bool):
            return value
        text = str(value).strip().lower()
        if text in _TRUE:
            return True
        if text in _FALSE:
            return False
        raise QueryError(f"{name} must be true or false")
    if kind == "integer":
        if type(value) is int:
            return value
        text = str(value).strip()
        if not INTEGER_RE.fullmatch(text):
            raise QueryError(f"{name} must be an integer")
        return int(text)
    text = str(value)
    if kind == "platform" and text not in INVENTORY_PLATFORMS:
        raise QueryError(f"platform must be one of {sorted(INVENTORY_PLATFORMS)}")
    if kind == "state" and text not in INVENTORY_STATES:
        raise QueryError(f"state must be one of {sorted(INVENTORY_STATES)}")
    return text


def parse_filters(raw: dict[str, Any], *, allow: tuple[str, ...] = ()) -> dict[str, Any]:
    """Validate and type request parameters. Unknown names are errors; `include_cui` can never be requested."""
    parsed: dict[str, Any] = {}
    for name, value in raw.items():
        if value is None:
            continue
        if name in allow:
            parsed[name] = str(value)
        elif name in FILTERS:
            parsed[name] = _coerce(name, FILTERS[name][0], value)
        else:
            raise QueryError(f"Unknown parameter: {name!r}")
    return parsed


@dataclass(frozen=True)
class InventoryService:
    """Read-only inventory queries for one bucket, optionally bound to one profile and a fixed CUI audience."""

    bucket: CollectorBucket
    profile: str | None = None
    include_cui: bool = False

    def list(self, params: dict[str, Any] | None = None) -> dict[str, Any]:
        return list_items(
            self.bucket, **parse_filters(params or {}), profile=self.profile, include_cui=self.include_cui
        )

    def search(self, query: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        if not isinstance(query, str) or not query.strip():
            raise QueryError("search needs a non-empty query")
        return list_items(
            self.bucket, **parse_filters(params or {}), q=query, profile=self.profile, include_cui=self.include_cui
        )

    def get(self, platform: str, item_id: str) -> dict[str, Any] | None:
        _coerce("platform", "platform", platform)
        if not item_id:
            raise QueryError("get needs an item ID")
        item = get_item(self.bucket, platform, item_id, include_cui=self.include_cui)
        if item is not None and self.profile is not None and item["profile"] != self.profile:
            return None
        return item


# --- localhost HTTP --------------------------------------------------------------------------


def validate_bind_host(host: str) -> str:
    """Accept only loopback IP literals. Names and wildcard or LAN addresses are refused."""
    try:
        address = ipaddress.ip_address(host)
    except ValueError as exc:
        raise InventoryError(f"Inventory server host must be a loopback IP address, got {host!r}") from exc
    if not address.is_loopback:
        raise InventoryError(f"Inventory server binds loopback only; refusing {host!r}")
    return str(address)


def _authority(host: str, port: int) -> str:
    return f"[{host}]:{port}" if ":" in host else f"{host}:{port}"


def _allowed_hosts(bound_host: str, port: int) -> set[str]:
    """Host headers a loopback client may send: the bound address and the standard loopback names."""
    return {_authority(bound_host, port), f"127.0.0.1:{port}", f"localhost:{port}", f"[::1]:{port}"}


class _Handler(BaseHTTPRequestHandler):
    server_version = "collector-inventory"
    protocol_version = "HTTP/1.0"
    service: InventoryService

    def setup(self) -> None:
        super().setup()
        self.connection.settimeout(INVENTORY_HTTP_TIMEOUT_SECONDS)

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002 - stdlib signature
        return  # request lines can carry search text; the server logs nothing

    def _send(self, status: int, payload: dict[str, Any], *, allow: str | None = None) -> None:
        body = json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        if allow:
            self.send_header("Allow", allow)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _reject_method(self) -> None:
        self._send(405, {"error": "this API is read-only; use GET"}, allow="GET")

    do_POST = do_PUT = do_DELETE = do_PATCH = do_HEAD = do_OPTIONS = do_TRACE = do_CONNECT = _reject_method  # noqa: N815

    def do_GET(self) -> None:  # noqa: N802 - stdlib name
        host, port = self.server.server_address[:2]
        if self.headers.get("Host", "") not in _allowed_hosts(host, port):
            self._send(403, {"error": "unexpected Host header"})  # blocks DNS rebinding from a browser
            return
        parsed = urllib.parse.urlsplit(self.path)
        try:
            payload = self._route(parsed)
        except InventoryNotReady as exc:
            self._send(503, {"error": exc.public})
        except InventoryError as exc:
            self._send(400, {"error": str(exc)})
        else:
            if payload is None:
                self._send(404, {"error": "not found"})
            else:
                self._send(200, payload)

    def _route(self, parsed: urllib.parse.SplitResult) -> dict[str, Any] | None:
        path = parsed.path
        if path != INVENTORY_HTTP_PREFIX and not path.startswith(INVENTORY_HTTP_PREFIX + "/"):
            return None
        rest = path[len(INVENTORY_HTTP_PREFIX) :].strip("/")
        query = parsed.query
        pairs = urllib.parse.parse_qsl(query, keep_blank_values=False, strict_parsing=False)
        params: dict[str, Any] = {}
        for name, value in pairs:
            if name in params:
                raise QueryError(f"Repeated parameter: {name!r}")
            params[name] = value
        if not rest:
            return self.service.list(params)
        if rest == "search":
            q = params.pop("q", "")
            return self.service.search(q, params)
        platform, _, raw_id = rest.partition("/")
        if not raw_id or params:
            return None if not raw_id else self._reject_params(params)
        return self.service.get(platform, urllib.parse.unquote(raw_id))

    @staticmethod
    def _reject_params(params: dict[str, Any]) -> dict[str, Any]:
        raise QueryError(f"Unexpected parameter(s) on an item request: {sorted(params)}")


class InventoryHTTPServer(HTTPServer):
    """Single-threaded, loopback-only HTTP server. Requests run one at a time so queries never race."""

    def __init__(self, service: InventoryService, *, host: str = INVENTORY_HTTP_HOST, port: int = INVENTORY_HTTP_PORT):
        bind = validate_bind_host(host)
        if not 0 <= port <= 65535:
            raise InventoryError(f"Invalid port: {port}")
        handler = type("InventoryHandler", (_Handler,), {"service": service})
        self.address_family = socket.AF_INET6 if ":" in bind else socket.AF_INET
        super().__init__((bind, port), handler)

    @property
    def url(self) -> str:
        host, port = self.server_address[:2]
        return f"http://{_authority(host, port)}{INVENTORY_HTTP_PREFIX}"
