"""MCP (Model Context Protocol) stdio server exposing the read-only inventory to agents.

Newline-delimited JSON-RPC 2.0 on stdin/stdout. Three tools, all read-only and backed by the same
`InventoryService` as the CLI and the HTTP API. Nothing else is written to stdout.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterable
from typing import Any, TextIO

from collector.constants import APP_VERSION, INVENTORY_PLATFORMS, MCP_PROTOCOL_VERSIONS, MCP_SERVER_NAME
from collector.inventory import InventoryError, InventoryNotReady
from collector.inventory_api import FILTERS, InventoryService

_JSON_TYPES = {"integer": "integer", "boolean": "boolean"}


def _schema(properties: dict[str, dict[str, Any]], required: list[str]) -> dict[str, Any]:
    return {"type": "object", "properties": properties, "required": required, "additionalProperties": False}


def _filter_properties() -> dict[str, dict[str, Any]]:
    props: dict[str, dict[str, Any]] = {}
    for name, (kind, description) in FILTERS.items():
        entry: dict[str, Any] = {"type": _JSON_TYPES.get(kind, "string"), "description": description}
        if kind == "platform":
            entry["enum"] = sorted(INVENTORY_PLATFORMS)
        if kind == "state":
            entry["enum"] = ["observed", "unobserved"]
        props[name] = entry
    return props


def tool_definitions() -> list[dict[str, Any]]:
    read_only = {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": False}
    return [
        {
            "name": "inventory_list",
            "description": "List files and their locations known to this collector (metadata only, never content).",
            "inputSchema": _schema(_filter_properties(), []),
            "annotations": {"title": "List inventory", **read_only},
        },
        {
            "name": "inventory_search",
            "description": "Search inventory items by name, folder path, durable ID, container, or owner.",
            "inputSchema": _schema(
                {"q": {"type": "string", "description": "Case-insensitive text fragment"}, **_filter_properties()},
                ["q"],
            ),
            "annotations": {"title": "Search inventory", **read_only},
        },
        {
            "name": "inventory_get",
            "description": "Get one inventory item by platform and durable upstream ID.",
            "inputSchema": _schema(
                {
                    "platform": {"type": "string", "enum": sorted(INVENTORY_PLATFORMS)},
                    "item_id": {"type": "string", "description": "Durable upstream ID"},
                },
                ["platform", "item_id"],
            ),
            "annotations": {"title": "Get inventory item", **read_only},
        },
    ]


class McpServer:
    def __init__(self, service: InventoryService) -> None:
        self.service = service
        self._tools: dict[str, Callable[[dict[str, Any]], dict[str, Any] | None]] = {
            "inventory_list": lambda a: self.service.list(a),
            "inventory_search": lambda a: self.service.search(a.get("q", ""), {k: v for k, v in a.items() if k != "q"}),
            "inventory_get": self._get,
        }

    def _get(self, args: dict[str, Any]) -> dict[str, Any] | None:
        extra = sorted(set(args) - {"platform", "item_id"})
        if extra:
            raise InventoryError(f"Unknown parameter: {extra[0]!r}")
        item = self.service.get(str(args.get("platform", "")), str(args.get("item_id", "")))
        if item is None:
            raise InventoryError("No such inventory item")
        return item

    # -- protocol ---------------------------------------------------------------------------

    def handle(self, message: Any) -> dict[str, Any] | None:
        """Return the JSON-RPC response for one message, or None for notifications."""
        if not isinstance(message, dict) or message.get("jsonrpc") != "2.0" or "method" not in message:
            return self._error(message.get("id") if isinstance(message, dict) else None, -32600, "Invalid request")
        method, request_id = message["method"], message.get("id")
        params = message.get("params") or {}
        if request_id is None:  # notification: never answered
            return None
        if method == "initialize":
            wanted = params.get("protocolVersion")
            version = wanted if wanted in MCP_PROTOCOL_VERSIONS else MCP_PROTOCOL_VERSIONS[0]
            return self._result(
                request_id,
                {
                    "protocolVersion": version,
                    "capabilities": {"tools": {"listChanged": False}},
                    "serverInfo": {"name": MCP_SERVER_NAME, "version": APP_VERSION},
                    "instructions": "Read-only inventory of upstream files and locations. Metadata only.",
                },
            )
        if method == "ping":
            return self._result(request_id, {})
        if method == "tools/list":
            return self._result(request_id, {"tools": tool_definitions()})
        if method == "tools/call":
            return self._call(request_id, params)
        return self._error(request_id, -32601, f"Method not found: {method}")

    def _call(self, request_id: Any, params: dict[str, Any]) -> dict[str, Any]:
        name = params.get("name")
        arguments = params.get("arguments")
        if arguments is None:
            arguments = {}
        if name not in self._tools:
            return self._error(request_id, -32602, f"Unknown tool: {name!r}")
        if not isinstance(arguments, dict):
            return self._error(request_id, -32602, "arguments must be an object")
        try:
            payload = self._tools[name](arguments)
        except InventoryNotReady as exc:
            return self._tool_result(request_id, {"error": exc.public}, is_error=True)
        except InventoryError as exc:
            return self._tool_result(request_id, {"error": str(exc)}, is_error=True)
        return self._tool_result(request_id, payload or {})

    @staticmethod
    def _tool_result(request_id: Any, payload: dict[str, Any], *, is_error: bool = False) -> dict[str, Any]:
        text = json.dumps(payload, sort_keys=True, ensure_ascii=False)
        return {
            "jsonrpc": "2.0",
            "id": request_id,
            "result": {
                "content": [{"type": "text", "text": text}],
                "structuredContent": payload,
                "isError": is_error,
            },
        }

    @staticmethod
    def _result(request_id: Any, result: dict[str, Any]) -> dict[str, Any]:
        return {"jsonrpc": "2.0", "id": request_id, "result": result}

    @staticmethod
    def _error(request_id: Any, code: int, message: str) -> dict[str, Any]:
        return {"jsonrpc": "2.0", "id": request_id, "error": {"code": code, "message": message}}

    def serve(self, lines: Iterable[str], out: TextIO) -> None:
        for line in lines:
            if not line.strip():
                continue
            try:
                message = json.loads(line)
            except json.JSONDecodeError:
                response: dict[str, Any] | None = self._error(None, -32700, "Parse error")
            else:
                try:
                    response = self.handle(message)
                except Exception:  # noqa: BLE001 - one bad request must not end the stdio session
                    request_id = message.get("id") if isinstance(message, dict) else None
                    response = self._error(request_id, -32603, "Internal error") if request_id is not None else None
            if response is not None:
                out.write(json.dumps(response, separators=(",", ":"), ensure_ascii=False) + "\n")
                out.flush()
