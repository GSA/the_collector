"""Synthetic in-memory ServiceNow Table API for connector tests (no network, no real data)."""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from email.message import Message
from io import BytesIO
from typing import Any

from collector.connectors import HttpResponse

BASE = "https://example.service-now.com"


def sid(n: int) -> str:
    return f"{n:032x}"


def make_incident(n: int, updated: str, *, mod: int = 1, **extra: Any) -> dict[str, Any]:
    row = {
        "sys_id": sid(n),
        "number": f"INC{n:07d}",
        "short_description": f"Synthetic incident {n}",
        "description": f"Synthetic description {n}",
        "state": "2",
        "priority": "3",
        "sys_created_on": "2026-01-01 00:00:00",
        "sys_updated_on": updated,
        "sys_mod_count": str(mod),
    }
    row.update(extra)
    return row


def make_kb(n: int, updated: str, *, state: str = "published", version: str = "1.0", **extra: Any) -> dict[str, Any]:
    row = {
        "sys_id": sid(n),
        "number": f"KB{n:07d}",
        "short_description": f"Synthetic article {n}",
        "workflow_state": state,
        "version": version,
        "kb_knowledge_base": sid(9000),
        "text": f"<h2>Steps</h2><p>Restart the synthetic service {n}.</p><ul><li>One</li><li>Two</li></ul>",
        "sys_created_on": "2026-01-01 00:00:00",
        "sys_updated_on": updated,
        "sys_mod_count": "0",
    }
    row.update(extra)
    return row


def _cond(row: dict[str, Any], clause: str) -> bool:
    for op in (">=", "<=", "!=", ">", "<", "="):
        if op in clause:
            field, value = clause.split(op, 1)
            have = str(row.get(field, ""))
            return {
                ">=": have >= value,
                "<=": have <= value,
                "!=": have != value,
                ">": have > value,
                "<": have < value,
                "=": have == value,
            }[op]
    raise AssertionError(f"unsupported clause {clause!r}")


class FakeServiceNow:
    """GET-only fake. `hidden` rows are omitted from results (ACL) but never from nothing else."""

    def __init__(self, tables: dict[str, list[dict[str, Any]]], *, hidden: set[str] | None = None) -> None:
        self.tables = tables
        self.hidden = hidden or set()
        self.requests: list[urllib.request.Request] = []
        self.queries: list[str] = []
        self.limits: list[int] = []
        self.fail_with: Callable[[int], int | None] | None = None
        self.omit_total = False
        self.total_override: int | None = None

    def __call__(self, req: urllib.request.Request, timeout: int) -> HttpResponse:
        self.requests.append(req)
        if req.get_method() != "GET":
            raise AssertionError(f"non-GET request {req.get_method()}")
        status = self.fail_with(len(self.requests)) if self.fail_with else None
        if status is not None:
            headers = Message()
            headers["Retry-After"] = "1"
            raise urllib.error.HTTPError(req.full_url, status, "err", headers, BytesIO(b'{"error":{}}'))
        parsed = urllib.parse.urlparse(req.full_url)
        qs = urllib.parse.parse_qs(parsed.query)
        assert qs.get("sysparm_display_value") == ["false"], qs
        parts = parsed.path.split("/")
        assert parts[:4] == ["", "api", "now", "table"], parsed.path
        table = parts[4]
        rows = [r for r in self.tables.get(table, []) if r["sys_id"] not in self.hidden]
        if len(parts) == 6:
            match = [r for r in rows if r["sys_id"] == parts[5]]
            if not match:
                raise urllib.error.HTTPError(req.full_url, 404, "nf", Message(), BytesIO(b"{}"))
            return HttpResponse(body=json.dumps({"result": match[0]}).encode())
        query = qs.get("sysparm_query", [""])[0]
        self.queries.append(query)
        limit = int(qs["sysparm_limit"][0])
        self.limits.append(limit)
        order: list[str] = []
        for clause in [c for c in query.split("^") if c]:
            if clause.startswith("ORDERBY"):
                order.append(clause[len("ORDERBY") :])
            else:
                rows = [r for r in rows if _cond(r, clause)]
        rows = sorted(rows, key=lambda r: tuple(str(r.get(f, "")) for f in (order or ["sys_id"])))
        headers = {} if self.omit_total else {"x-total-count": str(self.total_override or len(rows))}
        return HttpResponse(body=json.dumps({"result": rows[:limit]}).encode(), headers=headers)
