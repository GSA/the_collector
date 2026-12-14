"""Synthetic in-memory ServiceNow Table API for connector tests (no network, no real data)."""

from __future__ import annotations

import hashlib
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


def make_problem(n: int, updated: str, *, mod: int = 1, **extra: Any) -> dict[str, Any]:
    row = make_incident(n, updated, mod=mod, **extra)
    row["number"] = f"PRB{n:07d}"
    row["short_description"] = f"Synthetic problem {n}"
    return row


def make_change(n: int, updated: str, *, mod: int = 1, **extra: Any) -> dict[str, Any]:
    row = make_incident(n, updated, mod=mod, **extra)
    row["number"] = f"CHG{n:07d}"
    row["short_description"] = f"Synthetic change {n}"
    return row


def make_journal(
    n: int, parent: dict[str, Any], table: str, element: str, value: str, created: str, **extra: Any
) -> dict[str, Any]:
    row = {
        "sys_id": sid(n),
        "name": table,
        "element": element,
        "element_id": parent["sys_id"],
        "value": value,
        "sys_created_on": created,
        "sys_created_by": "synthetic.user",
        "sys_updated_on": created,
    }
    row.update(extra)
    return row


def make_approval(n: int, parent: dict[str, Any], state: str, updated: str, **extra: Any) -> dict[str, Any]:
    row = {
        "sys_id": sid(n),
        "sysapproval": parent["sys_id"],
        "approver": sid(8000 + n),
        "state": state,
        "comments": "",
        "sys_created_on": "2026-01-01 00:00:00",
        "sys_updated_on": updated,
    }
    row.update(extra)
    return row


def make_attachment_row(
    n: int,
    parent: dict[str, Any],
    table: str,
    name: str,
    data: bytes,
    *,
    updated: str = "2026-03-01 09:00:00",
    **extra: Any,
) -> dict[str, Any]:
    row = {
        "sys_id": sid(n),
        "table_name": table,
        "table_sys_id": parent["sys_id"],
        "file_name": name,
        "content_type": "application/octet-stream",
        "size_bytes": str(len(data)),
        "hash": hashlib.sha256(data).hexdigest(),
        "sys_created_on": updated,
        "sys_updated_on": updated,
    }
    row.update(extra)
    return row


def make_ci(n: int, cls: str, updated: str, *, mod: int = 1, **extra: Any) -> dict[str, Any]:
    row = {
        "sys_id": sid(n),
        "name": f"synthetic-ci-{n}",
        "sys_class_name": cls,
        "operational_status": "1",
        "install_status": "1",
        "sys_created_on": "2026-01-01 00:00:00",
        "sys_updated_on": updated,
        "sys_mod_count": str(mod),
    }
    row.update(extra)
    return row


def make_rel(n: int, parent: dict[str, Any], child: dict[str, Any], updated: str, *, mod: int = 1) -> dict[str, Any]:
    return {
        "sys_id": sid(n),
        "parent": parent["sys_id"],
        "child": child["sys_id"],
        "type": sid(7000),
        "sys_created_on": "2026-01-01 00:00:00",
        "sys_updated_on": updated,
        "sys_mod_count": str(mod),
    }


_OPS = (">=", "<=", "!=", ">", "<", "=")


def _cond(row: dict[str, Any], clause: str, lookup: Callable[[dict[str, Any], str], Any] | None = None) -> bool:
    get = lookup or (lambda r, f: r.get(f, ""))
    if not any(op in clause for op in _OPS):
        field, _, values = clause.partition("IN")
        return str(get(row, field)) in values.split(",")
    for op in _OPS:
        if op in clause:
            field, value = clause.split(op, 1)
            have = str(get(row, field))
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
        self.denied: set[str] = set()  # tables whose reads return HTTP 403
        self.count_hidden = False  # count hidden rows in X-Total-Count (a row-level ACL drop)
        self.files: dict[str, bytes] = {}  # attachment sys_id -> served bytes
        self.downloads: list[str] = []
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
        parts = parsed.path.split("/")
        if parts[:4] == ["", "api", "now", "attachment"]:
            assert parts[5:] == ["file"], parsed.path
            self.downloads.append(parts[4])
            if parts[4] not in self.files:
                raise urllib.error.HTTPError(req.full_url, 403, "denied", Message(), BytesIO(b"{}"))
            return HttpResponse(body=self.files[parts[4]], headers={"content-type": "application/octet-stream"})
        assert qs.get("sysparm_display_value") == ["false"], qs
        assert parts[:4] == ["", "api", "now", "table"], parsed.path
        table = parts[4]
        if table in self.denied:
            raise urllib.error.HTTPError(req.full_url, 403, "denied", Message(), BytesIO(b'{"error":{}}'))
        all_rows = list(self.tables.get(table, []))
        rows = [r for r in all_rows if r["sys_id"] not in self.hidden]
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
                rows = [r for r in rows if _cond(r, clause, self._lookup)]
                all_rows = [r for r in all_rows if _cond(r, clause, self._lookup)]
        rows = sorted(rows, key=lambda r: tuple(str(r.get(f, "")) for f in (order or ["sys_id"])))
        total = len(all_rows) if self.count_hidden else len(rows)
        headers = {} if self.omit_total else {"x-total-count": str(self.total_override or total)}
        return HttpResponse(body=json.dumps({"result": rows[:limit]}).encode(), headers=headers)

    def _lookup(self, row: dict[str, Any], field: str) -> Any:
        """Field value, resolving one `reference.field` dot-walk through the cmdb_ci table."""
        if "." in field:
            ref, _, leaf = field.partition(".")
            target = next((c for c in self.tables.get("cmdb_ci", []) if c["sys_id"] == row.get(ref)), {})
            return target.get(leaf, "")
        return row.get(field, "")
