"""Synthetic in-process docbank HTTP API (the subset the publisher uses), for fast CI runs.

It mirrors the behavior verified against the pinned docbank build by tests/test_docbank_contract.py: uploads converge
on an existing node with identical bytes, `supersedes` must name an active fact on the same node, a stale `If-Match`
returns 412, trashed nodes vanish from node reads but stay in provenance lookups, and a rename onto an existing name
returns 409. Synthetic data only; nothing here talks to a real vault.
"""

from __future__ import annotations

import email.policy
import hashlib
import json
import threading
import urllib.parse
from email.parser import BytesParser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any


class FakeDocbank:
    # serve_forever only notices shutdown() between polls; its 0.5 s default added that wait to every stop().
    POLL_INTERVAL = 0.01

    def __init__(self, api_key: str = "synthetic-key-0123456789abcdef0123456789") -> None:
        self.api_key = api_key
        self.vault_id = "00000000-0000-4000-8000-000000000001"
        self.lock = threading.RLock()
        self.nodes: dict[int, dict[str, Any]] = {1: {"id": 1, "parent": None, "name": "", "kind": "dir", "rev": 1}}
        self.facts: list[dict[str, Any]] = []
        self.counter = 1
        self.requests: list[tuple[str, str]] = []
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), self._handler())
        self.thread = threading.Thread(target=self.server.serve_forever, args=(self.POLL_INTERVAL,), daemon=True)

    # -- lifecycle -------------------------------------------------------------------------------------------
    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.server.server_address[1]}"

    def start(self) -> FakeDocbank:
        self.thread.start()
        return self

    def stop(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)

    # -- test hooks ------------------------------------------------------------------------------------------
    def trash(self, node_id: int) -> None:
        with self.lock:
            self.nodes[node_id]["trashed"] = True

    def writes(self) -> list[tuple[str, str]]:
        return [r for r in self.requests if r[0] in ("POST", "PUT", "PATCH")]

    # -- model -----------------------------------------------------------------------------------------------
    def _next(self) -> int:
        self.counter += 1
        return self.counter

    def _path(self, node: dict[str, Any]) -> str:
        parts: list[str] = []
        cur: dict[str, Any] | None = node
        while cur is not None and cur["parent"] is not None:
            parts.append(cur["name"])
            cur = self.nodes[cur["parent"]]
        return "/" + "/".join(reversed(parts))

    def _view(self, node: dict[str, Any], path: bool = True) -> dict[str, Any]:
        out: dict[str, Any] = {
            "id": node["id"],
            "parent_id": node["parent"],
            "name": node["name"],
            "kind": node["kind"],
            "revision": node["rev"],
            "size": 0,
        }
        if node["kind"] == "file":
            version = node["versions"][-1]
            out.update(blob_hash=version["blob_hash"], current_version_id=version["id"], size=len(version["data"]))
        if node.get("trashed"):
            out["trashed_at"] = "2026-12-01T00:00:00Z"
        elif path:
            out["path"] = self._path(node)
        return out

    def _resolve(self, path: str, create: bool = False) -> dict[str, Any] | None:
        cur = self.nodes[1]
        segments = [s for s in path.split("/") if s]
        for seg in segments:
            if cur["kind"] != "dir":
                raise Problem(422, "not_dir", f"{cur['name']}: not a directory")
            nxt = next(
                (
                    n
                    for n in self.nodes.values()
                    if n["parent"] == cur["id"] and n["name"] == seg and not n.get("trashed")
                ),
                None,
            )
            if nxt is None:
                if not create:
                    return None
                nxt = {"id": self._next(), "parent": cur["id"], "name": seg, "kind": "dir", "rev": 1}
                self.nodes[nxt["id"]] = nxt
            cur = nxt
        return cur

    def _bind(self, node: dict[str, Any], prov: dict[str, Any] | None) -> None:
        if prov is None:
            return
        version = node["versions"][-1]
        same = [
            f
            for f in self.facts
            if f["node"] == node["id"]
            and f["version"] == version["id"]
            and f["source_description"] == prov["source_description"]
            and f["source_kind"] == prov["source_kind"]
            and f["original_path"] == prov["original_path"]
            and f.get("supersedes") == prov.get("supersedes")
            and f["active"]
        ]
        if same:
            return
        sup = prov.get("supersedes")
        if sup is not None:
            target = next((f for f in self.facts if f["identity"] == sup), None)
            if target is None or target["node"] != node["id"] or not target["active"]:
                raise Problem(409, "provenance_mismatch", f"provenance predecessor {sup} does not match")
            target["active"] = False
        self.facts.append(
            {
                "identity": hashlib.sha256(
                    f"{len(self.facts)}|{json.dumps(prov, sort_keys=True)}".encode()
                ).hexdigest(),
                "node": node["id"],
                "version": version["id"],
                "source_kind": prov["source_kind"],
                "source_description": prov["source_description"],
                "original_path": prov["original_path"],
                "supersedes": sup,
                "active": True,
                "observed_at": f"2026-12-01T00:00:{len(self.facts):02d}Z",
                "blob_hash": version["blob_hash"],
            }
        )
        node["rev"] += 1

    def _new_version(self, data: bytes, sha: str) -> dict[str, Any]:
        return {"id": f"00000000-0000-4000-8000-{self._next():012d}", "blob_hash": sha, "data": data}

    # -- handlers --------------------------------------------------------------------------------------------
    def upload(self, query: dict[str, str], headers: Any, body: bytes) -> tuple[int, dict[str, Any]]:
        msg = BytesParser(policy=email.policy.default).parsebytes(
            b"Content-Type: " + headers["Content-Type"].encode() + b"\r\n\r\n" + body
        )
        part = next(msg.iter_parts())
        data = part.get_payload(decode=True)
        sha = hashlib.sha256(data).hexdigest()
        if sha != headers["X-Docbank-Blob-Hash"] or len(data) != int(headers["X-Docbank-Blob-Size"]):
            raise Problem(422, "digest_mismatch", "declared digest or size does not match")
        if part.get_filename() != query["name"]:
            raise Problem(422, "validation", "multipart filename must equal requested name")
        prov = json.loads(headers["X-Docbank-Provenance"]) if headers.get("X-Docbank-Provenance") else None
        parent = self._resolve(query["parent_path"], create=True)
        assert parent is not None
        name = query["name"]
        existing = next(
            (
                n
                for n in self.nodes.values()
                if n["parent"] == parent["id"] and n["name"] == name and not n.get("trashed")
            ),
            None,
        )
        if existing is not None and existing["kind"] == "file" and existing["versions"][-1]["blob_hash"] == sha:
            self._bind(existing, prov)
            return 200, {"status": "skipped", "node": self._view(existing, path=False)}
        if existing is not None:
            stem, dot, ext = name.rpartition(".")
            name = f"{stem} (2).{ext}" if dot else f"{name} (2)"
        node = {
            "id": self._next(),
            "parent": parent["id"],
            "name": name,
            "kind": "file",
            "rev": 1,
            "versions": [self._new_version(data, sha)],
        }
        self.nodes[node["id"]] = node
        self._bind(node, prov)
        return 201, {"status": "added", "node": self._view(node, path=False)}

    def replace(self, node_id: int, headers: Any, body: bytes) -> tuple[int, dict[str, Any]]:
        node = self._live(node_id)
        if f'"{node["rev"]}"' != headers["If-Match"].strip() and str(node["rev"]) != headers["If-Match"]:
            raise Problem(412, "stale_revision", f"node {node_id} at revision {node['rev']}")
        sha = hashlib.sha256(body).hexdigest()
        if sha != headers["X-Docbank-Blob-Hash"] or len(body) != int(headers["X-Docbank-Blob-Size"]):
            raise Problem(422, "digest_mismatch", "declared digest or size does not match")
        prov = json.loads(headers["X-Docbank-Provenance"]) if headers.get("X-Docbank-Provenance") else None
        snapshot = ([dict(f) for f in self.facts], node["rev"], list(node["versions"]))
        node["versions"].append(self._new_version(body, sha))
        node["rev"] += 1
        try:
            self._bind(node, prov)
        except Problem:
            self.facts, node["rev"], node["versions"] = snapshot
            raise
        return 200, {"node": self._view(node, path=False)}

    def _live(self, node_id: int) -> dict[str, Any]:
        node = self.nodes.get(node_id)
        if node is None or node.get("trashed"):
            raise Problem(404, "not_found", f"node {node_id}: not found")
        return node

    def move(self, node_id: int, headers: Any, doc: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        node = self._live(node_id)
        if f'"{node["rev"]}"' != headers["If-Match"].strip():
            raise Problem(412, "stale_revision", f"node {node_id} at revision {node['rev']}")
        dest = doc["dest_path"]
        parent_path, _, name = dest.rpartition("/")
        parent = self._resolve(parent_path or "/")
        if parent is None:
            raise Problem(404, "not_found", f"resolving destination parent {parent_path!r}")
        if any(n["parent"] == parent["id"] and n["name"] == name and not n.get("trashed") for n in self.nodes.values()):
            raise Problem(409, "exists", f"destination {dest!r}: name already exists")
        node["parent"], node["name"] = parent["id"], name
        node["rev"] += 1
        return 200, self._view(node, path=False)

    def versions(self, query: dict[str, str]) -> dict[str, Any]:
        found = [
            {
                "provenance_identity": f["identity"],
                "node_id": f["node"],
                "content_version_id": f["version"],
                "blob_hash": f["blob_hash"],
                "original_path": f["original_path"],
                "observed_at": f["observed_at"],
                "active": f["active"],
            }
            for f in self.facts
            if f["source_kind"] == query["source_kind"] and f["source_description"] == query["source_description"]
        ]
        offset, limit = int(query.get("offset", 0)), int(query.get("limit", 100))
        return {"items": found[offset : offset + limit], "total": len(found), "limit": limit, "offset": offset}

    def node_facts(self, node_id: int, query: dict[str, str]) -> dict[str, Any]:
        node = self.nodes.get(node_id)
        if node is None:
            raise Problem(404, "not_found", "node not found")
        items = [
            {
                "identity": f["identity"],
                "node_id": node_id,
                "source_kind": f["source_kind"],
                "source_description": f["source_description"],
                "original_path": f["original_path"],
                "active": f["active"],
                "content_version_id": f["version"],
                **({"supersedes": f["supersedes"]} if f.get("supersedes") else {}),
            }
            for f in reversed(self.facts)
            if f["node"] == node_id
        ]
        return {"items": items, "total": len(items), "limit": 1000, "offset": 0}

    def _handler(self) -> type[BaseHTTPRequestHandler]:
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_args: Any) -> None:
                return

            def _send(self, status: int, doc: Any) -> None:
                raw = json.dumps(doc).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def _dispatch(self) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length) if length else b""
                parts = urllib.parse.urlsplit(self.path)
                query = dict(urllib.parse.parse_qsl(parts.query))
                with outer.lock:
                    outer.requests.append((self.command, parts.path))
                    try:
                        if self.headers.get("X-Api-Key") != outer.api_key:
                            raise Problem(401, "unauthorized", "invalid API key")
                        status, doc = self._route(self.command, parts.path, query, body)
                    except Problem as problem:
                        status, doc = (
                            problem.status,
                            {"status": problem.status, "code": problem.code, "detail": problem.detail},
                        )
                self._send(status, doc)

            def _route(self, method: str, path: str, query: dict[str, str], body: bytes) -> tuple[int, Any]:
                segs = path.removeprefix("/api/v1/").split("/")
                match (method, segs):
                    case ("GET", ["vault"]):
                        return 200, {"vault_id": outer.vault_id}
                    case ("GET", ["restrictions"]):
                        return 200, {"intake_api_only": True, "mcp_tools_limited": False}
                    case ("POST", ["uploads"]):
                        return outer.upload(query, self.headers, body)
                    case ("GET", ["provenance", "versions"]):
                        return 200, outer.versions(query)
                    case ("GET", ["path"]):
                        node = outer._resolve(query["path"])
                        if node is None:
                            raise Problem(404, "not_found", f"path {query['path']!r}: not found")
                        return 200, outer._view(node)
                    case ("POST", ["path", "mkdir"]):
                        target = json.loads(body)["path"]
                        parent_path, _, name = target.rpartition("/")
                        parent = outer._resolve(parent_path or "/")
                        if parent is None:
                            raise Problem(404, "not_found", "parent not found")
                        if outer._resolve(target) is not None:
                            raise Problem(409, "exists", "name already exists")
                        node = {"id": outer._next(), "parent": parent["id"], "name": name, "kind": "dir", "rev": 1}
                        outer.nodes[node["id"]] = node
                        return 201, outer._view(node)
                    case ("GET", ["nodes", node_id]):
                        node = outer.nodes.get(int(node_id))
                        if node is None:
                            raise Problem(404, "not_found", f"node {node_id}: not found")
                        return 200, outer._view(node)
                    case ("PATCH", ["nodes", node_id]):
                        return outer.move(int(node_id), self.headers, json.loads(body))
                    case ("PUT", ["nodes", node_id, "content"]):
                        return outer.replace(int(node_id), self.headers, body)
                    case ("GET", ["nodes", node_id, "provenance"]):
                        return 200, outer.node_facts(int(node_id), query)
                raise Problem(404, "not_found", f"{method} {path}")

            do_GET = do_POST = do_PUT = do_PATCH = _dispatch

        return Handler


class Problem(Exception):
    def __init__(self, status: int, code: str, detail: str) -> None:
        super().__init__(detail)
        self.status, self.code, self.detail = status, code, detail
