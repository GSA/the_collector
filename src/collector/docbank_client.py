"""Minimal stdlib client for a docbank vault's public HTTP API (the endpoints the publisher needs).

Only documented, source-neutral routes are used: uploads, content replacement, node move, path lookup, and
provenance version lookup. Redirects are never followed and a plain-HTTP URL is accepted only for loopback, so the
API key never leaves the host in the clear.
"""

from __future__ import annotations

import http.client
import ipaddress
import json
import mimetypes
import re
import urllib.parse
import uuid
from dataclasses import dataclass
from typing import Any

from collector.constants import (
    DOCBANK_API_KEY_HEADER,
    DOCBANK_API_PREFIX,
    DOCBANK_BLOB_HASH_HEADER,
    DOCBANK_BLOB_SIZE_HEADER,
    DOCBANK_LOOKUP_PAGE_SIZE,
    DOCBANK_PROVENANCE_HEADER,
    DOCBANK_REQUEST_TIMEOUT_SECONDS,
)

_MIME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9!#$&^_.+-]*/[A-Za-z0-9][A-Za-z0-9!#$&^_.+-]*$")


class DocbankError(RuntimeError):
    """The vault answered with an error status (the request definitely did not commit)."""

    def __init__(self, status: int, code: str, detail: str) -> None:
        super().__init__(f"docbank {status} {code}: {detail}")
        self.status = status
        self.code = code
        self.detail = detail


class DocbankTransportError(RuntimeError):
    """No usable answer (timeout, reset, bad body): a write may or may not have committed. Reconcile first."""


@dataclass(frozen=True)
class Node:
    id: int
    revision: int
    path: str | None
    kind: str
    blob_hash: str | None
    current_version_id: str | None
    trashed: bool


def _is_loopback(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _node(doc: dict[str, Any]) -> Node:
    return Node(
        id=doc["id"],
        revision=doc["revision"],
        path=doc.get("path"),
        kind=doc["kind"],
        blob_hash=doc.get("blob_hash"),
        current_version_id=doc.get("current_version_id"),
        trashed=bool(doc.get("trashed_at")),
    )


def safe_mime(mime: str | None) -> str:
    """A MIME type docbank will accept as a file Content-Type, else octet-stream."""
    if mime and _MIME_RE.fullmatch(mime):
        return mime
    return "application/octet-stream"


def guess_upload_mime(filename: str) -> str:
    return safe_mime(mimetypes.guess_type(filename)[0])


class DocbankClient:
    def __init__(self, base_url: str, api_key: str, *, timeout: float = DOCBANK_REQUEST_TIMEOUT_SECONDS) -> None:
        parts = urllib.parse.urlsplit(base_url.strip())
        if parts.scheme not in ("http", "https") or not parts.hostname:
            raise DocbankError(0, "bad_url", f"docbank URL must be http(s)://host[:port], got {base_url!r}")
        if parts.scheme == "http" and not _is_loopback(parts.hostname):
            raise DocbankError(0, "insecure_url", "plain http is only allowed for a loopback docbank; use https")
        if parts.query or parts.fragment or parts.path.strip("/"):
            raise DocbankError(0, "bad_url", "docbank URL must not carry a path, query, or fragment")
        if not api_key or any(c in api_key for c in "\r\n"):
            raise DocbankError(0, "bad_key", "docbank API key is empty or malformed")
        self._scheme = parts.scheme
        self._host = parts.hostname
        self._port = parts.port
        self._key = api_key
        self._timeout = timeout

    def _connection(self) -> http.client.HTTPConnection:
        cls = http.client.HTTPSConnection if self._scheme == "https" else http.client.HTTPConnection
        return cls(self._host, self._port, timeout=self._timeout)

    def request(
        self,
        method: str,
        path: str,
        *,
        query: dict[str, str] | None = None,
        headers: dict[str, str] | None = None,
        body: bytes | None = None,
        json_body: Any = None,
    ) -> tuple[int, dict[str, str], Any]:
        """Send one request and return (status, headers, parsed JSON or None). Raises DocbankError on 4xx/5xx."""
        target = DOCBANK_API_PREFIX + path
        if query:
            target += "?" + urllib.parse.urlencode(query)
        send = {DOCBANK_API_KEY_HEADER: self._key, **(headers or {})}
        if json_body is not None:
            body = json.dumps(json_body).encode("utf-8")
            send["Content-Type"] = "application/json"
        conn = self._connection()
        try:
            conn.request(method, target, body=body, headers=send)
            resp = conn.getresponse()
            raw = resp.read()
            status = resp.status
            resp_headers = {k.lower(): v for k, v in resp.getheaders()}
        except (OSError, http.client.HTTPException) as exc:
            raise DocbankTransportError(f"{method} {path}: {exc}") from exc
        finally:
            conn.close()
        doc: Any = None
        if raw:
            try:
                doc = json.loads(raw)
            except ValueError as exc:
                raise DocbankTransportError(f"{method} {path}: unreadable response body (status {status})") from exc
        if status >= 400:
            problem = doc if isinstance(doc, dict) else {}
            raise DocbankError(status, str(problem.get("code", "")), str(problem.get("detail", "")))
        return status, resp_headers, doc

    def vault_id(self) -> str:
        return self.request("GET", "/vault")[2]["vault_id"]

    def find_versions(self, source_kind: str, source_description: str) -> list[dict[str, Any]]:
        """Every version bound to a fact with exactly this kind and description (trashed nodes included)."""
        items: list[dict[str, Any]] = []
        offset = 0
        while True:
            doc = self.request(
                "GET",
                "/provenance/versions",
                query={
                    "source_kind": source_kind,
                    "source_description": source_description,
                    "limit": str(DOCBANK_LOOKUP_PAGE_SIZE),
                    "offset": str(offset),
                },
            )[2]
            items.extend(doc["items"])
            offset += len(doc["items"])
            if not doc["items"] or offset >= doc["total"]:
                return items

    def node_facts(self, node_id: int) -> list[dict[str, Any]]:
        """Origin facts on a node (newest ingest first), including superseded ones."""
        items: list[dict[str, Any]] = []
        offset = 0
        while True:
            doc = self.request(
                "GET",
                f"/nodes/{node_id}/provenance",
                query={"limit": str(DOCBANK_LOOKUP_PAGE_SIZE), "offset": str(offset)},
            )[2]
            items.extend(doc["items"])
            offset += len(doc["items"])
            if not doc["items"] or offset >= doc["total"]:
                return items

    def get_node(self, node_id: int) -> Node | None:
        """The live node, or None when it is gone or in the trash."""
        try:
            node = _node(self.request("GET", f"/nodes/{node_id}")[2])
        except DocbankError as exc:
            if exc.status == 404:
                return None
            raise
        return None if node.trashed else node

    def node_at(self, path: str) -> Node | None:
        try:
            return _node(self.request("GET", "/path", query={"path": path})[2])
        except DocbankError as exc:
            if exc.status == 404:
                return None
            raise

    def ensure_dir(self, path: str) -> None:
        """Create `path` and any missing parents; fail when a file occupies a segment."""
        if path == "/":
            return
        existing = self.node_at(path)
        if existing is not None:
            if existing.kind != "dir":
                raise DocbankError(409, "not_dir", f"{path} is occupied by a file")
            return
        self.ensure_dir(path.rsplit("/", 1)[0] or "/")
        try:
            self.request("POST", "/path/mkdir", json_body={"path": path})
        except DocbankError as exc:
            if exc.status != 409:
                raise
            made = self.node_at(path)
            if made is None or made.kind != "dir":
                raise

    def upload(
        self, parent_path: str, name: str, data: bytes, sha256: str, mime: str, provenance: dict[str, str]
    ) -> tuple[int, Node]:
        """POST /uploads. Returns (HTTP status: 201 new node, 200 converged on an existing node, node)."""
        boundary = f"collector-{uuid.uuid4().hex}"
        head = (
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="file"; filename="{name}"\r\n'
            f"Content-Type: {safe_mime(mime)}\r\n\r\n"
        ).encode()
        body = head + data + f"\r\n--{boundary}--\r\n".encode()
        status, _, doc = self.request(
            "POST",
            "/uploads",
            query={"parent_path": parent_path, "name": name},
            headers={
                "Content-Type": f"multipart/form-data; boundary={boundary}",
                DOCBANK_BLOB_HASH_HEADER: sha256,
                DOCBANK_BLOB_SIZE_HEADER: str(len(data)),
                DOCBANK_PROVENANCE_HEADER: json.dumps(provenance, separators=(",", ":")),
            },
            body=body,
        )
        return status, _node(doc["node"])

    def replace_content(
        self, node_id: int, revision: int, data: bytes, sha256: str, mime: str, provenance: dict[str, str]
    ) -> Node:
        """PUT /nodes/{id}/content under If-Match. A stale revision raises DocbankError(412)."""
        _, _, doc = self.request(
            "PUT",
            f"/nodes/{node_id}/content",
            headers={
                "If-Match": f'"{revision}"',
                "Content-Type": safe_mime(mime),
                DOCBANK_BLOB_HASH_HEADER: sha256,
                DOCBANK_BLOB_SIZE_HEADER: str(len(data)),
                DOCBANK_PROVENANCE_HEADER: json.dumps(provenance, separators=(",", ":")),
            },
            body=data,
        )
        return _node(doc["node"])

    def move(self, node_id: int, revision: int, dest_path: str) -> Node:
        """Rename and/or move an existing node (metadata only). Never creates a second node."""
        _, _, doc = self.request(
            "PATCH", f"/nodes/{node_id}", headers={"If-Match": f'"{revision}"'}, json_body={"dest_path": dest_path}
        )
        return _node(doc)
