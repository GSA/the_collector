"""Synthetic in-memory Google Chat v1 API (GET only, paginated, no real data)."""

from __future__ import annotations

import io
import json
import re
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

SPACE = "spaces/AAAAEXAMPLE1"
DM = "spaces/AAAAEXAMPLE2"
TOKEN = "synthetic-token"


def space(name: str = SPACE, *, threading: str = "THREADED_MESSAGES", kind: str = "SPACE", **kw: Any) -> dict[str, Any]:
    return {
        "name": name,
        "displayName": kw.pop("displayName", "Synthetic Room"),
        "spaceType": kind,
        "spaceThreadingState": threading,
        **kw,
    }


def message(
    space_name: str,
    mid: str,
    created: str,
    text: str,
    *,
    thread: str | None = None,
    sender: str = "users/100001",
    **kw: Any,
) -> dict[str, Any]:
    msg: dict[str, Any] = {
        "name": f"{space_name}/messages/{mid}",
        "createTime": created,
        "text": text,
        "sender": {"name": sender, "type": "HUMAN"},
    }
    if thread:
        msg["thread"] = {"name": f"{space_name}/threads/{thread}"}
    msg.update(kw)
    return msg


def upload(name: str, resource: str, content_type: str = "text/plain") -> dict[str, Any]:
    return {
        "name": f"att/{resource}",
        "contentName": name,
        "contentType": content_type,
        "source": "UPLOADED_CONTENT",
        "attachmentDataRef": {"resourceName": resource},
        "downloadUri": "https://chat.example.test/signed?sig=volatile",
    }


def drive_attachment(file_id: str, name: str = "plan.pdf") -> dict[str, Any]:
    return {
        "name": f"att/{file_id}",
        "contentName": name,
        "contentType": "application/pdf",
        "source": "DRIVE_FILE",
        "driveDataRef": {"driveFileId": file_id},
    }


class FakeChat:
    PAGE = 2

    def __init__(self) -> None:
        self.spaces: dict[str, dict[str, Any]] = {}
        self.messages: dict[str, list[dict[str, Any]]] = {}
        self.members: dict[str, list[dict[str, Any]]] = {}
        self.media: dict[str, bytes] = {}
        self.events: dict[str, list[dict[str, Any]]] = {}  # space -> spaceEvents payloads
        self.space_events_status: int | None = None  # force HTTP status on spaceEvents (404 = no Chat app)
        self.members_status: int | None = None
        self.failures: list[int] = []  # statuses for successive calls, then success
        self.calls: list[tuple[str, str]] = []

    def add(self, name: str, **kw: Any) -> None:
        self.spaces[name] = space(name, **kw)
        self.messages.setdefault(name, [])

    def post(self, msg: dict[str, Any]) -> None:
        self.messages[msg["name"].split("/messages/")[0]].append(msg)

    def paths(self) -> list[str]:
        return [urllib.parse.urlparse(url).path for _m, url in self.calls]

    def _http(self, code: int, body: str = "error") -> bytes:
        raise urllib.error.HTTPError("https://x", code, body, {}, io.BytesIO(body.encode()))  # type: ignore[arg-type]

    def opener(self, req: urllib.request.Request, timeout: int) -> bytes:
        self.calls.append((req.get_method(), req.full_url))
        assert req.get_method() == "GET"
        assert req.get_header("Authorization") == f"Bearer {TOKEN}"
        if self.failures:
            return self._http(self.failures.pop(0), "transient")
        parsed = urllib.parse.urlparse(req.full_url)
        qs = {k: v[0] for k, v in urllib.parse.parse_qs(parsed.query).items()}
        path = urllib.parse.unquote(parsed.path).removeprefix("/v1")
        if path.startswith("/media/"):
            assert qs.get("alt") == "media"
            resource = path.removeprefix("/media/")
            return self.media[resource] if resource in self.media else self._http(404, "no media")
        if path == "/spaces":
            return self._page(list(self.spaces.values()), "spaces", qs, lambda r: self._space_type_ok(r, qs))
        parts = path.strip("/").split("/")
        space_name = "/".join(parts[:2])
        if space_name not in self.spaces:
            return self._http(404, "no such space")
        rest = parts[2:]
        if not rest:
            return json.dumps(self.spaces[space_name]).encode()
        if rest == ["messages"]:
            return self._list_messages(space_name, qs)
        if rest[0] == "messages" and len(rest) == 2:
            found = [m for m in self.messages[space_name] if m["name"] == path.strip("/")]
            return json.dumps(found[0]).encode() if found else self._http(404, "no message")
        if rest == ["members"]:
            if self.members_status:
                return self._http(self.members_status, "forbidden")
            return self._page(self.members.get(space_name, []), "memberships", qs)
        if rest == ["spaceEvents"]:
            if self.space_events_status:
                return self._http(self.space_events_status, "Google Chat app not found")
            return self._space_events(space_name, qs)
        return self._http(404, "unknown route")

    @staticmethod
    def _space_type_ok(row: dict[str, Any], qs: dict[str, str]) -> bool:
        match = re.search(r'space_type = "(\w+)"', qs.get("filter", ""))
        return match is None or row.get("spaceType") == match.group(1)

    def _page(self, rows: list[Any], key: str, qs: dict[str, str], keep: Any = None) -> bytes:
        rows = [r for r in rows if keep is None or keep(r)]
        start = int(qs.get("pageToken") or 0)
        size = min(int(qs.get("pageSize") or self.PAGE), self.PAGE)
        out: dict[str, Any] = {key: rows[start : start + size]}
        if start + size < len(rows):
            out["nextPageToken"] = str(start + size)
        return json.dumps(out).encode()

    def _list_messages(self, space_name: str, qs: dict[str, str]) -> bytes:
        flt = qs.get("filter", "")
        rows = list(self.messages[space_name])
        for op, ts in re.findall(r'createTime ([<>]) "([^"]+)"', flt):
            rows = [m for m in rows if (m["createTime"] > ts if op == ">" else m["createTime"] < ts)]
        thread = re.search(r'thread\.name = "([^"]+)"', flt)
        if thread:
            rows = [m for m in rows if (m.get("thread") or {}).get("name") == thread.group(1)]
        if qs.get("showDeleted") != "true":
            rows = [m for m in rows if not m.get("deleteTime")]
        rows.sort(key=lambda m: m["createTime"], reverse=qs.get("orderBy") == "createTime DESC")
        return self._page(rows, "messages", qs)

    def _space_events(self, space_name: str, qs: dict[str, str]) -> bytes:
        wanted = re.search(r'event_types:"([^"]+)"', qs.get("filter", ""))
        rows = [e for e in self.events.get(space_name, []) if wanted and e["eventType"] == wanted.group(1)]
        return self._page(rows, "spaceEvents", qs)
