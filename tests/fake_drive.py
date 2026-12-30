"""Synthetic in-memory Google Drive v3 API for inventory tests (GET only, paginated, no real data)."""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

FOLDER = "application/vnd.google-apps.folder"
SHORTCUT = "application/vnd.google-apps.shortcut"
DOC = "application/vnd.google-apps.document"
EXPORT_TOO_LARGE_BODY = json.dumps(
    {
        "error": {
            "code": 403,
            "message": "This file is too large to be exported.",
            "errors": [
                {
                    "message": "This file is too large to be exported.",
                    "domain": "global",
                    "reason": "exportSizeLimitExceeded",
                }
            ],
        }
    }
)


def meta(file_id: str, name: str, **kw: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "id": file_id,
        "name": name,
        "mimeType": kw.pop("mimeType", "application/pdf"),
        "ownedByMe": True,
        "trashed": False,
        "owners": [{"displayName": "Owner One", "emailAddress": "owner.one@example.test"}],
        "webViewLink": f"https://drive.example.test/file/{file_id}",
    }
    base.update(kw)
    return base


class FakeDrive:
    PAGE = 2

    def __init__(self) -> None:
        self.files: dict[str, dict[str, Any]] = {}
        self.drives: dict[str, str] = {}
        self.log: list[dict[str, Any]] = []
        self.calls: list[tuple[str, str]] = []
        self.fail_list_after: int | None = None
        self.bad_tokens: set[str] = set()
        self.denied: set[str] = set()
        self.contents: dict[str, bytes] = {}
        self.exports: dict[tuple[str, str], bytes] = {}
        self.export_denied: set[str] = set()  # Drive's permanent "too large to be exported" refusal
        self.export_failures: dict[str, tuple[int, str]] = {}  # any other export refusal: status and raw body
        self.media_hook: Any = None
        self.changes_failures: list[int] = []  # HTTP statuses returned by successive /changes calls, then success
        # One entry per upcoming request: an exception is raised as a transport failure, None lets it through.
        self.transport_failures: list[BaseException | None] = []

    # -- mutation helpers (simulate upstream activity) --
    def put(self, m: dict[str, Any]) -> None:
        self.files[m["id"]] = m
        self.log.append(
            {
                "changeType": "file",
                "fileId": m["id"],
                "removed": False,
                "file": dict(m),
                **({"driveId": m["driveId"]} if m.get("driveId") else {}),
            }
        )

    def remove(self, file_id: str) -> None:
        self.files.pop(file_id, None)
        self.log.append({"changeType": "file", "fileId": file_id, "removed": True})

    # -- HTTP --
    def opener(self, req: urllib.request.Request, timeout: int) -> bytes:
        self.calls.append((req.get_method(), req.full_url))
        assert req.get_method() == "GET"
        assert req.get_header("Authorization") == "Bearer synthetic-token"
        if self.transport_failures and (failure := self.transport_failures.pop(0)) is not None:
            raise failure
        parsed = urllib.parse.urlparse(req.full_url)
        qs = {k: v[0] for k, v in urllib.parse.parse_qs(parsed.query).items()}
        path = parsed.path.removeprefix("/drive/v3")
        if path == "/files":
            return self._list(qs)
        if path.startswith("/files/") and path.endswith("/export"):
            return self._export(path.split("/")[2], qs)
        if path.startswith("/files/") and qs.get("alt") == "media":
            return self._media(path.split("/")[2])
        if path.startswith("/files/"):
            fid = path.split("/")[2]
            if fid in self.denied or fid not in self.files:
                return self._http(404 if fid not in self.denied else 403, "not found")
            return json.dumps(self.files[fid]).encode()
        if path == "/drives":
            return json.dumps({"drives": [{"id": i, "name": n} for i, n in self.drives.items()]}).encode()
        if path.startswith("/drives/"):
            did = path.split("/")[2]
            if did in self.denied or did not in self.drives:
                return self._http(404, "no such drive")
            return json.dumps({"id": did, "name": self.drives[did]}).encode()
        if path == "/changes/startPageToken":
            return json.dumps({"startPageToken": str(len(self.log))}).encode()
        if path == "/changes":
            return self._changes(qs)
        return self._http(404, "unknown route")

    def _media(self, fid: str) -> bytes:
        if fid in self.denied or fid not in self.files:
            return self._http(404 if fid not in self.denied else 403, "not found")
        if self.media_hook:
            self.media_hook(fid)
        return self.contents[fid]

    def _export(self, fid: str, qs: dict[str, str]) -> bytes:
        if fid in self.export_denied:
            return self._http(403, EXPORT_TOO_LARGE_BODY)
        if fid in self.export_failures:
            return self._http(*self.export_failures[fid])
        if fid in self.denied or fid not in self.files:
            return self._http(404, "not found")
        if self.media_hook:
            self.media_hook(fid)
        if (fid, qs["mimeType"]) not in self.exports:
            return self._http(404, "no such export")
        return self.exports[(fid, qs["mimeType"])]

    def _http(self, code: int, body: str) -> bytes:
        raise urllib.error.HTTPError("https://x", code, body, {}, __import__("io").BytesIO(body.encode()))  # type: ignore[arg-type]

    def _matches(self, m: dict[str, Any], qs: dict[str, str]) -> bool:
        q = qs.get("q", "")
        if " in parents" in q:
            parent = q.split("'")[1]
            if parent in self.denied:
                self._http(403, "forbidden")
            if parent not in (m.get("parents") or []):
                return False
            return not ("trashed = false" in q and m.get("trashed"))
        if qs.get("corpora") == "drive":
            return m.get("driveId") == qs["driveId"]
        if m.get("driveId"):
            return False
        q = qs.get("q", "")
        if "sharedWithMe" in q:
            if "' in owners" in q:
                email = q.split("' in owners")[0].rsplit("'", 1)[1]
                if email not in [o["emailAddress"] for o in m.get("owners") or []]:
                    return False
            if "name contains" in q:  # Drive matches word prefixes, so a bare word is not a suffix match
                raise AssertionError("shared-with-me listings must not filter by name server-side")
            if "mimeType = '" in q and m.get("mimeType") != q.split("mimeType = '")[1].split("'")[0]:
                return False
            return not m.get("ownedByMe", True) and not (m.get("trashed") and "trashed = false" in q)
        if "'me' in owners" in q:
            return bool(m.get("ownedByMe", True))
        return True

    def _list(self, qs: dict[str, str]) -> bytes:
        # The My Drive root is addressable by ID but is not part of any listing.
        rows = [m for fid, m in sorted(self.files.items()) if fid != "rootid" and self._matches(m, qs)]
        start = int(qs.get("pageToken") or 0)
        if self.fail_list_after is not None and start >= self.fail_list_after:
            return self._http(500, "backend error")
        page = rows[start : start + self.PAGE]
        out: dict[str, Any] = {"files": page}
        if start + self.PAGE < len(rows):
            out["nextPageToken"] = str(start + self.PAGE)
        return json.dumps(out).encode()

    def _changes(self, qs: dict[str, str]) -> bytes:
        if self.changes_failures:
            return self._http(self.changes_failures.pop(0), "transient")
        token = qs["pageToken"]
        if token in self.bad_tokens:
            return self._http(410, "token expired")
        start = int(token)
        if qs.get("driveId"):
            rel = [
                c
                for c in self.log
                if c.get("driveId") == qs["driveId"] or (c.get("removed") and c["fileId"] in self.files)
            ]
        else:
            rel = self.log
        # Pagination is over the whole log so tokens stay simple; filter after slicing.
        chunk = self.log[start : start + self.PAGE]
        if qs.get("driveId"):
            chunk = [c for c in chunk if c.get("driveId") == qs["driveId"] or c.get("removed")]
        else:
            chunk = [c for c in chunk if not c.get("driveId")]
        out: dict[str, Any] = {"changes": chunk}
        nxt = start + self.PAGE
        if nxt < len(self.log):
            out["nextPageToken"] = str(nxt)
        else:
            out["newStartPageToken"] = str(len(self.log))
        del rel
        return json.dumps(out).encode()
