"""Synthetic Gmail web app and Atlassian REST fakes for inventory tests (GET only, paginated, no real data)."""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any


def http_error(code: int, body: str = "denied") -> urllib.error.HTTPError:
    return urllib.error.HTTPError("https://x", code, body, {}, __import__("io").BytesIO(body.encode()))  # type: ignore[arg-type]


class FakeGmail:
    URL = "https://script.google.com/macros/s/synthetic/exec"

    def __init__(self) -> None:
        self.messages: dict[str, dict[str, Any]] = {}
        self.calls: list[dict[str, str]] = []
        self.fail_get: set[str] = set()

    def add(self, mid: str, internal_date: str, *attachments: tuple[str, str, int, str], thread: str = "t1") -> None:
        self.messages[mid] = {
            "id": mid,
            "thread": thread,
            "internalDate": internal_date,
            "labels": ["INBOX"],
            "subject": "synthetic subject",
            "body": "BODY TEXT MUST NOT BE STORED",
            "attachments": [{"name": n, "mime": m, "size": s, "att": a} for n, m, s, a in attachments],
        }

    def opener(self, req: urllib.request.Request, timeout: int) -> bytes:
        assert req.get_method() == "GET"
        qs = {k: v[0] for k, v in urllib.parse.parse_qs(urllib.parse.urlparse(req.full_url).query).items()}
        self.calls.append(qs)
        action = qs.get("action")
        if action == "whoami":
            return json.dumps({"emailAddress": "mailbox@example.test"}).encode()
        if action == "search":
            ids = sorted(self.messages)
            if "after:" in qs.get("q", ""):
                after = int(qs["q"].split("after:")[1].split(")")[0].split()[0])
                ids = [i for i in ids if int(self.messages[i]["internalDate"]) // 1000 >= after]
            start = int(qs.get("page") or 0)
            page = ids[start : start + 2]
            out: dict[str, Any] = {"messages": [{"id": i} for i in page]}
            if start + 2 < len(ids):
                out["next"] = str(start + 2)
            return json.dumps(out).encode()
        if action == "get":
            if qs["id"] in self.fail_get:
                return json.dumps({"error": "backend error"}).encode()
            return json.dumps(self.messages[qs["id"]]).encode()
        raise AssertionError(f"unexpected action {action}")


class FakeAtlassian:
    BASE = "https://example.atlassian.test"
    WIKI = "https://example.atlassian.test/wiki"

    def __init__(self) -> None:
        self.issues: dict[str, dict[str, Any]] = {}
        self.content: dict[str, dict[str, Any]] = {}
        self.calls: list[str] = []
        self.fail_confluence = False

    def issue(self, key: str, updated: str, *attachments: tuple[str, str, str, int]) -> None:
        self.issues[key] = {
            "key": key,
            "fields": {
                "project": {"key": key.split("-")[0]},
                "updated": updated,
                "attachment": [
                    {
                        "id": i,
                        "filename": n,
                        "mimeType": m,
                        "size": s,
                        "created": "2026-12-01T10:00:00.000+0000",
                        "author": {"displayName": "Writer One"},
                        "content": f"{self.BASE}/secure/attachment/{i}/{n}",
                    }
                    for i, n, m, s in attachments
                ],
            },
        }

    def page(self, cid: str, space: str, title: str, when: str, *, ancestors: tuple[str, ...] = ()) -> None:
        self.content[cid] = {
            "id": cid,
            "type": "page",
            "title": title,
            "space": {"key": space},
            "version": {"number": 3, "when": when},
            "ancestors": [{"id": f"anc-{a}", "title": a} for a in ancestors],
            "history": {"createdBy": {"displayName": "Writer One"}},
            "_links": {"webui": f"/spaces/{space}/pages/{cid}"},
        }

    def attachment(self, cid: str, page_id: str, space: str, title: str, when: str, size: int, media: str) -> None:
        self.content[cid] = {
            "id": cid,
            "type": "attachment",
            "title": title,
            "space": {"key": space},
            "version": {"number": 1, "when": when},
            "container": {"id": page_id},
            "extensions": {"fileSize": size, "mediaType": media},
            "_links": {"download": f"/download/attachments/{page_id}/{title}"},
        }

    def opener(self, req: urllib.request.Request, timeout: int) -> bytes:
        assert req.get_method() == "GET"
        self.calls.append(req.full_url)
        parsed = urllib.parse.urlparse(req.full_url)
        qs = {k: v[0] for k, v in urllib.parse.parse_qs(parsed.query).items()}
        if parsed.path == "/rest/api/3/search/jql":
            jql = qs["jql"]
            project = jql.split("project = ")[1].split()[0].rstrip(")")
            rows = [i for k, i in sorted(self.issues.items()) if k.startswith(project + "-")]
            if "updated >=" in jql:
                stamp = jql.split('updated >= "')[1].split('"')[0]
                rows = [r for r in rows if r["fields"]["updated"][:16].replace("T", " ") >= stamp]
            start = int(qs.get("nextPageToken") or 0)
            batch = rows[start : start + 2]
            out: dict[str, Any] = {"issues": batch, "isLast": start + 2 >= len(rows)}
            if start + 2 < len(rows):
                out["nextPageToken"] = str(start + 2)
            return json.dumps(out).encode()
        if parsed.path == "/wiki/rest/api/content/search":
            if self.fail_confluence:
                raise http_error(500, "backend error")
            cql = qs["cql"]
            kind = cql.split("type = ")[1].split()[0].rstrip(")")
            spaces = cql.split("space IN (")[1].split(")")[0].replace('"', "").split(", ")
            rows = [c for _, c in sorted(self.content.items()) if c["type"] == kind and c["space"]["key"] in spaces]
            if "lastModified >=" in cql:
                stamp = cql.split('lastModified >= "')[1].split('"')[0]
                rows = [r for r in rows if r["version"]["when"][:16].replace("T", " ") >= stamp]
            start = int(qs.get("start", 0))
            limit = int(qs["limit"])
            batch = rows[start : start + limit]
            out = {"results": batch, "_links": {}}
            if start + limit < len(rows):
                out["_links"] = {"next": "more"}
            return json.dumps(out).encode()
        raise AssertionError(f"unexpected path {parsed.path}")
