"""Tests for KeepAliveHttpOpener, direct GmailRestClient, and Gmail historyId incremental collection."""

from __future__ import annotations

import base64
import contextlib
import http.client
import io
import json
import os
import tempfile
import unittest
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any
from unittest.mock import patch

from collector.bucket import CollectorBucket
from collector.cli import run as cli_run
from collector.connectors import KeepAliveHttpOpener
from collector.connectors.email import (
    EmailConnectorError,
    GmailRestClient,
    GmailWebAppClient,
    parse_gmail_api_message,
)
from collector.constants import GOOGLE_GMAIL_READONLY_SCOPE
from collector.cursors import CursorStore
from collector.google_auth import GoogleTokenRecord, save_google_token


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode("ascii").rstrip("=")


def _api_message(
    mid: str,
    *,
    subject: str = "Hello",
    body: str = "Plain body",
    history_id: str = "101",
    internal_date: str = "1700000000000",
    attachment_id: str | None = None,
) -> dict[str, Any]:
    parts: list[dict[str, Any]] = [
        {"mimeType": "text/plain", "body": {"data": _b64url(body.encode("utf-8"))}},
    ]
    if attachment_id:
        parts.append(
            {
                "filename": "report.txt",
                "mimeType": "text/plain",
                "body": {"attachmentId": attachment_id, "size": 5},
            }
        )
    return {
        "id": mid,
        "threadId": f"thr-{mid}",
        "internalDate": internal_date,
        "historyId": history_id,
        "labelIds": ["INBOX"],
        "payload": {
            "mimeType": "multipart/mixed",
            "headers": [
                {"name": "From", "value": "alice@example.org"},
                {"name": "To", "value": "bob@example.org"},
                {"name": "Subject", "value": subject},
                {"name": "Date", "value": "Tue, 14 Nov 2023 22:13:20 +0000"},
            ],
            "parts": parts,
        },
    }


class GmailHistoryTests(unittest.TestCase):
    def test_keepalive_opener_reuses_connection_and_reconnects_on_drop(self) -> None:
        created = 0
        calls = 0

        class _FakeResp:
            def __init__(self, payload: bytes) -> None:
                self.status = 200
                self.reason = "OK"
                self.headers = http.client.HTTPMessage()
                self.will_close = False
                self._payload = payload

            def getheader(self, name: str, default: str | None = None) -> str | None:
                return default

            def read(self) -> bytes:
                return self._payload

        class _FakeConn:
            def __init__(self) -> None:
                self.timeout = 60
                self.closed = False
                self.requests = 0

            def request(self, method: str, target: str, headers: dict[str, str]) -> None:
                nonlocal calls
                calls += 1
                self.requests += 1
                if calls == 3:
                    raise http.client.RemoteDisconnected("peer dropped idle socket")

            def getresponse(self) -> _FakeResp:
                return _FakeResp(b'{"ok": true}')

            def close(self) -> None:
                self.closed = True

        def factory(scheme: str, host: str, port: int, timeout: int) -> Any:
            nonlocal created
            created += 1
            return _FakeConn()

        opener = KeepAliveHttpOpener(connection_factory=factory)
        req = urllib.request.Request("https://example.org/test", method="GET")
        self.assertEqual(opener(req, 30), b'{"ok": true}')
        self.assertEqual(opener(req, 30), b'{"ok": true}')
        self.assertEqual(created, 1)

        # 3rd call hits RemoteDisconnected on reused socket -> transparently reconnects and succeeds.
        self.assertEqual(opener(req, 30), b'{"ok": true}')
        self.assertEqual(created, 2)

        with self.assertRaisesRegex(ValueError, "read-only"):
            opener(urllib.request.Request("https://example.org/test", method="POST"), 30)
        opener.close()

    def test_parse_gmail_api_message_normalizes_body_and_attachments(self) -> None:
        parsed = parse_gmail_api_message(_api_message("m1", subject="Status", body="All good", attachment_id="att-1"))
        self.assertEqual(parsed["id"], "m1")
        self.assertEqual(parsed["thread"], "thr-m1")
        self.assertEqual(parsed["subject"], "Status")
        self.assertEqual(parsed["body"], "All good")
        self.assertEqual(
            parsed["attachments"], [{"name": "report.txt", "mime": "text/plain", "size": 5, "att": "att-1"}]
        )

        # Externalized text/plain body part (attachmentId, no filename, no inline data) is fetched via callback.
        ext_raw = {
            "id": "m-ext",
            "threadId": "thr-ext",
            "payload": {
                "mimeType": "multipart/alternative",
                "headers": [{"name": "Subject", "value": "Large body"}],
                "parts": [{"mimeType": "text/plain", "body": {"attachmentId": "body-att-1", "size": 18}}],
            },
        }
        ext_parsed = parse_gmail_api_message(ext_raw, fetch_attachment=lambda aid: f"fetched:{aid}".encode())
        self.assertEqual(ext_parsed["body"], "fetched:body-att-1")
        self.assertEqual(ext_parsed["attachments"], [])

    def test_parse_gmail_api_message_decodes_declared_part_charsets(self) -> None:
        def part(mime: str, data: bytes, content_type: str | None = None) -> dict[str, Any]:
            headers = [{"name": "Content-Type", "value": content_type}] if content_type else []
            return {"mimeType": mime, "headers": headers, "body": {"data": _b64url(data)}}

        def parse(parts: list[dict[str, Any]], payload_type: str = "multipart/alternative") -> dict[str, Any]:
            raw = {"id": "m-cs", "payload": {"mimeType": payload_type, "headers": [], "parts": parts}}
            return parse_gmail_api_message(raw)

        cp1252 = "It\u2019s \u201cquoted\u201d".encode("cp1252")
        parsed = parse([part("text/plain", cp1252, 'text/plain; charset="windows-1252"')])
        self.assertEqual(parsed["body"], "It\u2019s \u201cquoted\u201d")

        latin1_html = "<p>caf\u00e9</p>".encode("latin-1")
        parsed = parse([part("text/html", latin1_html, "text/html; charset=ISO-8859-1")])
        self.assertEqual(parsed["html"], "<p>caf\u00e9</p>")

        # Fetched (attachmentId) text part honours its charset too.
        ext = {
            "id": "m-ext",
            "payload": {
                "mimeType": "multipart/alternative",
                "headers": [],
                "parts": [
                    {
                        "mimeType": "text/plain",
                        "headers": [{"name": "content-type", "value": "text/plain; charset=iso-8859-1"}],
                        "body": {"attachmentId": "a1"},
                    }
                ],
            },
        }
        self.assertEqual(parse_gmail_api_message(ext, fetch_attachment=lambda _aid: b"na\xefve")["body"], "na\u00efve")

        # A part without its own charset inherits the payload Content-Type charset.
        raw = {
            "id": "m-inh",
            "payload": {
                "mimeType": "text/plain",
                "headers": [{"name": "Content-Type", "value": "text/plain; charset=windows-1252"}],
                "body": {"data": _b64url(b"\x93hi\x94")},
            },
        }
        self.assertEqual(parse_gmail_api_message(raw)["body"], "\u201chi\u201d")

        # Missing or unknown charset falls back to UTF-8 with replacement.
        self.assertEqual(parse([part("text/plain", "caf\u00e9".encode())])["body"], "caf\u00e9")
        unknown = parse([part("text/plain", b"ok \xff", "text/plain; charset=no-such-codec")])
        self.assertEqual(unknown["body"], "ok \ufffd")

    def test_webapp_client_maps_message_not_found_to_404_and_halts_on_other_errors(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            bucket = CollectorBucket(Path(tmp) / "bucket")
            bucket.initialize()
            store = CursorStore(bucket)
            failing: dict[str, str] = {}

            def webapp_opener(req: urllib.request.Request, timeout: int) -> bytes:
                qs = urllib.parse.parse_qs(urllib.parse.urlparse(req.full_url).query)
                action = qs["action"][0]
                if action == "whoami":
                    return json.dumps({"emailAddress": "ops@example.org", "historyId": "50"}).encode()
                if action == "search":
                    return json.dumps({"messages": [], "next": None}).encode()
                if action == "history":
                    return json.dumps({"messageIds": ["gone", "w2"], "historyId": "55", "next": None}).encode()
                if action == "get":
                    mid = qs["id"][0]
                    if mid == "gone":
                        err = (
                            "GoogleJsonResponseException: API call to gmail.users.messages.get "
                            "failed with error: Requested entity was not found."
                        )
                        return json.dumps({"error": err}).encode()
                    if mid in failing:
                        return json.dumps({"error": failing[mid]}).encode()
                    return json.dumps(
                        {"id": mid, "thread": "t", "internalDate": "1700000000000", "body": "Body", "attachments": []}
                    ).encode()
                raise AssertionError(action)

            client = GmailWebAppClient(
                webapp_url="https://script.google.com/macros/s/test/exec",
                token_provider=lambda: "tok",
                opener=webapp_opener,
            )
            with self.assertRaises(EmailConnectorError) as ctx:
                client.get_message("gone")
            self.assertEqual(ctx.exception.status, 404)

            client.collect_history(bucket, fallback_query="in:inbox", max_results=5, cursor_store=store)
            report = client.collect_history(bucket, fallback_query="in:inbox", max_results=5, cursor_store=store)
            self.assertEqual(report["mode"], "history")
            self.assertEqual(report["deleted_skipped"], 1)
            self.assertEqual(report["created"], 1)
            self.assertEqual(report["history_id"], "55")

            # Quota/auth style errors are not deletions: they raise without a 404 status.
            failing["w2"] = "Exception: Rate Limit Exceeded"
            with self.assertRaises(EmailConnectorError) as ctx:
                client.get_message("w2")
            self.assertIsNone(ctx.exception.status)

    def test_gmail_rest_collect_history_initial_incremental_expired_and_failure_safety(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bucket = CollectorBucket(tmp_path / "bucket")
            bucket.initialize()
            store = CursorStore(bucket)

            state: dict[str, Any] = {
                "profile_history": "100",
                "history_pages": {},
                "history_404": False,
                "fail_message_id": None,
                "search_ids": ["m1"],
                "messages": {
                    "m1": _api_message("m1", subject="Initial", history_id="100", attachment_id="a1"),
                    "m2": _api_message("m2", subject="Incremental", history_id="120"),
                    "m3": _api_message("m3", subject="After Expiry", history_id="200"),
                },
            }

            def fake_opener(req: urllib.request.Request, timeout: int) -> bytes:
                parsed = urllib.parse.urlparse(req.full_url)
                qs = urllib.parse.parse_qs(parsed.query)
                path = parsed.path
                if path.endswith("/users/me/profile"):
                    prof = {"emailAddress": "ops@example.org", "historyId": state["profile_history"]}
                    return json.dumps(prof).encode()
                if path.endswith("/users/me/history"):
                    if state["history_404"]:
                        raise urllib.error.HTTPError(
                            req.full_url, 404, "Not Found", http.client.HTTPMessage(), io.BytesIO(b"{}")
                        )
                    token = (qs.get("pageToken") or [None])[0]
                    page = state["history_pages"].get(token, {"history": [], "historyId": state["profile_history"]})
                    return json.dumps(page).encode()
                if path.endswith("/users/me/messages"):
                    msgs = [{"id": mid, "threadId": f"thr-{mid}"} for mid in state["search_ids"]]
                    return json.dumps({"messages": msgs}).encode()
                if "/attachments/" in path:
                    return json.dumps({"data": _b64url(b"hello")}).encode()
                if "/users/me/messages/" in path:
                    mid = path.rsplit("/", 1)[-1]
                    if state["fail_message_id"] == mid:
                        raise urllib.error.HTTPError(
                            req.full_url, 500, "Server Error", http.client.HTTPMessage(), io.BytesIO(b"{}")
                        )
                    if mid not in state["messages"]:
                        raise urllib.error.HTTPError(
                            req.full_url, 404, "Not Found", http.client.HTTPMessage(), io.BytesIO(b"{}")
                        )
                    return json.dumps(state["messages"][mid]).encode()
                raise AssertionError(f"unexpected URL: {req.full_url}")

            client = GmailRestClient(token_provider=lambda: "tok-1", opener=fake_opener, retries=0)

            # 1. Initial run: no cursor -> snapshots profile historyId=100, runs bounded fallback query, stores m1.
            r1 = client.collect_history(bucket, fallback_query="newer_than:7d", max_results=10, cursor_store=store)
            self.assertEqual(r1["mode"], "fallback")
            self.assertEqual(r1["fallback_reason"], "initial-cursor")
            self.assertEqual(r1["history_id"], "100")
            self.assertEqual(r1["created"], 1)

            # 2. Failed fetch mid-history must NOT advance the saved historyId cursor.
            state["profile_history"] = "120"
            state["history_pages"] = {
                None: {"history": [{"messagesAdded": [{"message": {"id": "m2"}}]}], "historyId": "120"},
            }
            state["fail_message_id"] = "m2"
            with self.assertRaises(EmailConnectorError):
                client.collect_history(bucket, fallback_query="newer_than:7d", max_results=10, cursor_store=store)
            cursors = [c for c in store.load().values() if c.connector == "gmail"]
            self.assertEqual(cursors[0].history_id, "100")

            # 3. Retry succeeds with a permanently deleted message (404) alongside m2 -> skips 404, advances to 120.
            state["fail_message_id"] = None
            state["history_pages"] = {
                None: {
                    "history": [
                        {"messagesAdded": [{"message": {"id": "m-deleted"}}, {"message": {"id": "m2"}}]},
                    ],
                    "historyId": "120",
                },
            }
            r2 = client.collect_history(bucket, fallback_query="newer_than:7d", max_results=10, cursor_store=store)
            self.assertEqual(r2["mode"], "history")
            self.assertEqual(r2["start_history_id"], "100")
            self.assertEqual(r2["history_id"], "120")
            self.assertEqual(r2["created"], 1)
            self.assertEqual(r2["deleted_skipped"], 1)

            # 4. Expired historyId (HTTP 404) -> falls back to bounded search, stores m3, advances cursor to 200.
            state["profile_history"] = "200"
            state["history_404"] = True
            state["search_ids"] = ["m3"]
            r3 = client.collect_history(bucket, fallback_query="newer_than:7d", max_results=10, cursor_store=store)
            self.assertEqual(r3["mode"], "fallback")
            self.assertEqual(r3["fallback_reason"], "history-expired")
            self.assertEqual(r3["history_id"], "200")
            self.assertEqual(r3["created"], 1)

    def test_webapp_client_history_fallback_and_cli_selection(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bucket = CollectorBucket(tmp_path / "bucket")
            bucket.initialize()
            store = CursorStore(bucket)

            def webapp_opener(req: urllib.request.Request, timeout: int) -> bytes:
                qs = urllib.parse.parse_qs(urllib.parse.urlparse(req.full_url).query)
                action = qs["action"][0]
                if action == "whoami":
                    return json.dumps({"emailAddress": "ops@example.org", "historyId": "50"}).encode()
                if action == "search":
                    return json.dumps({"messages": [{"id": "w1"}], "next": None}).encode()
                if action == "history":
                    return json.dumps({"messageIds": ["w2"], "historyId": "55", "next": None}).encode()
                if action == "get":
                    mid = qs["id"][0]
                    return json.dumps(
                        {
                            "id": mid,
                            "thread": f"t-{mid}",
                            "internalDate": "1700000000000",
                            "historyId": "55",
                            "labels": ["INBOX"],
                            "subject": f"Msg {mid}",
                            "from": "a@example.org",
                            "to": "b@example.org",
                            "date": "Tue, 14 Nov 2023 22:13:20 +0000",
                            "body": "Body",
                            "html": "",
                            "attachments": [],
                        }
                    ).encode()
                raise AssertionError(action)

            web_client = GmailWebAppClient(
                webapp_url="https://script.google.com/macros/s/test/exec",
                token_provider=lambda: "tok",
                opener=webapp_opener,
            )
            first = web_client.collect_history(bucket, fallback_query="in:inbox", max_results=5, cursor_store=store)
            self.assertEqual(first["mode"], "fallback")
            self.assertEqual(first["history_id"], "50")
            second = web_client.collect_history(bucket, fallback_query="in:inbox", max_results=5, cursor_store=store)
            self.assertEqual(second["mode"], "history")
            self.assertEqual(second["history_id"], "55")
            self.assertEqual(second["created"], 1)

            # Verify CLI `email collect --history` routes cleanly when shared google-token.json has gmail.readonly.
            token_path = tmp_path / "google-token.json"
            save_google_token(
                GoogleTokenRecord(
                    access_token="acc",
                    refresh_token="ref",
                    expires_at="2099-01-01T00:00:00Z",
                    scopes=(GOOGLE_GMAIL_READONLY_SCOPE,),
                ),
                token_path,
            )
            stub_report = {
                "mode": "history",
                "history_id": "99",
                "collected": 0,
                "created": 0,
                "skipped": 0,
                "receipts": [],
            }
            buf = io.StringIO()
            with (
                patch.dict(os.environ, {"COLLECTOR_GOOGLE_OAUTH_TOKEN": str(token_path)}),
                patch.object(GmailRestClient, "collect_history", return_value=stub_report),
                contextlib.redirect_stdout(buf),
            ):
                rc = cli_run(["email", "collect", "--bucket", str(bucket.root), "--history"])
            self.assertEqual(rc, 0)
            self.assertEqual(json.loads(buf.getvalue())["history_id"], "99")


if __name__ == "__main__":
    unittest.main()
