"""Tests for read-only Gmail web-app client, rclone token refresh, and .eml MIME collection."""

from __future__ import annotations

import base64
import email.message
import json
import subprocess
import tempfile
import unittest
import urllib.parse
import urllib.request
from pathlib import Path

from collector.bucket import CollectorBucket
from collector.config import resolve_rclone_bearer_token as _shared_resolve
from collector.connectors.email import (
    EmailConnectorError,
    GmailWebAppClient,
    collect_local_eml,
)


def resolve_rclone_bearer_token(remote: str, *, runner=None) -> str:  # type: ignore[no-untyped-def]
    """The shared resolver with the Gmail connector's error class, as the Gmail builder uses it."""
    return _shared_resolve(remote, runner=runner, error_cls=EmailConnectorError)


class EmailConnectorTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.bucket = CollectorBucket(self.root / "bucket")

    def test_rclone_token_refreshes_when_expired(self) -> None:
        calls: list[list[str]] = []
        expired_dump = json.dumps(
            {
                "synth-remote": {
                    "token": json.dumps(
                        {
                            "access_token": "stale-token",
                            "expiry": "2020-01-01T00:00:00Z",
                        }
                    )
                }
            }
        )
        fresh_dump = json.dumps(
            {
                "synth-remote": {
                    "token": json.dumps(
                        {
                            "access_token": "refreshed-token",
                            "expiry": "2099-01-01T00:00:00Z",
                        }
                    )
                }
            }
        )

        def fake_runner(cmd: list[str]) -> subprocess.CompletedProcess[str]:
            calls.append(cmd)
            if cmd[:2] == ["rclone", "config"]:
                out = expired_dump if len(calls) == 1 else fresh_dump
                return subprocess.CompletedProcess(cmd, 0, stdout=out, stderr="")
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

        token = resolve_rclone_bearer_token("synth-remote", runner=fake_runner)
        self.assertEqual(token, "refreshed-token")
        self.assertEqual(calls[1][:3], ["rclone", "lsd", "synth-remote:"])

    def test_rclone_token_failures_keep_each_caller_error_class(self) -> None:
        from collector.config import ConfigError
        from collector.config import resolve_rclone_bearer_token as shared

        def failing_runner(cmd: list[str]) -> subprocess.CompletedProcess[str]:
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="boom")

        with self.assertRaises(EmailConnectorError):
            resolve_rclone_bearer_token("synth-remote", runner=failing_runner)
        with self.assertRaises(ConfigError):
            shared("synth-remote", runner=failing_runner)
        def timing_out(cmd: list[str]) -> subprocess.CompletedProcess[str]:
            raise subprocess.TimeoutExpired(cmd, 60)

        def missing(cmd: list[str]) -> subprocess.CompletedProcess[str]:
            raise FileNotFoundError("rclone")

        with self.assertRaises(EmailConnectorError):
            resolve_rclone_bearer_token("synth-remote", runner=timing_out)
        with self.assertRaises(ConfigError):
            shared("synth-remote", runner=missing)
        with self.assertRaises(EmailConnectorError):
            resolve_rclone_bearer_token("bad remote!", runner=failing_runner)

    def test_gmail_webapp_collect_and_partial_attachment_reporting(self) -> None:
        att_bytes = b"synthetic attachment payload"
        att_b64 = base64.urlsafe_b64encode(att_bytes).decode("ascii").rstrip("=")
        methods_seen: list[str] = []

        def fake_opener(req: urllib.request.Request, timeout: int) -> bytes:
            methods_seen.append(req.get_method())
            self.assertEqual(req.headers.get("Authorization"), "Bearer test-bearer")
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(req.full_url).query)
            action = qs["action"][0]
            if action == "whoami":
                return json.dumps({"emailAddress": "operator@example.org"}).encode()
            if action == "search":
                return json.dumps({"messages": [{"id": "m1"}, {"id": "m2"}], "estimate": 2}).encode()
            if action == "get" and qs["id"][0] == "m1":
                return json.dumps(
                    {
                        "id": "m1",
                        "thread": "t1",
                        "internalDate": "1733745600000",
                        "subject": "Quarterly Review",
                        "from": "alice@example.org",
                        "to": "operator@example.org",
                        "body": "Please review attached report.",
                        "attachments": [{"name": "report.txt", "mime": "text/plain", "att": "a1"}],
                    }
                ).encode()
            if action == "get" and qs["id"][0] == "m2":
                return json.dumps(
                    {
                        "id": "m2",
                        "thread": "t2",
                        "internalDate": "1733745700000",
                        "subject": "Broken Attachment",
                        "body": "Body still retained.",
                        "attachments": [{"name": "missing.pdf", "mime": "application/pdf", "att": "bad"}],
                    }
                ).encode()
            if action == "attachment" and qs["att"][0] == "a1":
                return json.dumps({"data": att_b64}).encode()
            if action == "attachment" and qs["att"][0] == "bad":
                return json.dumps({"error": "attachment unavailable"}).encode()
            raise AssertionError(f"Unexpected action: {qs}")

        client = GmailWebAppClient(
            webapp_url="https://script.google.com/macros/s/synth/exec",
            token_provider=lambda: "test-bearer",
            opener=fake_opener,
        )
        stored = client.collect_messages(self.bucket, query="label:inbox")
        self.assertTrue(all(m == "GET" for m in methods_seen))
        self.assertEqual(len(stored), 2)
        self.assertEqual(stored[0].receipt["scan_completeness"], "complete")
        self.assertEqual(stored[0].receipt["origin"]["instance"], "operator@example.org")
        self.assertEqual(stored[0].receipt["origin"]["upstream_version"], "1733745600000")
        self.assertEqual(
            self.bucket.read_blob(stored[0].receipt["attachments"][0]),
            att_bytes,
        )
        # Failed attachment is surfaced honestly as partial rather than silently complete.
        self.assertEqual(stored[1].receipt["scan_completeness"], "partial")
        self.assertTrue(stored[1].receipt["metadata"]["errors"])

    def test_local_eml_collects_html_body_and_binary_attachments(self) -> None:
        msg = email.message.EmailMessage()
        msg["From"] = "sender@example.org"
        msg["To"] = "recipient@example.org"
        msg["Subject"] = "CUI Notice and Diagram"
        msg["Date"] = "Wed, 09 Dec 2026 15:00:00 +0000"
        msg["Message-ID"] = "<synth-100@example.org>"
        msg.set_content("<p>CUI//SP-PRVCY</p><p>HTML email body.</p>", subtype="html")
        pdf_bytes = b"%PDF-1.4 synthetic attachment"
        msg.add_attachment(pdf_bytes, maintype="application", subtype="pdf", filename="diagram.pdf")

        inbox = self.root / "eml-inbox"
        inbox.mkdir()
        eml_file = inbox / "notice.eml"
        eml_file.write_bytes(bytes(msg))

        stored = collect_local_eml(self.bucket, inbox)
        self.assertEqual(len(stored), 1)
        rcpt = stored[0].receipt
        self.assertEqual(rcpt["origin"]["connector"], "eml")
        self.assertEqual(rcpt["origin"]["kind"], "local-path")
        self.assertIsNone(rcpt["origin"]["upstream_version"])
        self.assertTrue(rcpt["handling"]["cui"])
        self.assertEqual(len(rcpt["attachments"]), 1)
        self.assertEqual(self.bucket.read_blob(rcpt["attachments"][0]), pdf_bytes)

        md_rend = rcpt["renditions"][0]
        md_text = self.bucket.read_blob(md_rend).decode("utf-8")
        self.assertIn("HTML email body.", md_text)

    def test_rejects_non_appsscript_webapp_url(self) -> None:
        with self.assertRaises(EmailConnectorError):
            GmailWebAppClient(webapp_url="https://evil.example.com/exec", token_provider=lambda: "tok")

    def test_gmail_search_follows_next_tokens_and_deduplicates_explicit_ids(self) -> None:
        def fake_opener(req: urllib.request.Request, timeout: int) -> bytes:
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(req.full_url).query)
            action = qs["action"][0]
            if action == "whoami":
                return json.dumps({"emailAddress": "operator@example.org"}).encode()
            if action == "search":
                page = qs.get("page", [None])[0]
                if page is None:
                    return json.dumps({"messages": [{"id": "m1"}, {"id": "m2"}], "next": "p2"}).encode()
                if page == "p2":
                    return json.dumps({"messages": [{"id": "m2"}, {"id": "m3"}, {"id": "m4"}], "next": "p3"}).encode()
                return json.dumps({"messages": [{"id": "m5"}]}).encode()
            if action == "get":
                mid = qs["id"][0]
                return json.dumps(
                    {
                        "id": mid,
                        "thread": f"t-{mid}",
                        "internalDate": "1733745600000",
                        "subject": f"Msg {mid}",
                        "body": f"Body {mid}",
                        "attachments": [],
                    }
                ).encode()
            raise AssertionError(f"Unexpected action: {qs}")

        client = GmailWebAppClient(
            webapp_url="https://script.google.com/macros/s/synth/exec",
            token_provider=lambda: "test-bearer",
            opener=fake_opener,
        )
        stored = client.collect_messages(
            self.bucket,
            message_ids=["m1"],
            query="label:inbox",
            max_results=3,
            search_page_size=2,
        )
        # Explicit m1 + 3 distinct query results (m2, m3, m4) across pages 1 and 2.
        self.assertEqual([s.receipt["origin"]["upstream_id"] for s in stored], ["m1", "m2", "m3", "m4"])

    def test_gmail_incremental_sync_skips_already_retained_messages_and_attachments(self) -> None:
        get_calls: list[str] = []
        att_calls: list[str] = []
        att_b64 = base64.urlsafe_b64encode(b"report-bytes").decode("ascii").rstrip("=")
        search_ids = ["m1"]

        def fake_opener(req: urllib.request.Request, timeout: int) -> bytes:
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(req.full_url).query)
            action = qs["action"][0]
            if action == "whoami":
                return json.dumps({"emailAddress": "operator@example.org"}).encode()
            if action == "search":
                return json.dumps({"messages": [{"id": mid} for mid in search_ids]}).encode()
            if action == "get":
                mid = qs["id"][0]
                get_calls.append(mid)
                return json.dumps(
                    {
                        "id": mid,
                        "thread": f"t-{mid}",
                        "historyId": f"h-{mid}",
                        "internalDate": "1733745600000" if mid == "m1" else "1733749200000",
                        "subject": f"Subject {mid}",
                        "body": f"Body {mid}",
                        "attachments": [{"name": "report.txt", "mime": "text/plain", "att": "a1"}],
                    }
                ).encode()
            if action == "attachment":
                att_calls.append(f"{qs['id'][0]}:{qs['att'][0]}")
                return json.dumps({"data": att_b64}).encode()
            raise AssertionError(f"Unexpected action: {qs}")

        client = GmailWebAppClient(
            webapp_url="https://script.google.com/macros/s/synth/exec",
            token_provider=lambda: "test-bearer",
            opener=fake_opener,
        )

        r1 = client.collect_messages(self.bucket, query="label:inbox", incremental=True)
        self.assertEqual([x.created for x in r1], [True])
        self.assertEqual(get_calls, ["m1"])
        self.assertEqual(att_calls, ["m1:a1"])

        # Second incremental run with m1 (unchanged) + m2 (new): m1 is skipped before get/attachment!
        search_ids.append("m2")
        get_calls.clear()
        att_calls.clear()
        r2 = client.collect_messages(self.bucket, query="label:inbox", incremental=True)
        self.assertEqual([(x.receipt["origin"]["upstream_id"], x.created) for x in r2], [("m1", False), ("m2", True)])
        self.assertEqual(get_calls, ["m2"])
        self.assertEqual(att_calls, ["m2:a1"])

    def test_gmail_bounded_incremental_progress_label_updates_and_generator_ids(self) -> None:
        att_calls: list[str] = []
        att_b64 = base64.urlsafe_b64encode(b"immutable-att-bytes").decode("ascii").rstrip("=")
        labels_by_id: dict[str, list[str]] = {
            "m1": ["INBOX"],
            "m2": ["INBOX"],
            "m3": ["INBOX"],
        }

        def fake_opener(req: urllib.request.Request, timeout: int) -> bytes:
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(req.full_url).query)
            action = qs["action"][0]
            if action == "whoami":
                return json.dumps({"emailAddress": "operator@example.org"}).encode()
            if action == "search":
                page = int(qs.get("page", ["0"])[0])
                req_max = int(qs.get("max", ["25"])[0])
                all_ids = ["m1", "m2", "m3"]
                batch = all_ids[page : page + req_max]
                next_idx = page + len(batch)
                payload: dict[str, object] = {
                    "messages": [{"id": mid, "labels": labels_by_id[mid]} for mid in batch]
                }
                if next_idx < len(all_ids):
                    payload["next"] = str(next_idx)
                return json.dumps(payload).encode()
            if action == "get":
                mid = qs["id"][0]
                return json.dumps(
                    {
                        "id": mid,
                        "thread": f"t-{mid}",
                        "internalDate": "1733745600000",
                        "labels": labels_by_id[mid],
                        "subject": f"Subject {mid}",
                        "body": f"Body {mid}",
                        "attachments": [{"name": "report.txt", "mime": "text/plain", "att": "a1"}],
                    }
                ).encode()
            if action == "attachment":
                att_calls.append(f"{qs['id'][0]}:{qs['att'][0]}")
                return json.dumps({"data": att_b64}).encode()
            raise AssertionError(f"Unexpected action: {qs}")

        client = GmailWebAppClient(
            webapp_url="https://script.google.com/macros/s/synth/exec",
            token_provider=lambda: "test-bearer",
            opener=fake_opener,
        )

        # Single-use generator input for message_ids must work
        gen_res = client.collect_messages(self.bucket, message_ids=(m for m in ["m1"]))
        self.assertEqual(len(gen_res), 1)
        self.assertEqual(att_calls, ["m1:a1"])

        # Relabeling m1 in ordinary (non-incremental) collection creates a new receipt with updated labels
        # while reusing the already-retained attachment blob without re-downloading it over HTTP!
        att_calls.clear()
        labels_by_id["m1"] = ["INBOX", "STARRED"]
        relabel_res = client.collect_messages(self.bucket, message_ids=["m1"])
        self.assertTrue(relabel_res[0].created)
        self.assertEqual(att_calls, [])
        artifact_json = json.loads(self.bucket.read_blob(relabel_res[0].receipt["artifact"]).decode("utf-8"))
        self.assertEqual(artifact_json["labels"], ["INBOX", "STARRED"])

        # Bounded incremental sync with max_results=2 across 3 messages eventually retains all 3
        inc1 = client.collect_messages(self.bucket, query="label:inbox", max_results=2, incremental=True)
        retained1 = {r["origin"]["upstream_id"] for r in self.bucket.iter_receipts(connector="gmail", latest_only=True)}
        self.assertEqual(retained1, {"m1", "m2", "m3"})
        self.assertTrue(any(r.receipt["origin"]["upstream_id"] == "m3" and r.created for r in inc1))

        # Incremental query relabeling (even when search omits labels) and A -> B -> A revert
        # must update the latest receipt pointer in by-upstream without re-downloading attachments!
        att_calls.clear()
        labels_by_id["m2"] = ["INBOX", "IMPORTANT"]
        relabel_inc = client.collect_messages(self.bucket, query="label:inbox", max_results=3, incremental=True)
        m2_relabel = next(r for r in relabel_inc if r.receipt["origin"]["upstream_id"] == "m2")
        self.assertTrue(m2_relabel.created)
        self.assertEqual(att_calls, [])

        # Revert m2 labels back to ["INBOX"] (A -> B -> A)
        labels_by_id["m2"] = ["INBOX"]
        revert_inc = client.collect_messages(self.bucket, query="label:inbox", max_results=3, incremental=True)
        m2_revert = next(r for r in revert_inc if r.receipt["origin"]["upstream_id"] == "m2")
        self.assertFalse(m2_revert.created)
        self.assertEqual(att_calls, [])

        latest_m2 = next(
            r
            for r in self.bucket.iter_receipts(connector="gmail", latest_only=True)
            if r["origin"]["upstream_id"] == "m2"
        )
        self.assertEqual(latest_m2["receipt_id"], m2_revert.receipt["receipt_id"])
        latest_m2_json = json.loads(self.bucket.read_blob(latest_m2["artifact"]).decode("utf-8"))
        self.assertEqual(latest_m2_json["labels"], ["INBOX"])


if __name__ == "__main__":
    unittest.main()
