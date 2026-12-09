"""Tests for read-only Atlassian Jira/Confluence connectors and XML safety."""

from __future__ import annotations

import io
import json
import tempfile
import unittest
import urllib.error
import urllib.parse
import urllib.request
from email.message import Message
from pathlib import Path

from collector.bucket import CollectorBucket
from collector.connectors import default_http_opener, http_get_bytes
from collector.connectors.atlassian import (
    AtlassianClient,
    AtlassianError,
    collect_jira_xml,
    parse_jira_xml_export,
)


class AtlassianConnectorTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.bucket = CollectorBucket(self.root / "bucket")

    def test_jira_pagination_adf_flattening_and_read_only_requests(self) -> None:
        methods: list[str] = []

        def fake_opener(req: urllib.request.Request, timeout: int) -> bytes:
            methods.append(req.get_method())
            parsed = urllib.parse.urlparse(req.full_url)
            qs = urllib.parse.parse_qs(parsed.query)
            if parsed.path == "/rest/api/3/search/jql":
                if "nextPageToken" not in qs:
                    return json.dumps(
                        {
                            "issues": [
                                {
                                    "key": "PROJ-1",
                                    "fields": {"summary": "First", "status": {"name": "Open"}, "updated": "2026-12-09"},
                                }
                            ],
                            "nextPageToken": "tok-2",
                            "isLast": False,
                        }
                    ).encode()
                return json.dumps(
                    {
                        "issues": [
                            {
                                "key": "PROJ-2",
                                "fields": {"summary": "Second", "status": {"name": "Done"}, "updated": "2026-12-09"},
                            }
                        ],
                        "isLast": True,
                    }
                ).encode()
            if parsed.path == "/rest/api/2/issue/PROJ-1":
                return json.dumps(
                    {
                        "id": "10001",
                        "key": "PROJ-1",
                        "fields": {
                            "summary": "First issue",
                            "status": {"name": "Open"},
                            "issuetype": {"name": "Bug"},
                            "priority": {"name": "High"},
                            "created": "2026-12-01T10:00:00.000+0000",
                            "updated": "2026-12-09T11:00:00.000+0000",
                            "description": {
                                "type": "doc",
                                "content": [
                                    {"type": "paragraph", "content": [{"type": "text", "text": "ADF paragraph text."}]}
                                ],
                            },
                            "comment": {"comments": []},
                            "attachment": [
                                {
                                    "id": "55",
                                    "filename": "trace.log",
                                    "mimeType": "text/plain",
                                    "content": "https://example.atlassian.net/secure/attachment/55/trace.log",
                                }
                            ],
                        },
                    }
                ).encode()
            if parsed.path == "/rest/api/2/issue/PROJ-2":
                return json.dumps(
                    {
                        "id": "10002",
                        "key": "PROJ-2",
                        "fields": {
                            "summary": "Second issue",
                            "status": {"name": "Done"},
                            "issuetype": {"name": "Task"},
                            "created": "2026-12-02T10:00:00.000+0000",
                            "updated": "2026-12-09T12:00:00.000+0000",
                            "description": "Plain description.",
                            "comment": {"comments": []},
                            "attachment": [],
                        },
                    }
                ).encode()
            if parsed.path == "/secure/attachment/55/trace.log":
                return b"stacktrace line 1\n"
            raise AssertionError(f"Unexpected URL: {req.full_url}")

        client = AtlassianClient(
            base_url="https://example.atlassian.net",
            email="bot@example.org",
            token="synth-token",
            opener=fake_opener,
        )
        stored = client.collect_jira_issues(self.bucket, jql="project = PROJ", limit=10)
        self.assertTrue(all(m == "GET" for m in methods))
        self.assertEqual([s.receipt["origin"]["upstream_id"] for s in stored], ["PROJ-1", "PROJ-2"])

        norm_ref = next(r for r in stored[0].receipt["renditions"] if r["role"] == "normalized-ticket")
        norm_json = json.loads(self.bucket.read_blob(norm_ref).decode("utf-8"))
        self.assertEqual(norm_json["description_text"], "ADF paragraph text.")
        self.assertEqual(self.bucket.read_blob(stored[0].receipt["attachments"][0]), b"stacktrace line 1\n")

    def test_confluence_preserves_canonical_page_id_across_rename_and_version_bump(self) -> None:
        current_version = {"num": 1, "title": "Initial Runbook", "webui": "/spaces/ENG/pages/9001/Initial"}

        def fake_opener(req: urllib.request.Request, timeout: int) -> bytes:
            parsed = urllib.parse.urlparse(req.full_url)
            if parsed.path == "/wiki/rest/api/content/9001":
                return json.dumps(
                    {
                        "id": "9001",
                        "title": current_version["title"],
                        "space": {"key": "ENG"},
                        "version": {"number": current_version["num"], "when": "2026-12-09T14:00:00Z"},
                        "body": {"storage": {"value": f"<p>Body v{current_version['num']}</p>"}},
                        "_links": {"webui": current_version["webui"]},
                    }
                ).encode()
            if parsed.path == "/wiki/rest/api/content/9001/child/attachment":
                return json.dumps({"results": []}).encode()
            raise AssertionError(f"Unexpected Confluence path: {parsed.path}")

        client = AtlassianClient(
            base_url="https://example.atlassian.net",
            email="bot@example.org",
            token="synth-token",
            opener=fake_opener,
        )
        v1 = client.collect_confluence(self.bucket, page_ids=["9001"])[0]
        current_version["num"] = 2
        current_version["title"] = "Renamed Runbook After Move"
        current_version["webui"] = "/spaces/ENG/pages/9001/Renamed"
        v2 = client.collect_confluence(self.bucket, page_ids=["9001"])[0]

        self.assertEqual(v1.receipt["origin"]["upstream_id"], "9001")
        self.assertEqual(v2.receipt["origin"]["upstream_id"], "9001")
        self.assertEqual(v1.receipt["origin"]["upstream_version"], "1")
        self.assertEqual(v2.receipt["origin"]["upstream_version"], "2")
        # Latest-only collapses both versions under the single stable page_id!
        latest = self.bucket.iter_receipts(connector="confluence", latest_only=True)
        self.assertEqual(len(latest), 1)
        self.assertEqual(latest[0]["receipt_id"], v2.receipt["receipt_id"])

    def test_jira_xml_rejects_dtd_entities_and_collects_valid_export(self) -> None:
        malicious = b'<?xml version="1.0"?><!DOCTYPE foo [<!ENTITY xxe "boom">]><rss/>'
        with self.assertRaises(AtlassianError):
            parse_jira_xml_export(malicious)

        valid_xml = (
            b'<?xml version="1.0"?><rss><channel><link>https://example.atlassian.net</link>'
            b"<item><key>OPS-9</key><link>https://example.atlassian.net/browse/OPS-9</link>"
            b"<summary>Synthetic XML</summary><type>Story</type><status>In Progress</status>"
            b"<priority>Medium</priority><created>Wed, 09 Dec 2026 10:00:00 +0000</created>"
            b"<updated>Wed, 09 Dec 2026 11:00:00 +0000</updated>"
            b"<description>&lt;p&gt;Body&lt;/p&gt;</description></item></channel></rss>"
        )
        xml_path = self.root / "OPS-9.xml"
        xml_path.write_bytes(valid_xml)
        stored = collect_jira_xml(self.bucket, xml_path)
        self.assertEqual(len(stored), 1)
        self.assertEqual(stored[0].receipt["origin"]["upstream_id"], "OPS-9")
        self.assertEqual(stored[0].receipt["origin"]["kind"], "declared-remote")

    def test_confluence_spaces_and_attachment_pagination_plus_partial_error(self) -> None:
        fail_third_att_page = {"enabled": False}

        def fake_opener(req: urllib.request.Request, timeout: int) -> bytes:
            parsed = urllib.parse.urlparse(req.full_url)
            qs = urllib.parse.parse_qs(parsed.query)
            if parsed.path == "/wiki/rest/api/space":
                start = int(qs.get("start", ["0"])[0])
                pages = {
                    0: {"results": [{"key": "S1"}, {"key": "S2"}], "_links": {"next": "/rest/api/space?start=2"}},
                    2: {"results": [{"key": "S3"}, {"key": "S4"}], "_links": {"next": "/rest/api/space?start=4"}},
                    4: {"results": [{"key": "S5"}]},
                }
                return json.dumps(pages.get(start, {"results": []})).encode()
            if parsed.path == "/wiki/rest/api/content/777":
                version_num = 2 if fail_third_att_page["enabled"] else 1
                return json.dumps(
                    {
                        "id": "777",
                        "title": "Attachment Heavy Page",
                        "space": {"key": "S1"},
                        "version": {"number": version_num},
                        "body": {"storage": {"value": "<p>Body</p>"}},
                        "_links": {"webui": "/spaces/S1/pages/777"},
                    }
                ).encode()
            if parsed.path == "/wiki/rest/api/content/777/child/attachment":
                start = int(qs.get("start", ["0"])[0])
                if start == 0:
                    return json.dumps(
                        {
                            "results": [
                                {"id": "a1", "title": "one.txt", "_links": {"download": "/download/a1"}},
                                {"id": "a2", "title": "two.txt", "_links": {"download": "/download/a2"}},
                            ],
                            "_links": {"next": "/rest/api/content/777/child/attachment?start=2"},
                        }
                    ).encode()
                if start == 2:
                    if fail_third_att_page["enabled"]:
                        raise AtlassianError("simulated continuation failure")
                    return json.dumps(
                        {
                            "results": [
                                {"id": "a3", "title": "three.txt", "_links": {"download": "/download/a3"}},
                            ]
                        }
                    ).encode()
                return json.dumps({"results": []}).encode()
            if parsed.path.startswith("/wiki/download/"):
                return f"bytes-{parsed.path.rsplit('/', 1)[-1]}".encode()
            raise AssertionError(f"Unexpected URL: {req.full_url}")

        client = AtlassianClient(
            base_url="https://example.atlassian.net",
            email="bot@example.org",
            token="synth-token",
            opener=fake_opener,
        )
        spaces = client.list_confluence_spaces(limit=4, page_limit=2)
        self.assertEqual([s["key"] for s in spaces], ["S1", "S2", "S3", "S4"])

        ok_receipt = client.collect_confluence(self.bucket, page_ids=["777"], attachment_page_limit=2)[0].receipt
        self.assertEqual(ok_receipt["scan_completeness"], "complete")
        self.assertEqual([a["attachment_id"] for a in ok_receipt["attachments"]], ["a1", "a2", "a3"])

        fail_third_att_page["enabled"] = True
        partial_receipt = client.collect_confluence(self.bucket, page_ids=["777"], attachment_page_limit=2)[0].receipt
        self.assertEqual(partial_receipt["scan_completeness"], "partial")
        self.assertEqual([a["attachment_id"] for a in partial_receipt["attachments"]], ["a1", "a2"])
        self.assertTrue(any("start=2" in e for e in partial_receipt["metadata"]["errors"]))

    def test_shared_http_helper_enforces_get_and_closes_http_errors(self) -> None:
        post_req = urllib.request.Request("https://example.org/api", method="POST")
        with self.assertRaises(ValueError):
            default_http_opener(post_req, 5)

        def failing_opener(req: urllib.request.Request, timeout: int) -> bytes:
            raise urllib.error.HTTPError(req.full_url, 403, "Forbidden", Message(), io.BytesIO(b"denied"))

        with self.assertRaisesRegex(AtlassianError, "HTTP 403 GET /api: denied"):
            http_get_bytes("https://example.org/api", headers={}, opener=failing_opener, error_cls=AtlassianError)


if __name__ == "__main__":
    unittest.main()
