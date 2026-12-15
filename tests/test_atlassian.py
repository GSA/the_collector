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
from collector.handling import adf_to_text, user_display_name


class SharedAtlassianHelperTests(unittest.TestCase):
    def test_adf_to_text_flattens_blocks_lists_and_breaks(self) -> None:
        doc = {
            "type": "doc",
            "content": [
                {"type": "paragraph", "content": [{"type": "text", "text": "a"}, {"type": "hardBreak"}]},
                {"type": "listItem", "content": [{"type": "text", "text": "b"}]},
            ],
        }
        self.assertEqual(adf_to_text(doc), "a\n\n- b\n")
        self.assertEqual(adf_to_text(None), "")
        self.assertEqual(adf_to_text("plain"), "plain")

    def test_user_display_name_fallbacks_are_caller_chosen(self) -> None:
        self.assertEqual(user_display_name({"displayName": "Pat", "name": "p"}), "Pat")
        self.assertEqual(user_display_name({"emailAddress": "p@example.test"}), "p@example.test")
        self.assertEqual(user_display_name(None), "")
        self.assertEqual(user_display_name({}, default="-"), "-")
        self.assertEqual(user_display_name(None, default="-"), "-")
        self.assertEqual(user_display_name("legacy-name"), "legacy-name")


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

    def test_jira_xml_refuses_project_key_outside_allowlist(self) -> None:
        xml = (
            b'<?xml version="1.0"?><rss><channel><link>https://example.atlassian.net</link>'
            b'<item><key>OPS-9</key><project key="HR">Synthetic</project>'
            b"<summary>Mismatched project</summary></item></channel></rss>"
        )
        xml_path = self.root / "OPS-9-mismatch.xml"
        xml_path.write_bytes(xml)
        with self.assertRaises(AtlassianError):
            collect_jira_xml(self.bucket, xml_path, allow_projects=["OPS"])
        self.assertEqual(self.bucket.iter_receipts(connector="jira"), [])
        stored = collect_jira_xml(self.bucket, xml_path, allow_projects=["OPS", "HR"])
        self.assertEqual(len(stored), 1)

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

    def test_jira_incremental_sync_overlap_unchanged_skip_and_interrupted_recovery(self) -> None:
        attachment_downloads: list[str] = []
        issue_fetches: list[str] = []
        jql_queries: list[str] = []
        state: dict[str, object] = {
            "proj2_updated": "2026-12-09T12:00:00.000+0000",
            "proj2_summary": "Second issue v1",
            "include_clock_skew_item": False,
            "include_proj3": False,
            "fail_proj3": False,
        }

        def fake_opener(req: urllib.request.Request, timeout: int) -> bytes:
            parsed = urllib.parse.urlparse(req.full_url)
            qs = urllib.parse.parse_qs(parsed.query)
            if parsed.path == "/rest/api/3/search/jql":
                jql_queries.append(qs["jql"][0])
                issues = []
                if state["include_clock_skew_item"]:
                    issues.append(
                        {
                            "key": "PROJ-0",
                            "fields": {
                                "summary": "Clock-skewed issue inside 5m overlap",
                                "status": {"name": "Open"},
                                "updated": "2026-12-09T11:58:00.000+0000",
                            },
                        }
                    )
                issues.extend(
                    [
                        {
                            "key": "PROJ-1",
                            "fields": {
                                "summary": "First issue",
                                "status": {"name": "Open"},
                                "updated": "2026-12-09T11:00:00.000+0000",
                            },
                        },
                        {
                            "key": "PROJ-2",
                            "fields": {
                                "summary": str(state["proj2_summary"]),
                                "status": {"name": "Open"},
                                "updated": str(state["proj2_updated"]),
                            },
                        },
                    ]
                )
                if state["include_proj3"]:
                    issues.append(
                        {
                            "key": "PROJ-3",
                            "fields": {
                                "summary": "Third issue",
                                "status": {"name": "Open"},
                                "updated": "2026-12-09T12:40:00.000+0000",
                            },
                        }
                    )
                return json.dumps({"issues": issues, "isLast": True}).encode()

            if parsed.path.startswith("/rest/api/2/issue/"):
                key = parsed.path.rsplit("/", 1)[-1]
                issue_fetches.append(key)
                if key == "PROJ-3" and state["fail_proj3"]:
                    raise AtlassianError("simulated mid-batch upstream disconnect on PROJ-3")
                updated_map = {
                    "PROJ-0": "2026-12-09T11:58:00.000+0000",
                    "PROJ-1": "2026-12-09T11:00:00.000+0000",
                    "PROJ-2": str(state["proj2_updated"]),
                    "PROJ-3": "2026-12-09T12:40:00.000+0000",
                }
                summary_map = {
                    "PROJ-0": "Clock-skewed issue inside 5m overlap",
                    "PROJ-1": "First issue",
                    "PROJ-2": str(state["proj2_summary"]),
                    "PROJ-3": "Third issue",
                }
                atts = (
                    [
                        {
                            "id": "55",
                            "filename": "trace.log",
                            "mimeType": "text/plain",
                            "content": "https://example.atlassian.net/secure/attachment/55/trace.log",
                        }
                    ]
                    if key == "PROJ-1"
                    else []
                )
                return json.dumps(
                    {
                        "id": f"id-{key}",
                        "key": key,
                        "fields": {
                            "summary": summary_map[key],
                            "status": {"name": "Open"},
                            "issuetype": {"name": "Task"},
                            "priority": {"name": "Medium"},
                            "created": "2026-12-09T10:00:00.000+0000",
                            "updated": updated_map[key],
                            "description": f"Description for {key}",
                            "comment": {"comments": []},
                            "attachment": atts,
                        },
                    }
                ).encode()

            if parsed.path == "/secure/attachment/55/trace.log":
                attachment_downloads.append(parsed.path)
                return b"stacktrace line 1\n"
            raise AssertionError(f"Unexpected URL: {req.full_url}")

        client = AtlassianClient(
            base_url="https://example.atlassian.net",
            email="bot@example.org",
            token="synth-token",
            opener=fake_opener,
        )

        # Run 1: initial incremental sync
        run1 = client.collect_jira_issues(self.bucket, jql="project = PROJ", incremental=True)
        self.assertEqual([r.created for r in run1], [True, True])
        self.assertEqual(len(attachment_downloads), 1)

        # Run 2: unchanged scope -> zero attachment downloads and zero duplicate receipts
        attachment_downloads.clear()
        issue_fetches.clear()
        run2 = client.collect_jira_issues(self.bucket, jql="project = PROJ", incremental=True)
        self.assertIn('updated >= "2026-12-09 11:55"', jql_queries[-1])
        self.assertIn("ORDER BY updated ASC", jql_queries[-1])
        self.assertEqual([r.created for r in run2], [False, False])
        self.assertEqual(attachment_downloads, [])
        self.assertEqual(issue_fetches, [])

        # Run 3: clock-skew item (11:58Z), updated PROJ-2 (12:30Z), and failing PROJ-3 (12:40Z) mid-batch
        state["include_clock_skew_item"] = True
        state["proj2_updated"] = "2026-12-09T12:30:00.000+0000"
        state["proj2_summary"] = "Second issue v2"
        state["include_proj3"] = True
        state["fail_proj3"] = True
        with self.assertRaises(AtlassianError):
            client.collect_jira_issues(self.bucket, jql="project = PROJ", incremental=True)

        # Because Run 3 aborted mid-batch on PROJ-3, watermark remained at 12:00:00Z (effective 11:55)
        state["fail_proj3"] = False
        attachment_downloads.clear()
        issue_fetches.clear()
        run4 = client.collect_jira_issues(self.bucket, jql="project = PROJ", incremental=True)
        self.assertIn('updated >= "2026-12-09 11:55"', jql_queries[-1])
        # PROJ-0, PROJ-1, PROJ-2 were already recorded before the crash -> skipped; only PROJ-3 is newly created!
        self.assertEqual(
            [(r.receipt["origin"]["upstream_id"], r.created) for r in run4],
            [("PROJ-0", False), ("PROJ-1", False), ("PROJ-2", False), ("PROJ-3", True)],
        )
        self.assertEqual(attachment_downloads, [])
        self.assertEqual(issue_fetches, ["PROJ-3"])

        # Subsequent run now uses the advanced watermark 12:40:00Z (effective 12:35)
        client.collect_jira_issues(self.bucket, jql="project = PROJ", incremental=True)
        self.assertIn('updated >= "2026-12-09 12:35"', jql_queries[-1])

    def test_confluence_incremental_sync_skips_unchanged_page_and_fetches_updated(self) -> None:
        cql_queries: list[str] = []
        page_fetches: list[str] = []
        attachment_downloads: list[str] = []
        state = {"version": 1, "when": "2026-12-09T14:00:00Z"}

        def fake_opener(req: urllib.request.Request, timeout: int) -> bytes:
            parsed = urllib.parse.urlparse(req.full_url)
            qs = urllib.parse.parse_qs(parsed.query)
            if parsed.path == "/wiki/rest/api/content/search":
                cql_queries.append(qs["cql"][0])
                return json.dumps(
                    {
                        "results": [
                            {
                                "id": "9001",
                                "title": "Architecture Spec",
                                "space": {"key": "ENG"},
                                "version": {"number": state["version"], "when": state["when"]},
                            }
                        ]
                    }
                ).encode()
            if parsed.path == "/wiki/rest/api/content/9001":
                page_fetches.append("9001")
                return json.dumps(
                    {
                        "id": "9001",
                        "title": "Architecture Spec",
                        "space": {"key": "ENG"},
                        "version": {"number": state["version"], "when": state["when"]},
                        "body": {"storage": {"value": f"<p>Spec v{state['version']}</p>"}},
                        "_links": {"webui": "/spaces/ENG/pages/9001"},
                    }
                ).encode()
            if parsed.path == "/wiki/rest/api/content/9001/child/attachment":
                return json.dumps(
                    {
                        "results": [
                            {"id": "att-1", "title": "diagram.png", "_links": {"download": "/download/att-1"}}
                        ]
                    }
                ).encode()
            if parsed.path == "/wiki/download/att-1":
                attachment_downloads.append("att-1")
                return b"png-bytes"
            raise AssertionError(f"Unexpected Confluence path: {parsed.path}")

        client = AtlassianClient(
            base_url="https://example.atlassian.net",
            email="bot@example.org",
            token="synth-token",
            opener=fake_opener,
        )

        # Run 1: initial incremental sync
        r1 = client.collect_confluence(self.bucket, space_key="ENG", incremental=True)
        self.assertEqual([x.created for x in r1], [True])
        self.assertEqual(page_fetches, ["9001"])
        self.assertEqual(attachment_downloads, ["att-1"])

        # Run 2: unchanged version -> skips page body fetch and attachment download
        page_fetches.clear()
        attachment_downloads.clear()
        r2 = client.collect_confluence(self.bucket, space_key="ENG", incremental=True)
        self.assertIn('lastModified >= "2026-12-09 13:55"', cql_queries[-1])
        self.assertEqual([x.created for x in r2], [False])
        self.assertEqual(page_fetches, [])
        self.assertEqual(attachment_downloads, [])

        # Run 3: bumped version -> fetches v2 and advances watermark
        state["version"] = 2
        state["when"] = "2026-12-09T15:00:00Z"
        r3 = client.collect_confluence(self.bucket, space_key="ENG", incremental=True)
        self.assertEqual([x.created for x in r3], [True])
        self.assertEqual(r3[0].receipt["origin"]["upstream_version"], "2")
        self.assertEqual(page_fetches, ["9001"])
        self.assertEqual(attachment_downloads, ["att-1"])

        # Run 4: full_rescan=True forces re-fetch of page and attachments even when version is unchanged
        page_fetches.clear()
        attachment_downloads.clear()
        r4 = client.collect_confluence(self.bucket, space_key="ENG", incremental=True, full_rescan=True)
        self.assertEqual([x.created for x in r4], [False])
        self.assertEqual(page_fetches, ["9001"])
        self.assertEqual(attachment_downloads, ["att-1"])

    def test_no_attachments_run_does_not_skip_subsequent_with_attachments_run(self) -> None:
        att_downloads: list[str] = []

        def fake_opener(req: urllib.request.Request, timeout: int) -> bytes:
            parsed = urllib.parse.urlparse(req.full_url)
            if parsed.path == "/rest/api/2/issue/PROJ-9":
                return json.dumps(
                    {
                        "id": "9",
                        "key": "PROJ-9",
                        "fields": {
                            "summary": "Attachment toggle test",
                            "status": {"name": "Open"},
                            "issuetype": {"name": "Task"},
                            "priority": {"name": "Low"},
                            "created": "2026-12-09T10:00:00.000+0000",
                            "updated": "2026-12-09T11:00:00.000+0000",
                            "description": "Body",
                            "comment": {"comments": []},
                            "attachment": [
                                {
                                    "id": "99",
                                    "filename": "spec.pdf",
                                    "mimeType": "application/pdf",
                                    "content": "https://example.atlassian.net/secure/attachment/99/spec.pdf",
                                }
                            ],
                        },
                    }
                ).encode()
            if parsed.path == "/secure/attachment/99/spec.pdf":
                att_downloads.append("99")
                return b"%PDF-1.4 spec"
            raise AssertionError(f"Unexpected URL: {req.full_url}")

        client = AtlassianClient(
            base_url="https://example.atlassian.net",
            email="bot@example.org",
            token="synth-token",
            opener=fake_opener,
        )
        no_att = client.collect_jira_issues(self.bucket, keys=["PROJ-9"], include_attachments=False)
        self.assertEqual(no_att[0].receipt["attachments"], [])
        self.assertEqual(att_downloads, [])

        with_att = client.collect_jira_issues(self.bucket, keys=["PROJ-9"], include_attachments=True)
        self.assertEqual(len(with_att[0].receipt["attachments"]), 1)
        self.assertEqual(att_downloads, ["99"])

    def test_generator_inputs_and_multi_instance_cursor_isolation(self) -> None:
        seen_jql_by_host: dict[str, list[str]] = {"alpha.atlassian.net": [], "beta.atlassian.net": []}

        def make_opener(host: str, updated_ts: str):
            def fake_opener(req: urllib.request.Request, timeout: int) -> bytes:
                parsed = urllib.parse.urlparse(req.full_url)
                qs = urllib.parse.parse_qs(parsed.query)
                if parsed.path == "/rest/api/3/search/jql":
                    seen_jql_by_host[host].append(qs["jql"][0])
                    return json.dumps(
                        {
                            "issues": [
                                {
                                    "key": "PROJ-1",
                                    "fields": {
                                        "summary": f"Issue on {host}",
                                        "status": {"name": "Open"},
                                        "updated": updated_ts,
                                    },
                                }
                            ],
                            "isLast": True,
                        }
                    ).encode()
                if parsed.path == "/rest/api/2/issue/PROJ-1":
                    return json.dumps(
                        {
                            "id": "1",
                            "key": "PROJ-1",
                            "fields": {
                                "summary": f"Issue on {host}",
                                "status": {"name": "Open"},
                                "issuetype": {"name": "Task"},
                                "priority": {"name": "Medium"},
                                "created": "2026-12-09T10:00:00.000+0000",
                                "updated": updated_ts,
                                "description": "Body",
                                "comment": {"comments": []},
                                "attachment": [],
                            },
                        }
                    ).encode()
                if parsed.path == "/wiki/rest/api/content/9001":
                    return json.dumps(
                        {
                            "id": "9001",
                            "title": "Page 9001",
                            "space": {"key": "ENG"},
                            "version": {"number": 1, "when": updated_ts},
                            "body": {"storage": {"value": "<p>Body</p>"}},
                            "_links": {"webui": "/spaces/ENG/pages/9001"},
                        }
                    ).encode()
                if parsed.path == "/wiki/rest/api/content/9001/child/attachment":
                    return json.dumps({"results": []}).encode()
                raise AssertionError(f"Unexpected URL: {req.full_url}")

            return fake_opener

        alpha = AtlassianClient(
            base_url="https://alpha.atlassian.net",
            email="bot@example.org",
            token="tok",
            opener=make_opener("alpha.atlassian.net", "2026-12-09T18:00:00.000+0000"),
        )
        beta = AtlassianClient(
            base_url="https://beta.atlassian.net",
            email="bot@example.org",
            token="tok",
            opener=make_opener("beta.atlassian.net", "2026-12-09T10:00:00.000+0000"),
        )

        # Single-use generator inputs for keys and page_ids must not be exhausted before collection
        gen_jira = alpha.collect_jira_issues(self.bucket, keys=(k for k in ["PROJ-1"]))
        self.assertEqual(len(gen_jira), 1)
        gen_conf = alpha.collect_confluence(self.bucket, page_ids=(p for p in ["9001"]))
        self.assertEqual(len(gen_conf), 1)

        # Incremental sync on alpha sets alpha's watermark to 18:00Z, but beta's initial incremental sync
        # must NOT inherit alpha's watermark!
        alpha.collect_jira_issues(self.bucket, jql="project = PROJ", incremental=True)
        beta.collect_jira_issues(self.bucket, jql="project = PROJ", incremental=True)
        self.assertNotIn("updated >=", seen_jql_by_host["beta.atlassian.net"][0])

    def test_bounded_overlap_pagination_and_non_incremental_watermark_safety(self) -> None:
        # 1. A bounded non-incremental DESC scan must not poison the watermark and hide older issues
        # 2. A bounded incremental scan (limit=2) with 3 items at the same timestamp must reach the 3rd item
        same_ts = "2026-12-09T12:00:00.000+0000"
        all_issues = [
            {"key": "PROJ-1", "fields": {"summary": "One", "status": {"name": "Open"}, "updated": same_ts}},
            {"key": "PROJ-2", "fields": {"summary": "Two", "status": {"name": "Open"}, "updated": same_ts}},
            {"key": "PROJ-3", "fields": {"summary": "Three", "status": {"name": "Open"}, "updated": same_ts}},
        ]

        def fake_opener(req: urllib.request.Request, timeout: int) -> bytes:
            parsed = urllib.parse.urlparse(req.full_url)
            qs = urllib.parse.parse_qs(parsed.query)
            if parsed.path == "/rest/api/3/search/jql":
                jql = qs["jql"][0]
                max_res = int(qs.get("maxResults", ["50"])[0])
                start_idx = int(qs.get("nextPageToken", ["0"])[0])
                items = list(reversed(all_issues)) if "DESC" in jql else list(all_issues)
                batch = items[start_idx : start_idx + max_res]
                next_idx = start_idx + len(batch)
                payload: dict[str, object] = {"issues": batch, "isLast": next_idx >= len(items)}
                if next_idx < len(items):
                    payload["nextPageToken"] = str(next_idx)
                return json.dumps(payload).encode()
            if parsed.path.startswith("/rest/api/2/issue/"):
                key = parsed.path.rsplit("/", 1)[-1]
                # Simulate an issue whose detail updated timestamp bumped after search
                detail_ts = "2026-12-09T19:00:00.000+0000" if key == "PROJ-1" else same_ts
                return json.dumps(
                    {
                        "id": f"id-{key}",
                        "key": key,
                        "fields": {
                            "summary": f"Summary {key}",
                            "status": {"name": "Open"},
                            "issuetype": {"name": "Task"},
                            "priority": {"name": "Medium"},
                            "created": "2026-12-09T10:00:00.000+0000",
                            "updated": detail_ts,
                            "description": f"Body {key}",
                            "comment": {"comments": []},
                            "attachment": [],
                        },
                    }
                ).encode()
            raise AssertionError(f"Unexpected URL: {req.full_url}")

        client = AtlassianClient(
            base_url="https://example.atlassian.net",
            email="bot@example.org",
            token="synth-token",
            opener=fake_opener,
        )

        # Non-incremental bounded DESC scan collects only PROJ-3 and must NOT set incremental watermark
        non_inc = client.collect_jira_issues(self.bucket, jql="project = PROJ ORDER BY updated DESC", limit=1)
        self.assertEqual([r.receipt["origin"]["upstream_id"] for r in non_inc], ["PROJ-3"])

        # Incremental Run 1 with limit=2 collects up to 2 unretained items (PROJ-1, PROJ-2)
        inc1 = client.collect_jira_issues(self.bucket, jql="project = PROJ", limit=2, incremental=True)
        retained_after_inc1 = {r["origin"]["upstream_id"] for r in self.bucket.iter_receipts(connector="jira")}
        self.assertTrue({"PROJ-1", "PROJ-2"}.issubset(retained_after_inc1))
        self.assertLessEqual(sum(1 for r in inc1 if r.created), 2)

        # Detail timestamp 19:00Z on PROJ-1 must NOT have pushed watermark to 19:00Z!
        # Incremental Run 2 with limit=2 pages past already-retained items at same_ts so all 3 are retained.
        all_issues.append(
            {"key": "PROJ-4", "fields": {"summary": "Four", "status": {"name": "Open"}, "updated": same_ts}}
        )
        inc2 = client.collect_jira_issues(self.bucket, jql="project = PROJ", limit=2, incremental=True)
        retained_after_inc2 = {r["origin"]["upstream_id"] for r in self.bucket.iter_receipts(connector="jira")}
        self.assertEqual(retained_after_inc2, {"PROJ-1", "PROJ-2", "PROJ-3", "PROJ-4"})
        self.assertTrue(any(r.receipt["origin"]["upstream_id"] == "PROJ-4" and r.created for r in inc2))

    def test_zero_limit_and_attachment_policy_change_do_not_hide_older_items(self) -> None:
        att_downloads: list[str] = []

        def fake_opener(req: urllib.request.Request, timeout: int) -> bytes:
            parsed = urllib.parse.urlparse(req.full_url)
            qs = urllib.parse.parse_qs(parsed.query)
            if parsed.path == "/rest/api/3/search/jql":
                jql = qs["jql"][0]
                issues = [
                    {
                        "key": "PROJ-10",
                        "fields": {
                            "summary": "Older issue",
                            "status": {"name": "Open"},
                            "updated": "2026-12-09T08:00:00.000+0000",
                        },
                    },
                    {
                        "key": "PROJ-11",
                        "fields": {
                            "summary": "Newer issue",
                            "status": {"name": "Open"},
                            "updated": "2026-12-09T12:00:00.000+0000",
                        },
                    },
                ]
                if 'updated >= "' in jql:
                    wm = jql.split('updated >= "', 1)[1].split('"', 1)[0]
                    if wm > "2026-12-09 08:00":
                        issues = [issues[1]]
                return json.dumps({"issues": issues, "isLast": True}).encode()
            if parsed.path.startswith("/rest/api/2/issue/"):
                key = parsed.path.rsplit("/", 1)[-1]
                ts = "2026-12-09T08:00:00.000+0000" if key == "PROJ-10" else "2026-12-09T12:00:00.000+0000"
                return json.dumps(
                    {
                        "id": f"id-{key}",
                        "key": key,
                        "fields": {
                            "summary": f"Summary {key}",
                            "status": {"name": "Open"},
                            "issuetype": {"name": "Task"},
                            "priority": {"name": "Medium"},
                            "created": "2026-12-09T07:00:00.000+0000",
                            "updated": ts,
                            "description": f"Body {key}",
                            "comment": {"comments": []},
                            "attachment": [
                                {
                                    "id": f"att-{key}",
                                    "filename": f"{key}.txt",
                                    "mimeType": "text/plain",
                                    "content": f"https://example.atlassian.net/secure/attachment/{key}.txt",
                                }
                            ],
                        },
                    }
                ).encode()
            if parsed.path.startswith("/secure/attachment/"):
                att_downloads.append(parsed.path.rsplit("/", 1)[-1])
                return b"att-bytes"
            raise AssertionError(f"Unexpected URL: {req.full_url}")

        client = AtlassianClient(
            base_url="https://example.atlassian.net",
            email="bot@example.org",
            token="synth-token",
            opener=fake_opener,
        )

        # 1. Initial incremental run with limit=0 performs no search and must NOT set watermark to now
        zero_run = client.collect_jira_issues(self.bucket, jql="project = PROJ", limit=0, incremental=True)
        self.assertEqual(zero_run, [])

        # 2. Incremental run with include_attachments=False collects both older (08:00) and newer (12:00) issues
        no_att_run = client.collect_jira_issues(
            self.bucket,
            jql="project = PROJ",
            limit=10,
            include_attachments=False,
            incremental=True,
        )
        self.assertEqual([r.receipt["origin"]["upstream_id"] for r in no_att_run], ["PROJ-10", "PROJ-11"])
        self.assertEqual(att_downloads, [])

        # 3. Switching to include_attachments=True must not reuse the no-attachments watermark (12:00)
        # that would skip PROJ-10 (08:00); both PROJ-10 and PROJ-11 must acquire their attachments!
        with_att_run = client.collect_jira_issues(
            self.bucket,
            jql="project = PROJ",
            limit=10,
            include_attachments=True,
            incremental=True,
        )
        self.assertEqual([r.receipt["origin"]["upstream_id"] for r in with_att_run], ["PROJ-10", "PROJ-11"])
        self.assertEqual(sorted(att_downloads), ["PROJ-10.txt", "PROJ-11.txt"])


if __name__ == "__main__":
    unittest.main()
