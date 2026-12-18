"""Tests for collector.diff/v1 schema, normalization, and source-aware materiality classification."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from collector.bucket import AttachmentInput, CollectorBucket, RenditionInput
from collector.connectors.atlassian import (
    AtlassianClient,
    build_jira_ticket_renditions,
    confluence_page_to_markdown,
    jira_issue_to_markdown,
    jira_issue_to_normalized,
    parse_jira_xml_export,
)
from collector.connectors.email import message_to_markdown
from collector.constants import DIFF_CLASSIFICATIONS, DIFF_SCHEMA
from collector.diff import (
    DiffError,
    DiffPolicy,
    _field_delta,
    classify_receipt_diff,
    is_material_diff,
    normalize_markdown_sections,
    normalize_storage_xhtml,
    validate_diff,
)
from collector.handling import HandlingFloor, detect_handling

DIFF_SCHEMA_PATH = Path(__file__).resolve().parent.parent / "schemas" / "collector-diff-v1.schema.json"


class DiffSchemaAndNormalizationTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)

    def test_diff_schema_file_and_validate_diff_invariants(self) -> None:
        schema = json.loads(DIFF_SCHEMA_PATH.read_text(encoding="utf-8"))
        self.assertEqual(schema["properties"]["schema"]["const"], DIFF_SCHEMA)
        self.assertEqual(set(schema["properties"]["classification"]["enum"]), set(DIFF_CLASSIFICATIONS))

        valid = {
            "schema": DIFF_SCHEMA,
            "previous_receipt_id": "rcpt-000000000000000000000001",
            "receipt_id": "rcpt-000000000000000000000002",
            "previous_upstream_version": "1",
            "upstream_version": "2",
            "classification": "trivial",
            "reasons": ["minor_edit", "upstream_version_bumped"],
            "changed_fields": ["minor_edit", "updated", "version"],
            "changed_sections": [],
            "added_comments_count": 0,
            "attachments_delta": {
                "added": [],
                "removed": [],
                "modified": [],
            },
        }
        self.assertEqual(validate_diff(valid), valid)
        self.assertEqual(set(valid.keys()), set(schema["required"]))
        self.assertFalse(is_material_diff(valid))
        self.assertTrue(is_material_diff("initial"))
        self.assertTrue(is_material_diff("material"))
        self.assertFalse(is_material_diff("identical"))

        with self.assertRaises(DiffError):
            validate_diff({**valid, "classification": "unknown"})
        with self.assertRaises(DiffError):
            validate_diff({**valid, "added_comments_count": -1})
        with self.assertRaises(DiffError):
            validate_diff({**valid, "receipt_id": "bad-id"})

    def test_diff_policy_customization_and_protected_material_fields(self) -> None:
        policy = DiffPolicy.from_mapping(
            {
                "jira_trivial_fields": ["customfield_10999", "Rank", "summary", "status", "security"],
                "confluence_trivial_fields": ["custom_meta", "title"],
                "email_trivial_fields": ["x_spam_score", "subject"],
            }
        )
        # Operator-configured custom noise fields are accepted:
        self.assertTrue(policy.is_trivial_field("jira", "customfield_10999"))
        self.assertTrue(policy.is_trivial_field("jira", "rank"))
        self.assertTrue(policy.is_trivial_field("confluence", "custom_meta"))
        self.assertTrue(policy.is_trivial_field("gmail", "x_spam_score"))

        # Protected semantic/security fields can never be downgraded to trivial:
        for protected in ("summary", "description", "status", "resolution", "security", "comments", "attachments"):
            self.assertFalse(policy.is_trivial_field("jira", protected))
        self.assertFalse(policy.is_trivial_field("confluence", "title"))
        self.assertFalse(policy.is_trivial_field("gmail", "subject"))
        self.assertFalse(policy.is_trivial_field("jira", "unlisted_custom_field"))

    def test_markdown_section_normalization_ignores_volatile_headers_and_whitespace(self) -> None:
        md_v1 = (
            "# Runbook\n\n"
            "- Page ID: 9001\n"
            "- Version: 1\n"
            "- Space: ENG\n"
            "- Updated: 2026-12-09T10:00:00Z\n"
            "- URL: https://example.atlassian.net/wiki/pages/9001\n\n"
            "Intro paragraph.   \n\n\n"
            "## Rollback Steps\n\n"
            "Run step 1.\n"
        )
        md_v2 = (
            "# Runbook\r\n\r\n"
            "- Page ID: 9001\r\n"
            "- Version: 2\r\n"
            "- Space: ENG\r\n"
            "- Updated: 2026-12-10T11:30:00Z\r\n"
            "- URL: https://example.atlassian.net/wiki/pages/9001\r\n\r\n"
            "Intro paragraph.\r\n\r\n"
            "## Rollback Steps   \r\n\r\n"
            "Run step 1.  \r\n"
        )
        sections_v1 = normalize_markdown_sections(md_v1)
        sections_v2 = normalize_markdown_sections(md_v2)
        self.assertEqual([slug for slug, _ in sections_v1], ["runbook", "rollback-steps"])
        self.assertEqual(sections_v1, sections_v2)

        md_v3 = md_v2.replace("Run step 1.", "Run step 2.")
        sections_v3 = normalize_markdown_sections(md_v3)
        self.assertEqual(sections_v1[0], sections_v3[0])
        self.assertNotEqual(sections_v1[1], sections_v3[1])

    def test_storage_xhtml_normalization_ignores_macro_uuid_and_attr_order_but_catches_link_changes(self) -> None:
        xhtml_v1 = (
            '<h2>Overview</h2>'
            '<ac:structured-macro ac:name="info" ac:schema-version="1" ac:macro-id="1111-2222">'
            '<ac:parameter ac:name="title">Note</ac:parameter>'
            '<ac:rich-text-body><p local-id="abc">Keep <a href="https://example.org/a">doc</a></p></ac:rich-text-body>'
            '</ac:structured-macro>'
        )
        xhtml_v2 = (
            '<h2>Overview  </h2>\n'
            '<ac:structured-macro ac:macro-id="9999-8888" ac:name="info" ac:schema-version="1">\n'
            '  <ac:parameter ac:name="title">Note</ac:parameter>\n'
            "  <ac:rich-text-body>\n"
            '    <p local-id="xyz">Keep <a href="https://example.org/a">doc</a>  </p>\n'
            "  </ac:rich-text-body>\n"
            '</ac:structured-macro>\n'
        )
        norm_v1, sec_v1 = normalize_storage_xhtml(xhtml_v1)
        norm_v2, sec_v2 = normalize_storage_xhtml(xhtml_v2)
        self.assertEqual(norm_v1, norm_v2)
        self.assertEqual(sec_v1, sec_v2)
        self.assertEqual([s for s, _ in sec_v1], ["overview"])

        # Changing href without changing visible link text must change normalized XHTML:
        xhtml_v3 = xhtml_v2.replace("https://example.org/a", "https://example.org/b")
        norm_v3, _ = normalize_storage_xhtml(xhtml_v3)
        self.assertNotEqual(norm_v1, norm_v3)

        # CDATA inside Confluence code macro, pre/code whitespace, and inline element spacing must be preserved:
        cdata_v1 = (
            "<h2>Code</h2>"
            '<ac:structured-macro ac:name="code" ac:macro-id="c-1">'
            "<ac:plain-text-body><![CDATA[def check():\n    return True\n]]></ac:plain-text-body>"
            "</ac:structured-macro>"
        )
        cdata_v2 = cdata_v1.replace("return True", "return False")
        cdata_indent = cdata_v1.replace("    return True", "        return True")
        self.assertNotEqual(normalize_storage_xhtml(cdata_v1)[0], normalize_storage_xhtml(cdata_v2)[0])
        self.assertNotEqual(normalize_storage_xhtml(cdata_v1)[0], normalize_storage_xhtml(cdata_indent)[0])

        pre_v1 = "<h2>Snippet</h2><pre>line 1\n  line 2</pre>"
        pre_v2 = "<h2>Snippet</h2><pre>line 1\n    line 2</pre>"
        self.assertNotEqual(normalize_storage_xhtml(pre_v1)[0], normalize_storage_xhtml(pre_v2)[0])

        inline_v1 = "<h2>Inline</h2><p>alpha <strong>beta</strong></p>"
        inline_v2 = "<h2>Inline</h2><p>alpha<strong>beta</strong></p>"
        self.assertNotEqual(normalize_storage_xhtml(inline_v1)[0], normalize_storage_xhtml(inline_v2)[0])

    def test_arbitrary_markdown_preserves_version_bullets_and_detects_section_reordering(self) -> None:
        # Arbitrary user markdown (without collector - Page ID: / - URL: header) must not strip - Version:
        req_v1 = "# Release Requirements\n\n- Version: 1\n- Target: Production\n"
        req_v2 = "# Release Requirements\n\n- Version: 2\n- Target: Production\n"
        self.assertNotEqual(normalize_markdown_sections(req_v1), normalize_markdown_sections(req_v2))


class FieldDeltaTests(unittest.TestCase):
    def test_reports_sorted_added_removed_modified_and_change_flag(self) -> None:
        delta, changed = _field_delta({"a": 1, "b": 2, "c": 3}, {"b": 2, "c": 4, "d": 5, "e": 6})
        self.assertEqual(delta, {"added": ["d", "e"], "removed": ["a"], "modified": ["c"]})
        self.assertTrue(changed)

    def test_equal_maps_report_no_change(self) -> None:
        delta, changed = _field_delta({"a": ("x", "y")}, {"a": ("x", "y")})
        self.assertEqual(delta, {"added": [], "removed": [], "modified": []})
        self.assertFalse(changed)


class SourceAwareDiffClassificationTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.bucket = CollectorBucket(self.root / "bucket")

    def _record_jira_issue(
        self,
        issue: dict[str, object],
        *,
        attachments: list[AttachmentInput] | None = None,
        explicit_cui: bool = False,
        explicit_markings: list[str] | None = None,
        scan_completeness: str = "complete",
    ) -> dict[str, object]:
        base_url = "https://example.atlassian.net"
        key = str(issue["key"])
        fields = issue.get("fields")
        assert isinstance(fields, dict)
        raw_bytes = (json.dumps(issue, indent=2, sort_keys=True) + "\n").encode("utf-8")
        md_bytes = jira_issue_to_markdown(issue, base_url).encode("utf-8")
        renditions = build_jira_ticket_renditions(
            key,
            normalized_ticket=jira_issue_to_normalized(issue, base_url),
            markdown_bytes=md_bytes,
        )
        handling = detect_handling(
            md_bytes,
            mime="text/markdown",
            floor=HandlingFloor("restricted", explicit_cui, tuple(explicit_markings or ())),
        )
        updated = str(fields.get("updated") or "").strip() or None
        return self.bucket.record(
            connector="jira",
            origin_kind="declared-remote",
            system="jira",
            instance=base_url,
            upstream_id=key,
            upstream_version=updated,
            locator=f"{base_url}/browse/{key}",
            artifact_bytes=raw_bytes,
            artifact_filename=f"{key}.json",
            artifact_mime="application/json",
            renditions=renditions,
            attachments=attachments or [],
            handling=handling,
            metadata={"issue_key": key},
            scan_completeness=scan_completeness,
        ).receipt

    def _record_confluence_page(
        self,
        page: dict[str, object],
        *,
        attachments: list[AttachmentInput] | None = None,
        explicit_cui: bool = False,
    ) -> dict[str, object]:
        base = "https://example.atlassian.net/wiki"
        pid = str(page["id"])
        ver_obj = page.get("version")
        assert isinstance(ver_obj, dict)
        ver_num = str(ver_obj.get("number"))
        raw_bytes = (json.dumps(page, indent=2, sort_keys=True) + "\n").encode("utf-8")
        body_obj = page.get("body")
        assert isinstance(body_obj, dict)
        storage_str = str((body_obj.get("storage") or {}).get("value") or "")
        md_bytes = confluence_page_to_markdown(page, base).encode("utf-8")
        renditions = [
            RenditionInput(role="markdown", data=md_bytes, filename=f"confluence-{pid}.md", mime="text/markdown"),
            RenditionInput(
                role="storage-xhtml",
                data=storage_str.encode("utf-8"),
                filename=f"confluence-{pid}.xhtml",
                mime="application/xhtml+xml",
            ),
        ]
        handling = detect_handling(md_bytes, mime="text/markdown", floor=HandlingFloor("restricted", explicit_cui))
        return self.bucket.record(
            connector="confluence",
            origin_kind="declared-remote",
            system="confluence",
            instance=base,
            upstream_id=pid,
            upstream_version=ver_num,
            locator=f"{base}/pages/{pid}",
            artifact_bytes=raw_bytes,
            artifact_filename=f"confluence-{pid}.json",
            artifact_mime="application/json",
            renditions=renditions,
            attachments=attachments or [],
            handling=handling,
            metadata={"page_id": pid, "title": str(page.get("title") or "")},
        ).receipt

    def test_jira_initial_identical_trivial_rank_sprint_and_material_transitions(self) -> None:
        base_issue: dict[str, object] = {
            "id": "10001",
            "key": "PROJ-10",
            "fields": {
                "summary": "Implement token validation",
                "status": {"name": "In Progress"},
                "resolution": None,
                "priority": {"name": "High"},
                "issuetype": {"name": "Task"},
                "assignee": {"displayName": "Alice"},
                "reporter": {"displayName": "Bob"},
                "labels": ["auth"],
                "fixVersions": [{"name": "1.0"}],
                "components": [{"name": "api"}],
                "security": {"name": "Internal"},
                "created": "2026-12-01T10:00:00.000+0000",
                "updated": "2026-12-09T10:00:00.000+0000",
                "description": "Validate incoming bearer tokens.\n\n## Acceptance\n\nReject expired tokens.",
                "comment": {
                    "comments": [
                        {
                            "id": "c1",
                            "author": {"displayName": "Alice"},
                            "created": "2026-12-09T10:00:00.000+0000",
                            "body": "Initial note.",
                        }
                    ]
                },
                "customfield_10019": "0|i00001:",
            },
            "changelog": {
                "histories": [
                    {
                        "id": "h1",
                        "created": "2026-12-01T10:00:00.000+0000",
                        "items": [{"field": "status", "fieldId": "status"}],
                    }
                ]
            },
        }
        r1 = self._record_jira_issue(base_issue)

        # 1. Initial observation:
        d_init = classify_receipt_diff(None, r1, bucket=self.bucket)
        self.assertEqual(d_init["classification"], "initial")
        self.assertIsNone(d_init["previous_receipt_id"])
        self.assertEqual(d_init["reasons"], ["initial_observation"])

        # 2. Identical observation:
        d_same = classify_receipt_diff(r1, r1, bucket=self.bucket)
        self.assertEqual(d_same["classification"], "identical")
        self.assertEqual(d_same["reasons"], ["unchanged"])

        # 3. Trivial update: Jira board Rank + Sprint order changed in changelog/customfield
        rank_issue = json.loads(json.dumps(base_issue))
        rank_issue["fields"]["updated"] = "2026-12-09T11:00:00.000+0000"
        rank_issue["fields"]["customfield_10019"] = "0|i00009:"
        rank_issue["fields"]["lastViewed"] = "2026-12-09T11:00:00.000+0000"
        rank_issue["changelog"]["histories"].append(
            {
                "id": "h2",
                "created": "2026-12-09T11:00:00.000+0000",
                "items": [
                    {"field": "Rank", "fieldId": "customfield_10019"},
                    {"field": "Sprint", "fieldId": "customfield_10020"},
                ],
            }
        )
        r2 = self._record_jira_issue(rank_issue)
        d_triv = classify_receipt_diff(r1, r2, bucket=self.bucket)
        self.assertEqual(d_triv["classification"], "trivial")
        self.assertIn("rank", d_triv["changed_fields"])
        self.assertIn("sprint", d_triv["changed_fields"])
        self.assertEqual(d_triv["changed_sections"], [])
        self.assertEqual(d_triv["added_comments_count"], 0)

        # 4. Unknown custom field in changelog/fields fails closed to material:
        unknown_cf_issue = json.loads(json.dumps(rank_issue))
        unknown_cf_issue["fields"]["updated"] = "2026-12-09T11:30:00.000+0000"
        unknown_cf_issue["fields"]["customfield_99999"] = "Target Environment: Prod"
        r2_unknown = self._record_jira_issue(unknown_cf_issue)
        d_unknown = classify_receipt_diff(r2, r2_unknown, bucket=self.bucket)
        self.assertEqual(d_unknown["classification"], "material")
        self.assertIn("customfield_99999", d_unknown["changed_fields"])

        # But if customfield_99999 is configured in profile jira_trivial_fields, it classifies as trivial:
        custom_policy = DiffPolicy.from_mapping({"jira_trivial_fields": ["customfield_99999"]})
        d_allowlisted = classify_receipt_diff(r2, r2_unknown, bucket=self.bucket, policy=custom_policy)
        self.assertEqual(d_allowlisted["classification"], "trivial")

        # 5. Material update: status/resolution, description section, new comment, and attachment delta
        mat_issue = json.loads(json.dumps(rank_issue))
        mat_issue["fields"]["updated"] = "2026-12-09T12:00:00.000+0000"
        mat_issue["fields"]["status"] = {"name": "Done"}
        mat_issue["fields"]["resolution"] = {"name": "Done"}
        mat_issue["fields"]["description"] = (
            "Validate incoming bearer tokens.\n\n## Acceptance\n\nReject expired and revoked tokens."
        )
        mat_issue["fields"]["comment"]["comments"].append(
            {
                "id": "c2",
                "author": {"displayName": "Bob"},
                "created": "2026-12-09T12:00:00.000+0000",
                "body": "Verified in staging with CUI//SP-CTI test vector.",
            }
        )
        r3 = self._record_jira_issue(
            mat_issue,
            attachments=[AttachmentInput(attachment_id="a1", filename="proof.txt", data=b"ok", mime="text/plain")],
        )
        d_mat = classify_receipt_diff(r2, r3, bucket=self.bucket)
        self.assertEqual(d_mat["classification"], "material")
        self.assertIn("status", d_mat["changed_fields"])
        self.assertIn("resolution", d_mat["changed_fields"])
        self.assertIn("description", d_mat["changed_fields"])
        self.assertIn("comments", d_mat["changed_fields"])
        self.assertIn("attachments", d_mat["changed_fields"])
        self.assertIn("acceptance", d_mat["changed_sections"])
        self.assertEqual(d_mat["added_comments_count"], 1)
        self.assertEqual(d_mat["attachments_delta"], {"added": ["a1"], "removed": [], "modified": []})
        # Ensure zero CUI body snippets leak into the diff summary:
        serialized = json.dumps(d_mat)
        self.assertNotIn("CUI//SP-CTI", serialized)
        self.assertNotIn("revoked tokens", serialized)

    def test_confluence_minor_edit_and_macro_noise_vs_prose_title_label_and_link_changes(self) -> None:
        page_v1: dict[str, object] = {
            "id": "9001",
            "title": "System Architecture",
            "space": {"key": "ENG"},
            "version": {"number": 1, "when": "2026-12-09T10:00:00Z", "minorEdit": False, "message": "Initial"},
            "metadata": {"labels": {"results": [{"name": "arch"}]}},
            "body": {
                "storage": {
                    "value": (
                        "<h2>Overview</h2>"
                        '<ac:structured-macro ac:name="info" ac:schema-version="1" ac:macro-id="m-1">'
                        "<ac:rich-text-body><p local-id=\"p-1\">Service boundary details.</p></ac:rich-text-body>"
                        "</ac:structured-macro>"
                        "<h2>Operations</h2><p>Runbook link: <a href=\"https://example.org/v1\">guide</a></p>"
                    )
                }
            },
        }
        r1 = self._record_confluence_page(page_v1)

        # v2: minorEdit=True, macro-id rotated, attribute order flipped, trailing whitespace added
        page_v2 = json.loads(json.dumps(page_v1))
        page_v2["version"] = {
            "number": 2,
            "when": "2026-12-09T11:00:00Z",
            "minorEdit": True,
            "message": "Formatting touch-up",
        }
        page_v2["body"]["storage"]["value"] = (
            "<h2>Overview  </h2>\n"
            '<ac:structured-macro ac:macro-id="m-999" ac:name="info" ac:schema-version="1">\n'
            '  <ac:rich-text-body><p local-id="p-999">Service boundary details.  </p></ac:rich-text-body>\n'
            "</ac:structured-macro>\n"
            '<h2>Operations</h2><p>Runbook link: <a href="https://example.org/v1">guide</a></p>\n'
        )
        r2 = self._record_confluence_page(page_v2)
        d_triv = classify_receipt_diff(r1, r2, bucket=self.bucket)
        self.assertEqual(d_triv["classification"], "trivial")
        self.assertEqual(d_triv["changed_sections"], [])
        self.assertIn("minor_edit", d_triv["reasons"])

        # v3: author still marks minorEdit=True, but actually edits prose in Operations section -> MUST be material!
        page_v3 = json.loads(json.dumps(page_v2))
        page_v3["version"]["number"] = 3
        page_v3["version"]["minorEdit"] = True
        page_v3["body"]["storage"]["value"] = page_v2["body"]["storage"]["value"].replace(
            "Service boundary details.",
            "Updated service boundary and auth contract.",
        )
        r3 = self._record_confluence_page(page_v3)
        d_prose = classify_receipt_diff(r2, r3, bucket=self.bucket)
        self.assertEqual(d_prose["classification"], "material")
        self.assertIn("overview", d_prose["changed_sections"])
        self.assertIn("prose_changed", d_prose["reasons"])

        # v4: link href changed in Operations section while visible link text 'guide' stayed identical -> material!
        page_v4 = json.loads(json.dumps(page_v3))
        page_v4["version"]["number"] = 4
        page_v4["body"]["storage"]["value"] = page_v3["body"]["storage"]["value"].replace(
            "https://example.org/v1",
            "https://example.org/v2",
        )
        r4 = self._record_confluence_page(page_v4)
        d_link = classify_receipt_diff(r3, r4, bucket=self.bucket)
        self.assertEqual(d_link["classification"], "material")
        self.assertIn("operations", d_link["changed_sections"])

        # v5: label added -> material!
        page_v5 = json.loads(json.dumps(page_v4))
        page_v5["version"]["number"] = 5
        page_v5["metadata"]["labels"]["results"].append({"name": "security-reviewed"})
        r5 = self._record_confluence_page(page_v5)
        d_label = classify_receipt_diff(r4, r5, bucket=self.bucket)
        self.assertEqual(d_label["classification"], "material")
        self.assertIn("labels", d_label["changed_fields"])

    def test_email_dropbox_jira_xml_and_binary_fail_closed_behavior(self) -> None:
        # 1. Gmail trivial metadata churn vs subject/body change
        msg_v1 = {
            "id": "m-100",
            "thread": "t-100",
            "internalDate": "1733745600000",
            "historyId": "5001",
            "labelIds": ["INBOX", "UNREAD"],
            "subject": "Quarterly Architecture Review",
            "from": "lead@example.org",
            "to": "team@example.org",
            "body": "Please review section 2.",
            "attachments": [],
        }
        msg_v2 = {
            **msg_v1,
            "historyId": "5002",
            "labelIds": ["INBOX"],
        }

        def _rec_gmail(msg: dict[str, object]) -> dict[str, object]:
            md = message_to_markdown(msg).encode("utf-8")
            return self.bucket.record(
                connector="gmail",
                origin_kind="declared-remote",
                system="gmail",
                instance="team@example.org",
                upstream_id="m-100",
                upstream_version=str(msg["internalDate"]),
                locator="https://mail.google.com/mail/u/0/#inbox/m-100",
                artifact_bytes=(json.dumps(msg, sort_keys=True) + "\n").encode("utf-8"),
                artifact_filename="gmail-m-100.json",
                artifact_mime="application/json",
                renditions=[RenditionInput(role="markdown", data=md, filename="gmail-m-100.md", mime="text/markdown")],
                handling=detect_handling(md, mime="text/markdown"),
            ).receipt

        gm1 = _rec_gmail(msg_v1)
        gm2 = _rec_gmail(msg_v2)
        d_gm_triv = classify_receipt_diff(gm1, gm2, bucket=self.bucket)
        self.assertEqual(d_gm_triv["classification"], "trivial")
        self.assertIn("label_ids", d_gm_triv["changed_fields"])

        msg_v3 = {**msg_v2, "body": "Please review sections 2 and 3 immediately."}
        gm3 = _rec_gmail(msg_v3)
        d_gm_mat = classify_receipt_diff(gm2, gm3, bucket=self.bucket)
        self.assertEqual(d_gm_mat["classification"], "material")
        self.assertIn("body", d_gm_mat["changed_fields"])

        # 2. Jira XML export in dropbox: export_generated timestamp churn is trivial
        xml_v1 = (
            b'<?xml version="1.0"?><rss><!-- RSS generated by JIRA at 10:00 --><channel>'
            b"<link>https://example.atlassian.net</link><item><key>OPS-1</key>"
            b"<link>https://example.atlassian.net/browse/OPS-1</link><summary>XML Item</summary>"
            b"<type>Task</type><status>Open</status><priority>High</priority>"
            b"<created>Wed, 09 Dec 2026 10:00:00 +0000</created>"
            b"<updated>Wed, 09 Dec 2026 10:00:00 +0000</updated>"
            b"<description>&lt;p&gt;Same description.&lt;/p&gt;</description></item></channel></rss>"
        )
        xml_v2 = xml_v1.replace(b"RSS generated by JIRA at 10:00", b"RSS generated by JIRA at 11:00")
        parsed1 = parse_jira_xml_export(xml_v1)
        parsed2 = parse_jira_xml_export(xml_v2)
        xr1 = self.bucket.record(
            connector="human-dropbox",
            origin_kind="local-path",
            system="human-dropbox",
            instance=None,
            upstream_id="OPS-1.xml",
            upstream_version=None,
            locator="OPS-1.xml",
            artifact_bytes=xml_v1,
            artifact_filename="OPS-1.xml",
            artifact_mime="application/xml",
            renditions=build_jira_ticket_renditions("OPS-1", normalized_ticket=parsed1),
            handling=detect_handling(xml_v1, mime="application/xml"),
        ).receipt
        xr2 = self.bucket.record(
            connector="human-dropbox",
            origin_kind="local-path",
            system="human-dropbox",
            instance=None,
            upstream_id="OPS-1.xml",
            upstream_version=None,
            locator="OPS-1.xml",
            artifact_bytes=xml_v2,
            artifact_filename="OPS-1.xml",
            artifact_mime="application/xml",
            renditions=build_jira_ticket_renditions("OPS-1", normalized_ticket=parsed2),
            handling=detect_handling(xml_v2, mime="application/xml"),
        ).receipt
        d_xml = classify_receipt_diff(xr1, xr2, bucket=self.bucket)
        self.assertEqual(d_xml["classification"], "trivial")
        self.assertIn("export_generated", d_xml["changed_fields"])

        # 3. Binary artifact (.pdf): version bump with identical bytes is trivial; changed bytes is material
        pdf_v1 = self.bucket.record(
            connector="human-dropbox",
            origin_kind="declared-remote",
            system="gdrive",
            instance="drive-folder-1",
            upstream_id="file-77",
            upstream_version="2026-12-09T10:00:00Z",
            locator="https://drive.google.com/file/d/file-77/view",
            artifact_bytes=b"%PDF-1.4 binary payload v1",
            artifact_filename="policy.pdf",
            artifact_mime="application/pdf",
            handling=detect_handling(b"%PDF-1.4 binary payload v1", mime="application/pdf"),
        ).receipt
        pdf_v2_same_bytes = self.bucket.record(
            connector="human-dropbox",
            origin_kind="declared-remote",
            system="gdrive",
            instance="drive-folder-1",
            upstream_id="file-77",
            upstream_version="2026-12-09T11:00:00Z",
            locator="https://drive.google.com/file/d/file-77/view",
            artifact_bytes=b"%PDF-1.4 binary payload v1",
            artifact_filename="policy.pdf",
            artifact_mime="application/pdf",
            handling=detect_handling(b"%PDF-1.4 binary payload v1", mime="application/pdf"),
        ).receipt
        d_pdf_triv = classify_receipt_diff(pdf_v1, pdf_v2_same_bytes, bucket=self.bucket)
        self.assertEqual(d_pdf_triv["classification"], "trivial")
        self.assertEqual(d_pdf_triv["reasons"], ["upstream_version_bumped"])

        pdf_v3_new_bytes = self.bucket.record(
            connector="human-dropbox",
            origin_kind="declared-remote",
            system="gdrive",
            instance="drive-folder-1",
            upstream_id="file-77",
            upstream_version="2026-12-09T12:00:00Z",
            locator="https://drive.google.com/file/d/file-77/view",
            artifact_bytes=b"%PDF-1.4 binary payload v3 modified",
            artifact_filename="policy.pdf",
            artifact_mime="application/pdf",
            handling=detect_handling(b"%PDF-1.4 binary payload v3 modified", mime="application/pdf"),
        ).receipt
        d_pdf_mat = classify_receipt_diff(pdf_v2_same_bytes, pdf_v3_new_bytes, bucket=self.bucket)
        self.assertEqual(d_pdf_mat["classification"], "material")
        self.assertIn("binary_artifact_changed", d_pdf_mat["reasons"])
        self.assertIn("artifact", d_pdf_mat["changed_fields"])

        # 4. Handling / CUI escalation on otherwise identical bytes is always material:
        pdf_v4_cui = self.bucket.record(
            connector="human-dropbox",
            origin_kind="declared-remote",
            system="gdrive",
            instance="drive-folder-1",
            upstream_id="file-77",
            upstream_version="2026-12-09T12:00:00Z",
            locator="https://drive.google.com/file/d/file-77/view",
            artifact_bytes=b"%PDF-1.4 binary payload v3 modified",
            artifact_filename="policy.pdf",
            artifact_mime="application/pdf",
            handling=detect_handling(
                b"%PDF-1.4 binary payload v3 modified",
                mime="application/pdf",
                floor=HandlingFloor("restricted", True, ("CUI//SP-PRVCY",)),
            ),
        ).receipt
        d_cui = classify_receipt_diff(pdf_v3_new_bytes, pdf_v4_cui, bucket=self.bucket)
        self.assertEqual(d_cui["classification"], "material")
        self.assertIn("handling_changed", d_cui["reasons"])
        self.assertIn("handling", d_cui["changed_fields"])

    def test_bucket_upstream_index_tracks_diff_history_and_latest_material_receipt_id(self) -> None:
        # v1: initial markdown note
        s1 = self.bucket.record(
            connector="human-dropbox",
            origin_kind="local-path",
            system="human-dropbox",
            instance=None,
            upstream_id="guides/deploy.md",
            upstream_version=None,
            locator="guides/deploy.md",
            artifact_bytes=b"# Deployment Guide\n\nRun step 1.\n",
            artifact_filename="deploy.md",
            artifact_mime="text/markdown",
            handling=detect_handling(b"# Deployment Guide\n\nRun step 1.\n", mime="text/markdown"),
        )
        self.assertTrue(s1.created)
        assert s1.diff is not None
        self.assertEqual(s1.diff["classification"], "initial")
        self.assertIsNone(s1.diff["previous_receipt_id"])

        idx1 = self.bucket.get_upstream_index(s1.receipt["origin"])
        assert idx1 is not None
        self.assertEqual(idx1["latest_receipt_id"], s1.receipt["receipt_id"])
        self.assertEqual(idx1["latest_material_receipt_id"], s1.receipt["receipt_id"])
        self.assertEqual(idx1["history"][0]["diff"]["classification"], "initial")

        # v2: trivial trailing whitespace change
        s2 = self.bucket.record(
            connector="human-dropbox",
            origin_kind="local-path",
            system="human-dropbox",
            instance=None,
            upstream_id="guides/deploy.md",
            upstream_version=None,
            locator="guides/deploy.md",
            artifact_bytes=b"# Deployment Guide   \r\n\r\nRun step 1.   \r\n\r\n",
            artifact_filename="deploy.md",
            artifact_mime="text/markdown",
            handling=detect_handling(b"# Deployment Guide\n\nRun step 1.\n", mime="text/markdown"),
        )
        self.assertTrue(s2.created)
        assert s2.diff is not None
        self.assertEqual(s2.diff["classification"], "trivial")
        self.assertEqual(s2.diff["previous_receipt_id"], s1.receipt["receipt_id"])

        idx2 = self.bucket.get_upstream_index(s2.receipt["origin"])
        assert idx2 is not None
        self.assertEqual(idx2["latest_receipt_id"], s2.receipt["receipt_id"])
        # latest_material_receipt_id must remain pointing to v1 across trivial churn!
        self.assertEqual(idx2["latest_material_receipt_id"], s1.receipt["receipt_id"])
        self.assertEqual(idx2["history"][1]["diff"]["classification"], "trivial")

        # Re-observing v2 is idempotent: returns identical diff on StoredReceipt without clobbering history[1].diff
        s2_repeat = self.bucket.record(
            connector="human-dropbox",
            origin_kind="local-path",
            system="human-dropbox",
            instance=None,
            upstream_id="guides/deploy.md",
            upstream_version=None,
            locator="guides/deploy.md",
            artifact_bytes=b"# Deployment Guide   \r\n\r\nRun step 1.   \r\n\r\n",
            artifact_filename="deploy.md",
            artifact_mime="text/markdown",
            handling=detect_handling(b"# Deployment Guide\n\nRun step 1.\n", mime="text/markdown"),
        )
        self.assertFalse(s2_repeat.created)
        assert s2_repeat.diff is not None
        self.assertEqual(s2_repeat.diff["classification"], "identical")
        idx2_after = self.bucket.get_upstream_index(s2.receipt["origin"])
        assert idx2_after is not None
        self.assertEqual(idx2_after["history"][1]["diff"]["classification"], "trivial")
        self.assertEqual(idx2_after["latest_material_receipt_id"], s1.receipt["receipt_id"])

        # v3: material prose update advances latest_material_receipt_id to v3
        s3 = self.bucket.record(
            connector="human-dropbox",
            origin_kind="local-path",
            system="human-dropbox",
            instance=None,
            upstream_id="guides/deploy.md",
            upstream_version=None,
            locator="guides/deploy.md",
            artifact_bytes=b"# Deployment Guide\n\nRun step 1 and verify checksums.\n",
            artifact_filename="deploy.md",
            artifact_mime="text/markdown",
            handling=detect_handling(b"# Deployment Guide\n\nRun step 1 and verify checksums.\n", mime="text/markdown"),
        )
        self.assertTrue(s3.created)
        assert s3.diff is not None
        self.assertEqual(s3.diff["classification"], "material")
        self.assertEqual(s3.diff["previous_receipt_id"], s2.receipt["receipt_id"])

        idx3 = self.bucket.get_upstream_index(s3.receipt["origin"])
        assert idx3 is not None
        self.assertEqual(idx3["latest_receipt_id"], s3.receipt["receipt_id"])
        self.assertEqual(idx3["latest_material_receipt_id"], s3.receipt["receipt_id"])
        self.assertEqual(idx3["history"][2]["diff"]["classification"], "material")

        # Direct diff_receipts helper works between arbitrary revisions (e.g. v1 -> v3):
        direct_diff = self.bucket.diff_receipts(s1.receipt["receipt_id"], s3.receipt["receipt_id"])
        self.assertEqual(direct_diff["classification"], "material")
        self.assertEqual(direct_diff["previous_receipt_id"], s1.receipt["receipt_id"])
        self.assertEqual(direct_diff["receipt_id"], s3.receipt["receipt_id"])

    def test_review_regressions_cdata_reorder_binary_rendition_no_attachments_and_confluence_expand(
        self,
    ) -> None:
        # 1. Reordering Markdown sections without editing section bodies must classify as material:
        md_order_1 = b"# Runbook\n\n## Step A\n\nRun A.\n\n## Step B\n\nRun B.\n"
        md_order_2 = b"# Runbook\n\n## Step B\n\nRun B.\n\n## Step A\n\nRun A.\n"
        self.bucket.record(
            connector="human-dropbox",
            origin_kind="local-path",
            system="human-dropbox",
            instance=None,
            upstream_id="order.md",
            upstream_version=None,
            locator="order.md",
            artifact_bytes=md_order_1,
            artifact_filename="order.md",
            artifact_mime="text/markdown",
            handling=detect_handling(md_order_1, mime="text/markdown"),
        )
        ord_2 = self.bucket.record(
            connector="human-dropbox",
            origin_kind="local-path",
            system="human-dropbox",
            instance=None,
            upstream_id="order.md",
            upstream_version=None,
            locator="order.md",
            artifact_bytes=md_order_2,
            artifact_filename="order.md",
            artifact_mime="text/markdown",
            handling=detect_handling(md_order_2, mime="text/markdown"),
        )
        assert ord_2.diff is not None
        self.assertEqual(ord_2.diff["classification"], "material")
        self.assertTrue(ord_2.diff["changed_sections"])

        # 2. Binary PDF with changed bytes must classify as material even when accompanied by identical text rendition:
        self.bucket.record(
            connector="human-dropbox",
            origin_kind="declared-remote",
            system="gdrive",
            instance="folder-1",
            upstream_id="doc-bin",
            upstream_version="1",
            locator="https://drive.google.com/file/d/doc-bin/view",
            artifact_bytes=b"%PDF-1.4 diagram v1",
            artifact_filename="arch.pdf",
            artifact_mime="application/pdf",
            renditions=[
                RenditionInput(role="plain-text", data=b"Same caption text\n", filename="arch.txt", mime="text/plain")
            ],
            handling=detect_handling(b"Same caption text\n", mime="text/plain"),
        )
        bin_2 = self.bucket.record(
            connector="human-dropbox",
            origin_kind="declared-remote",
            system="gdrive",
            instance="folder-1",
            upstream_id="doc-bin",
            upstream_version="2",
            locator="https://drive.google.com/file/d/doc-bin/view",
            artifact_bytes=b"%PDF-1.4 diagram v2 modified image bytes",
            artifact_filename="arch.pdf",
            artifact_mime="application/pdf",
            renditions=[
                RenditionInput(role="plain-text", data=b"Same caption text\n", filename="arch.txt", mime="text/plain")
            ],
            handling=detect_handling(b"Same caption text\n", mime="text/plain"),
        )
        assert bin_2.diff is not None
        self.assertEqual(bin_2.diff["classification"], "material")
        self.assertIn("binary_artifact_changed", bin_2.diff["reasons"])
        self.assertIn("artifact", bin_2.diff["changed_fields"])

        # 3. Unchanged binary artifact bytes with a materially updated markdown rendition must classify as material:
        bin_3 = self.bucket.record(
            connector="human-dropbox",
            origin_kind="declared-remote",
            system="gdrive",
            instance="folder-1",
            upstream_id="doc-bin",
            upstream_version="2",
            locator="https://drive.google.com/file/d/doc-bin/view",
            artifact_bytes=b"%PDF-1.4 diagram v2 modified image bytes",
            artifact_filename="arch.pdf",
            artifact_mime="application/pdf",
            renditions=[
                RenditionInput(
                    role="plain-text",
                    data=b"Updated caption text\n",
                    filename="arch.txt",
                    mime="text/plain",
                )
            ],
            handling=detect_handling(b"Updated caption text\n", mime="text/plain"),
        )
        assert bin_3.diff is not None
        self.assertEqual(bin_3.diff["classification"], "material")
        self.assertIn("prose_changed", bin_3.diff["reasons"])

        # 4. Jira & Gmail with --no-attachments (empty receipt.attachments) still detect upstream attachment changes:
        jira_no_att_1 = self._record_jira_issue(
            {
                "id": "20001",
                "key": "PROJ-20",
                "fields": {
                    "summary": "Attachment metadata check",
                    "status": {"name": "Open"},
                    "updated": "2026-12-09T10:00:00.000+0000",
                    "description": "Body",
                    "comment": {"comments": []},
                    "attachment": [],
                },
            },
            attachments=[],
        )
        jira_no_att_2 = self._record_jira_issue(
            {
                "id": "20001",
                "key": "PROJ-20",
                "fields": {
                    "summary": "Attachment metadata check",
                    "status": {"name": "Open"},
                    "updated": "2026-12-09T11:00:00.000+0000",
                    "description": "Body",
                    "comment": {"comments": []},
                    "attachment": [{"id": "900", "filename": "design.pdf", "size": 1024}],
                },
            },
            attachments=[],
        )
        d_jira_att = classify_receipt_diff(jira_no_att_1, jira_no_att_2, bucket=self.bucket)
        self.assertEqual(d_jira_att["classification"], "material")
        self.assertIn("attachments", d_jira_att["changed_fields"])
        self.assertEqual(d_jira_att["attachments_delta"]["added"], ["900"])

        gm_no_att_1 = {
            "id": "m-200",
            "thread": "t-200",
            "internalDate": "1733745600000",
            "subject": "Spec attached",
            "from": "a@example.org",
            "to": "b@example.org",
            "body": "See attachment.",
            "attachments": [],
        }
        gm_no_att_2 = {
            **gm_no_att_1,
            "internalDate": "1733745700000",
            "attachments": [{"att": "a-9", "name": "spec.pdf", "mime": "application/pdf"}],
        }
        g_rcpt_1 = self.bucket.record(
            connector="gmail",
            origin_kind="declared-remote",
            system="gmail",
            instance="b@example.org",
            upstream_id="m-200",
            upstream_version="1733745600000",
            locator="https://mail.google.com/mail/u/0/#inbox/m-200",
            artifact_bytes=(json.dumps(gm_no_att_1, sort_keys=True) + "\n").encode(),
            artifact_filename="gmail-m-200.json",
            artifact_mime="application/json",
            renditions=[
                RenditionInput(
                    role="markdown",
                    data=message_to_markdown(gm_no_att_1).encode(),
                    filename="gmail-m-200.md",
                    mime="text/markdown",
                )
            ],
            attachments=[],
            handling=detect_handling(b"See attachment.", mime="text/plain"),
        ).receipt
        g_rcpt_2 = self.bucket.record(
            connector="gmail",
            origin_kind="declared-remote",
            system="gmail",
            instance="b@example.org",
            upstream_id="m-200",
            upstream_version="1733745700000",
            locator="https://mail.google.com/mail/u/0/#inbox/m-200",
            artifact_bytes=(json.dumps(gm_no_att_2, sort_keys=True) + "\n").encode(),
            artifact_filename="gmail-m-200.json",
            artifact_mime="application/json",
            renditions=[
                RenditionInput(
                    role="markdown",
                    data=message_to_markdown(gm_no_att_2).encode(),
                    filename="gmail-m-200.md",
                    mime="text/markdown",
                )
            ],
            attachments=[],
            handling=detect_handling(b"See attachment.", mime="text/plain"),
        ).receipt
        d_gm_att = classify_receipt_diff(g_rcpt_1, g_rcpt_2, bucket=self.bucket)
        self.assertEqual(d_gm_att["classification"], "material")
        self.assertIn("attachments", d_gm_att["changed_fields"])
        self.assertEqual(d_gm_att["attachments_delta"]["added"], ["a-9"])

        # 5. AtlassianClient.collect_confluence expands metadata.labels and detects label-only + CDATA changes:
        conf_state = {
            "version": 1,
            "labels": [{"name": "initial"}],
            "code": "echo v1",
        }
        seen_expands: list[str] = []

        def fake_conf_opener(req: object, timeout: int) -> bytes:
            import urllib.parse
            import urllib.request

            assert isinstance(req, urllib.request.Request)
            parsed = urllib.parse.urlparse(req.full_url)
            qs = urllib.parse.parse_qs(parsed.query)
            if parsed.path == "/wiki/rest/api/content/555":
                seen_expands.append(qs.get("expand", [""])[0])
                return json.dumps(
                    {
                        "id": "555",
                        "title": "Code Page",
                        "space": {"key": "ENG"},
                        "version": {"number": conf_state["version"], "minorEdit": True},
                        "metadata": {"labels": {"results": conf_state["labels"]}},
                        "body": {
                            "storage": {
                                "value": (
                                    "<h2>Script</h2>"
                                    '<ac:structured-macro ac:name="code">'
                                    f"<ac:plain-text-body><![CDATA[{conf_state['code']}]]></ac:plain-text-body>"
                                    "</ac:structured-macro>"
                                )
                            }
                        },
                        "_links": {"webui": "/spaces/ENG/pages/555"},
                    }
                ).encode()
            if parsed.path == "/wiki/rest/api/content/555/child/attachment":
                return json.dumps({"results": []}).encode()
            raise AssertionError(f"Unexpected URL: {req.full_url}")

        client = AtlassianClient(
            base_url="https://example.atlassian.net",
            email="bot@example.org",
            token="synth",
            opener=fake_conf_opener,
        )
        c1 = client.collect_confluence(self.bucket, page_ids=["555"])[0]
        self.assertIn("metadata.labels", seen_expands[0])
        assert c1.diff is not None
        self.assertEqual(c1.diff["classification"], "initial")

        # Label-only change via live collect_confluence:
        conf_state["version"] = 2
        conf_state["labels"] = [{"name": "initial"}, {"name": "approved"}]
        c2 = client.collect_confluence(self.bucket, page_ids=["555"])[0]
        assert c2.diff is not None
        self.assertEqual(c2.diff["classification"], "material")
        self.assertIn("labels", c2.diff["changed_fields"])

        # CDATA-only change inside code macro via live collect_confluence:
        conf_state["version"] = 3
        conf_state["code"] = "echo v3"
        c3 = client.collect_confluence(self.bucket, page_ids=["555"])[0]
        assert c3.diff is not None
        self.assertEqual(c3.diff["classification"], "material")
        self.assertIn("script", c3.diff["changed_sections"])


if __name__ == "__main__":
    unittest.main()
