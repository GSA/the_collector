"""Schema extension policy, new connector/role enums, upstream_version rules, and export routing."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from typing import Any

from collector.bucket import BucketError, CollectorBucket, RenditionInput, StoredReceipt, validate_receipt
from collector.constants import CONNECTORS, RENDITION_ROLES
from collector.export import export_cohort_inbox, export_librarian_drop
from collector.handling import HandlingFloor, detect_handling
from collector.versions import (
    VersionError,
    gdrive_binary_upstream_version,
    gdrive_native_upstream_version,
    servicenow_upstream_version,
)

SCHEMA_PATH = Path(__file__).resolve().parent.parent / "schemas" / "collector-receipt-v1.schema.json"

SNOW_JSON = b'{"sys_id":"abc123","number":"INC0000001","sys_mod_count":"3","sys_updated_on":"2026-12-09 12:00:00"}\n'
SNOW_MD = b"# INC0000001\n\nSynthetic incident summary.\n"


class SchemaEnumPolicyTests(unittest.TestCase):
    def test_schema_enums_match_constants_and_admit_new_values(self) -> None:
        schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
        connectors = schema["properties"]["origin"]["properties"]["connector"]["enum"]
        roles = schema["$defs"]["rendition_ref"]["properties"]["role"]["enum"]
        self.assertEqual(set(connectors), set(CONNECTORS))
        self.assertEqual(set(roles), set(RENDITION_ROLES))
        self.assertLessEqual({"gdrive", "servicenow"}, set(connectors))
        self.assertIn("structured-record", roles)
        # Existing values stay valid: additive extension only within v1.
        self.assertLessEqual({"human-dropbox", "gmail", "eml", "jira", "confluence"}, set(connectors))
        self.assertLessEqual({"markdown", "storage-xhtml", "normalized-ticket", "plain-text"}, set(roles))

    def test_schema_documents_extension_policy(self) -> None:
        schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
        self.assertIn("additive", schema["description"].lower())


class UpstreamVersionRuleTests(unittest.TestCase):
    def test_servicenow_uses_mod_count_and_canonical_utc(self) -> None:
        self.assertEqual(servicenow_upstream_version("3", "2026-12-09 12:00:00"), "3@2026-12-09T12:00:00Z")
        self.assertEqual(servicenow_upstream_version(3, "2026-12-09T12:00:00Z"), "3@2026-12-09T12:00:00Z")

    def test_servicenow_rejects_locale_display_strings_and_bad_counts(self) -> None:
        for bad in ("12/09/2026 12:00:00 PM", "Dec 9, 2026", "2026-12-09", "", None):
            with self.assertRaises(VersionError, msg=repr(bad)):
                servicenow_upstream_version("3", bad)  # type: ignore[arg-type]
        for bad_count in ("", "x", "-1", None, True):
            with self.assertRaises(VersionError, msg=repr(bad_count)):
                servicenow_upstream_version(bad_count, "2026-12-09 12:00:00")  # type: ignore[arg-type]

    def test_gdrive_binary_uses_head_revision_and_md5(self) -> None:
        self.assertEqual(
            gdrive_binary_upstream_version(head_revision_id="rev9", md5_checksum="d41d8cd98f00b204e9800998ecf8427e"),
            "rev:rev9;md5:d41d8cd98f00b204e9800998ecf8427e",
        )
        self.assertEqual(gdrive_binary_upstream_version(head_revision_id="rev9"), "rev:rev9")
        self.assertEqual(gdrive_binary_upstream_version(md5_checksum="A" * 32), "md5:" + "a" * 32)
        with self.assertRaises(VersionError):
            gdrive_binary_upstream_version(md5_checksum="abc")
        with self.assertRaises(VersionError):
            gdrive_binary_upstream_version()

    def test_gdrive_native_pairs_version_with_export_mime(self) -> None:
        self.assertEqual(
            gdrive_native_upstream_version(version=42, export_mime="application/pdf"),
            "v42;export=application/pdf",
        )
        for bad_version, mime in ((None, "application/pdf"), ("x", "application/pdf"), ("4", ""), ("4", None)):
            with self.assertRaises(VersionError, msg=repr((bad_version, mime))):
                gdrive_native_upstream_version(version=bad_version, export_mime=mime)  # type: ignore[arg-type]


class NewConnectorReceiptTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.bucket = CollectorBucket(self.root / "bucket")

    def _record_snow(self, *, version: str = "3@2026-12-09T12:00:00Z", **overrides: Any) -> StoredReceipt:
        params: dict[str, Any] = {
            "connector": "servicenow",
            "origin_kind": "declared-remote",
            "system": "servicenow",
            "instance": "https://example.service-now.com",
            "upstream_id": "abc123",
            "upstream_version": version,
            "locator": "https://example.service-now.com/incident.do?sys_id=abc123",
            "artifact_bytes": SNOW_JSON,
            "artifact_filename": "INC0000001.json",
            "artifact_mime": "application/json",
            "renditions": [
                RenditionInput(
                    role="structured-record", data=SNOW_JSON, filename="INC0000001.record.json", mime="application/json"
                ),
                RenditionInput(role="markdown", data=SNOW_MD, filename="INC0000001.md", mime="text/markdown"),
            ],
            "handling": detect_handling(SNOW_MD, mime="text/markdown"),
        }
        params.update(overrides)
        return self.bucket.record(**params)

    def _record_drive_pdf(self, *, scan_completeness: str = "complete", **overrides: Any) -> StoredReceipt:
        params: dict[str, Any] = {
            "connector": "gdrive",
            "origin_kind": "declared-remote",
            "system": "gdrive",
            "instance": "shared-drive-1",
            "upstream_id": "file-1",
            "upstream_version": gdrive_binary_upstream_version(head_revision_id="r1", md5_checksum="a" * 32),
            "locator": "https://drive.example.invalid/file/file-1",
            "artifact_bytes": b"%PDF-1.4 synthetic",
            "artifact_filename": "plan.pdf",
            "artifact_mime": "application/pdf",
            "handling": detect_handling(b"%PDF-1.4 synthetic", mime="application/pdf"),
            "scan_completeness": scan_completeness,
        }
        params.update(overrides)
        return self.bucket.record(**params)

    def test_new_connectors_and_role_validate_and_verify(self) -> None:
        snow = self._record_snow()
        drive = self._record_drive_pdf()
        validate_receipt(snow.receipt)
        validate_receipt(drive.receipt)
        self.assertEqual(self.bucket.verify()["receipts_verified"], 2)

    def test_unknown_connector_and_role_fail_closed(self) -> None:
        receipt = json.loads(json.dumps(self._record_snow().receipt))
        receipt["origin"]["connector"] = "future-source"
        with self.assertRaisesRegex(BucketError, "Unsupported connector"):
            validate_receipt(receipt)
        receipt = json.loads(json.dumps(self._record_snow().receipt))
        receipt["renditions"][0]["role"] = "future-role"
        with self.assertRaisesRegex(BucketError, "Unsupported rendition role"):
            validate_receipt(receipt)

    def test_canonical_api_json_is_not_staged_as_prose_but_raw_file_bytes_are(self) -> None:
        self._record_snow()
        self._record_drive_pdf()

        drop = self.root / "drop"
        result = export_librarian_drop(self.bucket, drop)
        staged = sorted(p.name for p in drop.iterdir() if not p.name.endswith(".submission.json"))
        staged = [n for n in staged if n != ".librarian-drop"]
        self.assertEqual(result["exported_submissions"], 2)
        self.assertTrue(any(n.endswith("INC0000001.md") for n in staged), staged)
        self.assertTrue(any(n.endswith("plan.pdf") for n in staged), staged)
        self.assertFalse(any(n.endswith(".json") for n in staged), staged)

        inbox = self.root / "inbox"
        export_cohort_inbox(self.bucket, inbox)
        names = sorted(p.name for p in inbox.rglob("*") if p.is_file())
        self.assertIn("INC0000001.md", names)
        self.assertIn("plan.pdf", names)
        self.assertNotIn("INC0000001.json", names)
        self.assertNotIn("INC0000001.record.json", names)

    def test_structured_record_without_markdown_is_not_exported_as_prose(self) -> None:
        self._record_snow(
            renditions=[
                RenditionInput(
                    role="structured-record", data=SNOW_JSON, filename="INC0000001.record.json", mime="application/json"
                )
            ]
        )
        drop = self.root / "drop-structured-only"
        result = export_librarian_drop(self.bucket, drop)
        self.assertEqual(result["exported_submissions"], 0)
        self.assertEqual(result["skipped_items"], 1)
        self.assertEqual([p.name for p in drop.iterdir()], [".librarian-drop"])

    def test_structured_receipt_with_non_markdown_json_rendition_is_not_prose(self) -> None:
        self._record_snow(
            renditions=[
                RenditionInput(
                    role="normalized-ticket", data=SNOW_JSON, filename="INC0000001.ticket.json", mime="application/json"
                )
            ]
        )
        drop = self.root / "drop-json-rendition"
        self.assertEqual(export_librarian_drop(self.bucket, drop)["exported_submissions"], 0)
        inbox = self.root / "inbox-json-rendition"
        self.assertEqual(export_cohort_inbox(self.bucket, inbox)["files_written"], 0)

    def test_handling_only_transition_creates_new_material_receipt(self) -> None:
        first = self._record_drive_pdf()
        second = self._record_drive_pdf(
            handling=detect_handling(
                b"%PDF-1.4 synthetic",
                mime="application/pdf",
                floor=HandlingFloor("restricted", True, ("CUI//SP-PRVCY",)),
            )
        )
        self.assertTrue(second.created)
        self.assertNotEqual(first.receipt["receipt_id"], second.receipt["receipt_id"])
        self.assertEqual(first.receipt["artifact"]["sha256"], second.receipt["artifact"]["sha256"])
        self.assertEqual(first.receipt["origin"]["upstream_version"], second.receipt["origin"]["upstream_version"])
        assert second.diff is not None
        self.assertEqual(second.diff["classification"], "material")
        self.assertIn("handling", second.diff["changed_fields"])

    def test_partial_to_complete_recovery_supersedes_partial_receipt(self) -> None:
        partial = self._record_snow(
            scan_completeness="partial", metadata={"errors": ["attachment fetch failed"]}
        )
        drop = self.root / "drop-partial"
        self.assertEqual(export_librarian_drop(self.bucket, drop)["exported_submissions"], 0)

        complete = self._record_snow()
        self.assertTrue(complete.created)
        self.assertNotEqual(partial.receipt["receipt_id"], complete.receipt["receipt_id"])
        latest = self.bucket.iter_receipts(latest_only=True)
        self.assertEqual([r["receipt_id"] for r in latest], [complete.receipt["receipt_id"]])
        self.assertEqual(len(self.bucket.iter_receipts()), 2)

        self.assertEqual(export_librarian_drop(self.bucket, drop)["exported_submissions"], 1)

    def test_native_export_and_version_bump_are_distinct_receipts(self) -> None:
        pdf = self._record_drive_pdf(
            upstream_id="doc-1",
            upstream_version=gdrive_native_upstream_version(version=5, export_mime="application/pdf"),
            metadata={"export_mime": "application/pdf", "version": "5"},
        )
        docx_mime = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
        docx = self._record_drive_pdf(
            upstream_id="doc-1",
            upstream_version=gdrive_native_upstream_version(version=5, export_mime=docx_mime),
            artifact_bytes=b"docx synthetic",
            artifact_filename="plan.docx",
            artifact_mime=docx_mime,
            metadata={"export_mime": docx_mime, "version": "5"},
        )
        self.assertNotEqual(pdf.receipt["origin"]["upstream_version"], docx.receipt["origin"]["upstream_version"])


if __name__ == "__main__":
    unittest.main()
