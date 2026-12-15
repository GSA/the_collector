"""Unit tests for per-source watch cursors, overlap watermarks, and upstream version preflight."""

from __future__ import annotations

import stat
import tempfile
import unittest
from pathlib import Path

from collector.bucket import AttachmentInput, BucketError, CollectorBucket, RenditionInput
from collector.cursors import (
    CursorError,
    CursorStore,
    ScopeCursor,
    _split_order_by,
    build_drive_modified_query,
    build_incremental_cql,
    build_incremental_jql,
    build_scope_key,
    compute_effective_watermark,
    format_atlassian_watermark,
    format_drive_watermark,
    normalize_watermark_iso,
    parse_upstream_timestamp,
    preflight_drive_item,
    preflight_upstream_version,
)


class CursorAndPreflightTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.bucket = CollectorBucket(self.root / "bucket")
        self.bucket.initialize()

    def test_timestamp_normalization_and_clock_skew_overlap(self) -> None:
        # Jira ISO with +0000 offset and milliseconds
        self.assertEqual(
            normalize_watermark_iso("2026-12-09T12:00:00.000+0000"),
            "2026-12-09T12:00:00Z",
        )
        # Gmail internalDate in epoch milliseconds
        self.assertEqual(
            normalize_watermark_iso("1733745600000"),
            "2024-12-09T12:00:00Z",
        )
        # RFC 2822 email/RSS date
        self.assertEqual(
            normalize_watermark_iso("Wed, 09 Dec 2026 13:00:00 +0000"),
            "2026-12-09T13:00:00Z",
        )
        # Date-only string
        self.assertEqual(
            normalize_watermark_iso("2026-12-09"),
            "2026-12-09T00:00:00Z",
        )
        self.assertIsNone(parse_upstream_timestamp(None))
        self.assertIsNone(parse_upstream_timestamp("not-a-timestamp"))

        # 5-minute (300s) clock-skew safety overlap
        self.assertEqual(
            compute_effective_watermark("2026-12-09T12:00:00Z", overlap_seconds=300),
            "2026-12-09T11:55:00Z",
        )
        self.assertEqual(
            format_atlassian_watermark("2026-12-09T12:00:00Z", overlap_seconds=300),
            "2026-12-09 11:55",
        )
        self.assertEqual(
            format_drive_watermark("2026-12-09T12:00:00Z", overlap_seconds=300),
            "2026-12-09T11:55:00Z",
        )

    def test_incremental_jql_and_cql_builders_inject_watermark_before_order_by(self) -> None:
        # No watermark yet -> ensures deterministic ascending order
        self.assertEqual(
            build_incremental_jql("project = PROJ", None),
            "project = PROJ ORDER BY updated ASC",
        )
        # With watermark and overlap -> subtracts 5 minutes and orders by updated ASC
        self.assertEqual(
            build_incremental_jql("project = PROJ ORDER BY updated DESC", "2026-12-09T12:00:00Z", overlap_seconds=300),
            '(project = PROJ) AND updated >= "2026-12-09 11:55" ORDER BY updated ASC',
        )
        # Confluence CQL builder
        self.assertEqual(
            build_incremental_cql(
                'space = "ENG" AND type = page ORDER BY id ASC',
                "2026-12-09T14:00:00Z",
                overlap_seconds=300,
            ),
            '(space = "ENG" AND type = page) AND lastModified >= "2026-12-09 13:55" ORDER BY lastModified ASC',
        )
        # Drive modifiedTime query builder
        self.assertEqual(
            build_drive_modified_query(
                "'folder-123' in parents and trashed = false",
                "2026-12-09T14:00:00Z",
                overlap_seconds=300,
            ),
            "('folder-123' in parents and trashed = false) and modifiedTime >= '2026-12-09T13:55:00Z'",
        )

        # A parenthesized ORDER BY is not the outermost clause and is kept in the filter.
        nested = "(status = Open ORDER BY created)"
        self.assertEqual(_split_order_by(nested), (nested, None))
        self.assertEqual(_split_order_by("(a = 1) ORDER BY b"), ("(a = 1)", "b"))

        # Quoted "ORDER BY" inside filter literals must not be truncated
        self.assertEqual(
            build_incremental_jql(
                'project = PROJ AND summary ~ "Check ORDER BY clause" ORDER BY priority DESC',
                "2026-12-09T12:00:00Z",
                overlap_seconds=300,
            ),
            (
                '(project = PROJ AND summary ~ "Check ORDER BY clause") '
                'AND updated >= "2026-12-09 11:55" ORDER BY updated ASC'
            ),
        )
        self.assertEqual(
            build_incremental_cql(
                "space = \"ENG\" AND text ~ 'literal ORDER BY text' ORDER BY title ASC",
                "2026-12-09T14:00:00Z",
                overlap_seconds=300,
            ),
            (
                "(space = \"ENG\" AND text ~ 'literal ORDER BY text') "
                'AND lastModified >= "2026-12-09 13:55" ORDER BY lastModified ASC'
            ),
        )

        # Scope keys distinguish upstream instances
        k_alpha = build_scope_key("jira", instance="https://alpha.atlassian.net", jql="project = PROJ")
        k_beta = build_scope_key("jira", instance="https://beta.atlassian.net", jql="project = PROJ")
        self.assertNotEqual(k_alpha, k_beta)

    def test_cursor_store_atomic_persistence_permissions_and_symlink_refusal(self) -> None:
        store = CursorStore(self.bucket)
        scope_key = build_scope_key("jira", jql="project = PROJ")
        self.assertIsNone(store.get_cursor("jira", scope_key, profile="default"))

        saved = store.save_cursor(
            ScopeCursor(
                profile="default",
                connector="jira",
                scope_key=scope_key,
                watermark_updated_at="2026-12-09T12:00:00Z",
                last_run_at="2026-12-09T12:05:00Z",
                overlap_seconds=300,
                last_batch_size=3,
                last_created_count=2,
                last_skipped_count=1,
            )
        )
        self.assertEqual(saved.watermark_updated_at, "2026-12-09T12:00:00Z")
        self.assertTrue(store.state_path.is_file())

        dir_mode = stat.S_IMODE(store.state_path.parent.stat().st_mode)
        file_mode = stat.S_IMODE(store.state_path.stat().st_mode)
        self.assertEqual(dir_mode, 0o700)
        self.assertEqual(file_mode, 0o600)

        reloaded = CursorStore(self.bucket).get_cursor("jira", scope_key, profile="default")
        assert reloaded is not None
        self.assertEqual(reloaded.watermark_updated_at, "2026-12-09T12:00:00Z")
        self.assertEqual(reloaded.last_created_count, 2)
        self.assertEqual(reloaded.last_skipped_count, 1)

        # Status report computes watermark and run lag accurately
        report = store.status_report(now_iso="2026-12-09T12:15:00Z")
        self.assertEqual(report["total_scopes"], 1)
        entry = report["scopes"][0]
        self.assertEqual(entry["effective_watermark"], "2026-12-09T11:55:00Z")
        self.assertEqual(entry["watermark_lag_seconds"], 900)
        self.assertEqual(entry["run_lag_seconds"], 600)
        self.assertEqual(entry["lag_seconds"], 900)

        # Symlinked state file or directory must be refused
        outside = self.root / "outside.json"
        outside.write_text("{}", encoding="utf-8")
        sym_state = self.root / "sym-cursors.json"
        sym_state.symlink_to(outside)
        with self.assertRaises((BucketError, CursorError)):
            CursorStore(state_path=sym_state).load()

    def test_commit_batch_retains_prior_watermark_when_any_receipt_is_partial(self) -> None:
        store = CursorStore(self.bucket)
        scope_key = build_scope_key("confluence", space_key="ENG")

        ok_rcpt = self.bucket.record(
            connector="confluence",
            origin_kind="declared-remote",
            system="confluence",
            instance="https://example.atlassian.net/wiki",
            upstream_id="100",
            upstream_version="1",
            locator="https://example.atlassian.net/wiki/pages/100",
            artifact_bytes=b'{"id":"100"}',
            artifact_filename="confluence-100.json",
            artifact_mime="application/json",
            handling={"cui": False, "markings": [], "detected_banner": None, "source_scope": "restricted"},
            scan_completeness="complete",
        )
        c1 = store.commit_batch(
            "confluence",
            scope_key,
            observed_versions=["2026-12-09T10:00:00Z"],
            stored_receipts=[ok_rcpt],
            page_cursor="cur-1",
            now_iso="2026-12-09T10:01:00Z",
        )
        self.assertEqual(c1.watermark_updated_at, "2026-12-09T10:00:00Z")
        self.assertEqual(c1.page_cursor, "cur-1")
        self.assertEqual(c1.status, "ok")

        # Next run encounters a partial receipt at 11:00:00Z -> must NOT advance watermark past 10:00:00Z
        partial_rcpt = self.bucket.record(
            connector="confluence",
            origin_kind="declared-remote",
            system="confluence",
            instance="https://example.atlassian.net/wiki",
            upstream_id="101",
            upstream_version="1",
            locator="https://example.atlassian.net/wiki/pages/101",
            artifact_bytes=b'{"id":"101"}',
            artifact_filename="confluence-101.json",
            artifact_mime="application/json",
            handling={"cui": False, "markings": [], "detected_banner": None, "source_scope": "restricted"},
            metadata={"errors": ["attachment timeout"]},
            scan_completeness="partial",
        )
        c2 = store.commit_batch(
            "confluence",
            scope_key,
            observed_versions=["2026-12-09T11:00:00Z"],
            stored_receipts=[partial_rcpt],
            page_cursor="cur-2",
            now_iso="2026-12-09T11:01:00Z",
        )
        self.assertEqual(c2.watermark_updated_at, "2026-12-09T10:00:00Z")
        self.assertEqual(c2.page_cursor, "cur-1")
        self.assertEqual(c2.status, "partial")

    def test_preflight_upstream_version_and_drive_preflight(self) -> None:
        stored = self.bucket.record(
            connector="jira",
            origin_kind="declared-remote",
            system="jira",
            instance="https://example.atlassian.net",
            upstream_id="PROJ-1",
            upstream_version="2026-12-09T11:00:00.000+0000",
            locator="https://example.atlassian.net/browse/PROJ-1",
            artifact_bytes=b'{"key":"PROJ-1"}',
            artifact_filename="PROJ-1.json",
            artifact_mime="application/json",
            renditions=[
                RenditionInput(
                    role="normalized-ticket",
                    data=b'{"key":"PROJ-1","comments":[{"id":"c1"}]}\n',
                    filename="PROJ-1.ticket.json",
                    mime="application/json",
                )
            ],
            attachments=[
                AttachmentInput(
                    attachment_id="55",
                    filename="trace.log",
                    data=b"trace",
                    mime="text/plain",
                )
            ],
            handling={"cui": False, "markings": [], "detected_banner": None, "source_scope": "restricted"},
            metadata={"issue_key": "PROJ-1"},
            scan_completeness="complete",
        )

        # Matching version, attachments, and comments -> returns StoredReceipt with created=False
        hit = preflight_upstream_version(
            self.bucket,
            connector="jira",
            system="jira",
            instance="https://example.atlassian.net",
            upstream_id="PROJ-1",
            upstream_version="2026-12-09T11:00:00.000+0000",
            expected_attachment_ids=["55"],
            expected_comment_ids=["c1"],
        )
        assert hit is not None
        self.assertFalse(hit.created)
        self.assertEqual(hit.receipt["receipt_id"], stored.receipt["receipt_id"])

        # Updated version -> miss
        self.assertIsNone(
            preflight_upstream_version(
                self.bucket,
                connector="jira",
                system="jira",
                instance="https://example.atlassian.net",
                upstream_id="PROJ-1",
                upstream_version="2026-12-09T12:00:00.000+0000",
            )
        )

        # Changed attachment list -> miss
        self.assertIsNone(
            preflight_upstream_version(
                self.bucket,
                connector="jira",
                system="jira",
                instance="https://example.atlassian.net",
                upstream_id="PROJ-1",
                upstream_version="2026-12-09T11:00:00.000+0000",
                expected_attachment_ids=["55", "56"],
            )
        )

        # Changed comment list -> miss
        self.assertIsNone(
            preflight_upstream_version(
                self.bucket,
                connector="jira",
                system="jira",
                instance="https://example.atlassian.net",
                upstream_id="PROJ-1",
                upstream_version="2026-12-09T11:00:00.000+0000",
                expected_comment_ids=["c1", "c2"],
            )
        )

        # Stricter CUI marking requested than stored receipt -> miss
        self.assertIsNone(
            preflight_upstream_version(
                self.bucket,
                connector="jira",
                system="jira",
                instance="https://example.atlassian.net",
                upstream_id="PROJ-1",
                upstream_version="2026-12-09T11:00:00.000+0000",
                explicit_cui=True,
            )
        )

        # Drive item preflight using modifiedTime + md5Checksum/version
        drive_rcpt = self.bucket.record(
            connector="human-dropbox",
            origin_kind="declared-remote",
            system="gdrive",
            instance="drive-shared-1",
            upstream_id="file-abc",
            upstream_version="2026-12-09T14:00:00Z#md5:deadbeef",
            locator="https://drive.google.com/file/d/file-abc/view",
            artifact_bytes=b"drive doc bytes",
            artifact_filename="doc.pdf",
            artifact_mime="application/pdf",
            handling={"cui": False, "markings": [], "detected_banner": None, "source_scope": "restricted"},
            metadata={"modifiedTime": "2026-12-09T14:00:00Z", "md5Checksum": "deadbeef", "version": "7"},
            scan_completeness="complete",
        )
        drive_hit = preflight_drive_item(
            self.bucket,
            connector="human-dropbox",
            system="gdrive",
            instance="drive-shared-1",
            file_id="file-abc",
            modified_time="2026-12-09T14:00:00Z",
            md5_checksum="deadbeef",
            version="7",
        )
        assert drive_hit is not None
        self.assertEqual(drive_hit.receipt["receipt_id"], drive_rcpt.receipt["receipt_id"])
        self.assertIsNone(
            preflight_drive_item(
                self.bucket,
                connector="human-dropbox",
                system="gdrive",
                instance="drive-shared-1",
                file_id="file-abc",
                modified_time="2026-12-09T14:00:00Z",
                md5_checksum="changed-md5",
                version="8",
            )
        )

        # Stored receipt without Drive comparison metadata must miss when caller supplies metadata
        no_meta_rcpt = self.bucket.record(
            connector="human-dropbox",
            origin_kind="declared-remote",
            system="gdrive",
            instance="drive-shared-1",
            upstream_id="file-nometa",
            upstream_version="v1",
            locator="https://drive.google.com/file/d/file-nometa/view",
            artifact_bytes=b"initial bytes",
            artifact_filename="nometa.pdf",
            artifact_mime="application/pdf",
            handling={"cui": False, "markings": [], "detected_banner": None, "source_scope": "restricted"},
            metadata={},
            scan_completeness="complete",
        )
        self.assertIsNotNone(no_meta_rcpt)
        self.assertIsNone(
            preflight_drive_item(
                self.bucket,
                connector="human-dropbox",
                system="gdrive",
                instance="drive-shared-1",
                file_id="file-nometa",
                modified_time="2026-12-09T16:00:00Z",
                md5_checksum="new-checksum",
            )
        )


if __name__ == "__main__":
    unittest.main()
