"""Tests for CollectorBucket, collector.receipt/v1 schema invariants, and exports."""

from __future__ import annotations

import json
import os
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path

from collector.bucket import (
    AttachmentInput,
    BucketError,
    CollectorBucket,
    RenditionInput,
    compute_upstream_key,
    validate_receipt,
)
from collector.config import ConfigError, load_atlassian_config, write_private_env_file
from collector.export import export_cohort_inbox, export_jira_ticket, export_librarian_drop
from collector.handling import detect_handling

SCHEMA_PATH = Path(__file__).resolve().parent.parent / "schemas" / "collector-receipt-v1.schema.json"


class BucketAndExportTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.bucket = CollectorBucket(self.root / "bucket")

    def test_schema_file_matches_receipt_structure(self) -> None:
        schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
        self.assertEqual(schema["properties"]["schema"]["const"], "collector.receipt/v1")
        stored = self.bucket.record(
            connector="jira",
            origin_kind="declared-remote",
            system="jira",
            instance="https://example.atlassian.net",
            upstream_id="PROJ-1",
            upstream_version="2026-12-09T12:00:00.000+0000",
            locator="https://example.atlassian.net/browse/PROJ-1",
            artifact_bytes=b'{"key":"PROJ-1"}\n',
            artifact_filename="PROJ-1.json",
            artifact_mime="application/json",
            renditions=[
                RenditionInput(role="markdown", data=b"# PROJ-1\n", filename="PROJ-1.md", mime="text/markdown"),
                RenditionInput(
                    role="normalized-ticket",
                    data=b'{"key":"PROJ-1","summary":"Synthetic"}\n',
                    filename="PROJ-1.ticket.json",
                    mime="application/json",
                ),
            ],
            attachments=[
                AttachmentInput(
                    attachment_id="100",
                    filename="spec.pdf",
                    data=b"%PDF-1.4 synthetic",
                    mime="application/pdf",
                )
            ],
            handling=detect_handling(b"CUI//SP-PRVCY\n# PROJ-1\n", mime="text/markdown"),
            metadata={"issue_key": "PROJ-1"},
        )
        self.assertTrue(stored.created)
        self.assertEqual(set(stored.receipt.keys()), set(schema["required"]))
        self.assertTrue(stored.receipt["handling"]["cui"])
        self.assertIn("CUI//SP-PRVCY", stored.receipt["handling"]["markings"])
        self.assertEqual(self.bucket.verify(), {"receipts_verified": 1, "blob_refs_verified": 4})

        # Bucket and receipt permissions are private (0700 / 0600).
        self.assertEqual(stat.S_IMODE(self.bucket.root.stat().st_mode), 0o700)
        self.assertEqual(stat.S_IMODE(stored.receipt_path.stat().st_mode), 0o600)

    def test_idempotent_reobservation_and_version_history(self) -> None:
        first = self.bucket.record(
            connector="confluence",
            origin_kind="declared-remote",
            system="confluence",
            instance="https://example.atlassian.net/wiki",
            upstream_id="42001",
            upstream_version="1",
            locator="https://example.atlassian.net/wiki/pages/42001",
            artifact_bytes=b'{"id":"42001","version":1}',
            artifact_filename="confluence-42001.json",
            handling=detect_handling(b"v1", mime="text/plain"),
        )
        repeat = self.bucket.record(
            connector="confluence",
            origin_kind="declared-remote",
            system="confluence",
            instance="https://example.atlassian.net/wiki",
            upstream_id="42001",
            upstream_version="1",
            locator="https://example.atlassian.net/wiki/pages/42001",
            artifact_bytes=b'{"id":"42001","version":1}',
            artifact_filename="confluence-42001.json",
            handling=detect_handling(b"v1", mime="text/plain"),
        )
        self.assertTrue(first.created)
        self.assertFalse(repeat.created)
        self.assertEqual(first.receipt["receipt_id"], repeat.receipt["receipt_id"])

        second = self.bucket.record(
            connector="confluence",
            origin_kind="declared-remote",
            system="confluence",
            instance="https://example.atlassian.net/wiki",
            upstream_id="42001",
            upstream_version="2",
            locator="https://example.atlassian.net/wiki/pages/42001",
            artifact_bytes=b'{"id":"42001","version":2}',
            artifact_filename="confluence-42001.json",
            handling=detect_handling(b"v2", mime="text/plain"),
        )
        self.assertTrue(second.created)
        self.assertNotEqual(first.receipt["receipt_id"], second.receipt["receipt_id"])
        self.assertEqual(len(self.bucket.iter_receipts(latest_only=False)), 2)
        latest = self.bucket.iter_receipts(latest_only=True)
        self.assertEqual(len(latest), 1)
        self.assertEqual(latest[0]["receipt_id"], second.receipt["receipt_id"])

    def test_local_path_rejects_fabricated_upstream_version(self) -> None:
        with self.assertRaises(BucketError):
            self.bucket.record(
                connector="human-dropbox",
                origin_kind="local-path",
                system="human-dropbox",
                instance=None,
                upstream_id="notes.md",
                upstream_version="v1-guessed",
                locator="notes.md",
                artifact_bytes=b"hello",
                artifact_filename="notes.md",
                handling=detect_handling(b"hello", mime="text/markdown"),
            )

    def test_blob_corruption_detected_on_verify(self) -> None:
        stored = self.bucket.record(
            connector="human-dropbox",
            origin_kind="local-path",
            system="human-dropbox",
            instance=None,
            upstream_id="doc.txt",
            upstream_version=None,
            locator="doc.txt",
            artifact_bytes=b"immutable payload",
            artifact_filename="doc.txt",
            handling=detect_handling(b"immutable payload", mime="text/plain"),
        )
        blob_file = self.bucket.root / stored.receipt["artifact"]["blob_path"]
        blob_file.write_bytes(b"tampered payload")
        with self.assertRaises(BucketError):
            self.bucket.verify()

    def test_refuses_tracked_git_checkout_directory(self) -> None:
        repo = self.root / "git-repo"
        repo.mkdir()
        subprocess.run(["git", "init", "-q", str(repo)], check=True)
        tracked_bucket = CollectorBucket(repo / "unignored-bucket", enforce_private=True)
        with self.assertRaises(BucketError):
            tracked_bucket.initialize()

        # An ignored directory inside a Git repo is allowed.
        (repo / ".gitignore").write_text(".local/\n", encoding="utf-8")
        ignored_bucket = CollectorBucket(repo / ".local" / "bucket", enforce_private=True)
        ignored_bucket.initialize()
        self.assertTrue(ignored_bucket.manifest_path.is_file())

    def test_exports_for_librarian_drop_cohort_and_jira_ticket(self) -> None:
        stored = self.bucket.record(
            connector="jira",
            origin_kind="declared-remote",
            system="jira",
            instance="https://example.atlassian.net",
            upstream_id="PROJ-77",
            upstream_version="2026-12-09T10:00:00Z",
            locator="https://example.atlassian.net/browse/PROJ-77",
            artifact_bytes=b'{"key":"PROJ-77"}\n',
            artifact_filename="PROJ-77.json",
            artifact_mime="application/json",
            renditions=[
                RenditionInput(role="markdown", data=b"# PROJ-77\n", filename="PROJ-77.md", mime="text/markdown"),
                RenditionInput(
                    role="normalized-ticket",
                    data=b'{"key":"PROJ-77","summary":"Export check"}\n',
                    filename="PROJ-77.ticket.json",
                    mime="application/json",
                ),
            ],
            attachments=[
                AttachmentInput(
                    attachment_id="901",
                    filename="diagram.png",
                    data=b"\x89PNG\r\n\x1a\nsynthetic",
                    mime="image/png",
                )
            ],
            handling=detect_handling(b"# PROJ-77\n", mime="text/markdown"),
        )

        drop_dir = self.root / "drop"
        drop_res = export_librarian_drop(self.bucket, drop_dir, actor="unit-test", reason="Synthetic test")
        self.assertEqual(drop_res["exported_submissions"], 2)
        self.assertTrue((drop_dir / ".librarian-drop").is_file())
        descriptors = sorted(drop_dir.glob("*.submission.json"))
        self.assertEqual(len(descriptors), 2)
        for desc_path in descriptors:
            desc = json.loads(desc_path.read_text(encoding="utf-8"))
            self.assertEqual(
                set(desc.keys()),
                {
                    "version",
                    "submission_id",
                    "correction_of",
                    "format",
                    "name",
                    "actor",
                    "reason",
                    "origin",
                    "expected_sha256",
                },
            )
            self.assertEqual(desc["version"], 1)
            self.assertEqual(desc["origin"]["kind"], "declared-remote")
            self.assertEqual(desc["origin"]["system"], "jira")
            self.assertTrue((drop_dir / desc["name"]).is_file())

        cohort_dir = self.root / "cohort"
        cohort_res = export_cohort_inbox(self.bucket, cohort_dir)
        self.assertEqual(cohort_res["files_written"], 2)
        id_tag = compute_upstream_key(stored.receipt["origin"])[:12]
        self.assertTrue((cohort_dir / "jira" / f"PROJ-77--{id_tag}" / "PROJ-77.md").is_file())

        ticket_dir = self.root / "ticket"
        ticket_res = export_jira_ticket(self.bucket, stored.receipt["receipt_id"], ticket_dir)
        ticket_json = json.loads(Path(ticket_res["ticket_json"]).read_text(encoding="utf-8"))
        self.assertEqual(ticket_json["key"], "PROJ-77")
        validate_receipt(json.loads(Path(ticket_res["receipt_json"]).read_text(encoding="utf-8")))

    def test_stronger_handling_produces_new_immutable_receipt(self) -> None:
        first = self.bucket.record(
            connector="human-dropbox",
            origin_kind="local-path",
            system="human-dropbox",
            instance=None,
            upstream_id="memo.md",
            upstream_version=None,
            locator="memo.md",
            artifact_bytes=b"unchanged bytes\n",
            artifact_filename="memo.md",
            handling=detect_handling(b"unchanged bytes\n", mime="text/markdown"),
        )
        self.assertFalse(first.receipt["handling"]["cui"])

        second = self.bucket.record(
            connector="human-dropbox",
            origin_kind="local-path",
            system="human-dropbox",
            instance=None,
            upstream_id="memo.md",
            upstream_version=None,
            locator="memo.md",
            artifact_bytes=b"unchanged bytes\n",
            artifact_filename="memo.md",
            handling=detect_handling(
                b"unchanged bytes\n",
                mime="text/markdown",
                explicit_cui=True,
                explicit_markings=["CUI//SP-PRVCY"],
            ),
        )
        self.assertTrue(second.created)
        self.assertNotEqual(first.receipt["receipt_id"], second.receipt["receipt_id"])
        self.assertTrue(second.receipt["handling"]["cui"])
        self.assertEqual(second.receipt["handling"]["markings"], ["CUI//SP-PRVCY"])
        latest = self.bucket.iter_receipts(latest_only=True)
        self.assertEqual(len(latest), 1)
        self.assertEqual(latest[0]["receipt_id"], second.receipt["receipt_id"])

    def test_reobserving_reverted_content_updates_latest_pointer_without_duplicating_history(self) -> None:
        r_a1 = self.bucket.record(
            connector="human-dropbox",
            origin_kind="local-path",
            system="human-dropbox",
            instance=None,
            upstream_id="runbook.md",
            upstream_version=None,
            locator="runbook.md",
            artifact_bytes=b"# Version A\n",
            artifact_filename="runbook.md",
            handling=detect_handling(b"# Version A\n", mime="text/markdown"),
            observed_at="2026-12-09T10:00:00Z",
        )
        r_b = self.bucket.record(
            connector="human-dropbox",
            origin_kind="local-path",
            system="human-dropbox",
            instance=None,
            upstream_id="runbook.md",
            upstream_version=None,
            locator="runbook.md",
            artifact_bytes=b"# Version B\n",
            artifact_filename="runbook.md",
            handling=detect_handling(b"# Version B\n", mime="text/markdown"),
            observed_at="2026-12-09T10:05:00Z",
        )
        self.assertNotEqual(r_a1.receipt["receipt_id"], r_b.receipt["receipt_id"])

        r_a2 = self.bucket.record(
            connector="human-dropbox",
            origin_kind="local-path",
            system="human-dropbox",
            instance=None,
            upstream_id="runbook.md",
            upstream_version=None,
            locator="runbook.md",
            artifact_bytes=b"# Version A\n",
            artifact_filename="runbook.md",
            handling=detect_handling(b"# Version A\n", mime="text/markdown"),
            observed_at="2026-12-09T10:10:00Z",
        )
        self.assertFalse(r_a2.created)
        self.assertEqual(r_a2.receipt["observed_at"], "2026-12-09T10:00:00Z")

        latest = self.bucket.iter_receipts(latest_only=True)
        self.assertEqual(len(latest), 1)
        self.assertEqual(latest[0]["receipt_id"], r_a1.receipt["receipt_id"])

        key = compute_upstream_key(r_a1.receipt["origin"])
        idx = json.loads((self.bucket.upstream_index_dir / f"{key}.json").read_text(encoding="utf-8"))
        self.assertEqual(len(idx["history"]), 2)

        cohort_dir = self.root / "cohort-revert"
        export_cohort_inbox(self.bucket, cohort_dir)
        self.assertEqual((cohort_dir / "human-dropbox" / "runbook.md").read_bytes(), b"# Version A\n")

    def test_cohort_export_separates_multi_instance_keys_and_stages_local_attachments(self) -> None:
        for idx, inst in enumerate(("https://alpha.atlassian.net", "https://beta.atlassian.net"), start=1):
            self.bucket.record(
                connector="jira",
                origin_kind="declared-remote",
                system="jira",
                instance=inst,
                upstream_id="PROJ-1",
                upstream_version=str(idx),
                locator=f"{inst}/browse/PROJ-1",
                artifact_bytes=f'{{"instance":"{inst}"}}\n'.encode(),
                artifact_filename="PROJ-1.json",
                artifact_mime="application/json",
                renditions=[
                    RenditionInput(
                        role="markdown",
                        data=f"# PROJ-1 from {inst}\n".encode(),
                        filename="PROJ-1.md",
                        mime="text/markdown",
                    )
                ],
                handling=detect_handling(b"# PROJ-1\n", mime="text/markdown"),
            )
        self.bucket.record(
            connector="eml",
            origin_kind="local-path",
            system="email-inbox",
            instance=None,
            upstream_id="notice.eml",
            upstream_version=None,
            locator="notice.eml",
            artifact_bytes=b"Subject: Notice\n\nBody\n",
            artifact_filename="notice.eml",
            artifact_mime="message/rfc822",
            attachments=[
                AttachmentInput(
                    attachment_id="part-1",
                    filename="annex.pdf",
                    data=b"%PDF-1.4 annex",
                    mime="application/pdf",
                )
            ],
            handling=detect_handling(b"Body", mime="text/plain"),
        )

        with_att = self.root / "cohort-with-att"
        res_with = export_cohort_inbox(self.bucket, with_att, include_attachments=True)
        self.assertEqual(res_with["files_written"], 4)
        md_payloads = {p.read_text(encoding="utf-8") for p in (with_att / "jira").rglob("PROJ-1.md")}
        self.assertEqual(
            md_payloads,
            {"# PROJ-1 from https://alpha.atlassian.net\n", "# PROJ-1 from https://beta.atlassian.net\n"},
        )
        exported_pdfs = list((with_att / "email-inbox").rglob("*annex.pdf"))
        self.assertEqual(len(exported_pdfs), 1)
        self.assertEqual(exported_pdfs[0].read_bytes(), b"%PDF-1.4 annex")

        no_att = self.root / "cohort-no-att"
        res_no = export_cohort_inbox(self.bucket, no_att, include_attachments=False)
        self.assertEqual(res_no["files_written"], 3)
        self.assertEqual(list((no_att / "email-inbox").rglob("*annex.pdf")), [])

        # Preserve trailing-underscore local directories alongside files without collision.
        self.bucket.record(
            connector="human-dropbox",
            origin_kind="local-path",
            system="human-dropbox",
            instance=None,
            upstream_id="reports",
            upstream_version=None,
            locator="reports",
            artifact_bytes=b"flat-reports-file\n",
            artifact_filename="reports",
            handling=detect_handling(b"flat-reports-file\n", mime="text/plain"),
        )
        self.bucket.record(
            connector="human-dropbox",
            origin_kind="local-path",
            system="human-dropbox",
            instance=None,
            upstream_id="reports_/note.md",
            upstream_version=None,
            locator="reports_/note.md",
            artifact_bytes=b"# Inside reports_\n",
            artifact_filename="note.md",
            handling=detect_handling(b"# Inside reports_\n", mime="text/markdown"),
        )
        underscore_out = self.root / "cohort-underscore"
        export_cohort_inbox(self.bucket, underscore_out, connector="human-dropbox")
        self.assertEqual((underscore_out / "human-dropbox" / "reports").read_bytes(), b"flat-reports-file\n")
        self.assertEqual(
            (underscore_out / "human-dropbox" / "reports_" / "note.md").read_bytes(),
            b"# Inside reports_\n",
        )

    def test_bucket_rejects_symlinked_root_and_internal_symlink_redirection(self) -> None:
        real_target = self.root / "outside-target"
        real_target.mkdir()
        sym_root = self.root / "symlink-bucket"
        sym_root.symlink_to(real_target)
        with self.assertRaises(BucketError):
            CollectorBucket(sym_root)

        with self.assertRaises(BucketError):
            CollectorBucket(self.root / "sub" / ".." / "escape")

        self.bucket.initialize()
        (self.bucket.receipts_dir).rmdir()
        self.bucket.receipts_dir.symlink_to(real_target)
        with self.assertRaises(BucketError):
            self.bucket.record(
                connector="human-dropbox",
                origin_kind="local-path",
                system="human-dropbox",
                instance=None,
                upstream_id="safe.txt",
                upstream_version=None,
                locator="safe.txt",
                artifact_bytes=b"hello",
                artifact_filename="safe.txt",
                handling=detect_handling(b"hello", mime="text/plain"),
            )

    def test_config_enforces_0600_permissions(self) -> None:
        env_file = self.root / "atlassian.env"
        write_private_env_file(
            env_file,
            {
                "COLLECTOR_ATLASSIAN_BASE": "https://example.atlassian.net",
                "COLLECTOR_ATLASSIAN_EMAIL": "bot@example.org",
                "COLLECTOR_ATLASSIAN_TOKEN": "synthetic-secret",
            },
        )
        cfg = load_atlassian_config(config_file=env_file, environ={})
        self.assertEqual(cfg["base_url"], "https://example.atlassian.net")
        self.assertEqual(cfg["confluence_base"], "https://example.atlassian.net/wiki")

        os.chmod(env_file, 0o644)
        with self.assertRaises(ConfigError):
            load_atlassian_config(config_file=env_file, environ={})


if __name__ == "__main__":
    unittest.main()
