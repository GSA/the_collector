"""Tests for CollectorBucket, collector.receipt/v1 schema invariants, and exports."""

from __future__ import annotations

import json
import os
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path
from typing import Any

from collector.bucket import (
    AttachmentInput,
    BucketError,
    CollectorBucket,
    RenditionInput,
    StoredReceipt,
    compute_upstream_key,
    validate_receipt,
)
from collector.changes import ack_consumer, list_changes, load_consumer_state
from collector.config import (
    ConfigError,
    load_atlassian_config,
    load_mail_config,
    parse_env_file,
    write_private_env_file,
)
from collector.connectors.email import save_mail_setup
from collector.export import export_cohort_inbox, export_jira_ticket, export_librarian_drop
from collector.handling import HandlingFloor, detect_handling, guess_mime

SCHEMA_PATH = Path(__file__).resolve().parent.parent / "schemas" / "collector-receipt-v1.schema.json"


class BucketAndExportTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.bucket = CollectorBucket(self.root / "bucket")

    def _record_local(
        self,
        rel_path: str,
        payload: bytes = b"hello\n",
        **overrides: Any,
    ) -> StoredReceipt:
        filename = Path(rel_path).name
        mime = guess_mime(filename)
        params: dict[str, Any] = {
            "connector": "human-dropbox",
            "origin_kind": "local-path",
            "system": "human-dropbox",
            "instance": None,
            "upstream_id": rel_path,
            "upstream_version": None,
            "locator": rel_path,
            "artifact_bytes": payload,
            "artifact_filename": filename,
            "handling": detect_handling(payload, mime=mime),
        }
        params.update(overrides)
        return self.bucket.record(**params)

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
            self._record_local("notes.md", b"hello", upstream_version="v1-guessed")

    def test_blob_corruption_detected_on_verify(self) -> None:
        stored = self._record_local("doc.txt", b"immutable payload")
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
        first = self._record_local("memo.md", b"unchanged bytes\n")
        self.assertFalse(first.receipt["handling"]["cui"])

        second = self._record_local(
            "memo.md",
            b"unchanged bytes\n",
            handling=detect_handling(
                b"unchanged bytes\n",
                mime="text/markdown",
                floor=HandlingFloor("restricted", True, ("CUI//SP-PRVCY",)),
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
        r_a1 = self._record_local("runbook.md", b"# Version A\n", observed_at="2026-12-09T10:00:00Z")
        r_b = self._record_local("runbook.md", b"# Version B\n", observed_at="2026-12-09T10:05:00Z")
        self.assertNotEqual(r_a1.receipt["receipt_id"], r_b.receipt["receipt_id"])

        r_a2 = self._record_local("runbook.md", b"# Version A\n", observed_at="2026-12-09T10:10:00Z")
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
        self._record_local("reports", b"flat-reports-file\n")
        self._record_local("reports_/note.md", b"# Inside reports_\n")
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
            self._record_local("safe.txt", b"hello")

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

    def test_append_only_change_feed_and_consumer_cursors(self) -> None:
        r1 = self.bucket.record(
            connector="jira",
            origin_kind="declared-remote",
            system="jira",
            instance="https://example.atlassian.net",
            upstream_id="PROJ-10",
            upstream_version="1",
            locator="https://example.atlassian.net/browse/PROJ-10",
            artifact_bytes=b'{"key":"PROJ-10","v":1}\n',
            artifact_filename="PROJ-10.json",
            artifact_mime="application/json",
            handling=detect_handling(b"# PROJ-10 v1\n", mime="text/markdown"),
            observed_at="2026-12-09T10:00:00Z",
        )
        # Re-observing identical receipt emits no duplicate change event.
        r1_repeat = self.bucket.record(
            connector="jira",
            origin_kind="declared-remote",
            system="jira",
            instance="https://example.atlassian.net",
            upstream_id="PROJ-10",
            upstream_version="1",
            locator="https://example.atlassian.net/browse/PROJ-10",
            artifact_bytes=b'{"key":"PROJ-10","v":1}\n',
            artifact_filename="PROJ-10.json",
            artifact_mime="application/json",
            handling=detect_handling(b"# PROJ-10 v1\n", mime="text/markdown"),
            observed_at="2026-12-09T10:01:00Z",
        )
        self.assertFalse(r1_repeat.created)

        # v2 is explicitly classified as trivial churn.
        r2 = self.bucket.record(
            connector="jira",
            origin_kind="declared-remote",
            system="jira",
            instance="https://example.atlassian.net",
            upstream_id="PROJ-10",
            upstream_version="2",
            locator="https://example.atlassian.net/browse/PROJ-10",
            artifact_bytes=b'{"key":"PROJ-10","v":2,"rank":"0|i0001:"}\n',
            artifact_filename="PROJ-10.json",
            artifact_mime="application/json",
            handling=detect_handling(b"# PROJ-10 v1\n", mime="text/markdown"),
            metadata={"diff": {"classification": "trivial", "changed_fields": ["Rank"], "changed_sections": []}},
            observed_at="2026-12-09T10:02:00Z",
        )

        # v3 omits diff classification -> standalone fallback treats update as material.
        r3 = self.bucket.record(
            connector="jira",
            origin_kind="declared-remote",
            system="jira",
            instance="https://example.atlassian.net",
            upstream_id="PROJ-10",
            upstream_version="3",
            locator="https://example.atlassian.net/browse/PROJ-10",
            artifact_bytes=b'{"key":"PROJ-10","v":3,"summary":"Updated"}\n',
            artifact_filename="PROJ-10.json",
            artifact_mime="application/json",
            handling=detect_handling(b"# PROJ-10 v3\n", mime="text/markdown"),
            metadata={"diff": {"changed_fields": ["summary"], "changed_sections": ["overview"]}},
            observed_at="2026-12-09T10:03:00Z",
        )

        all_events = list_changes(self.bucket)
        self.assertEqual([e["seq"] for e in all_events], [1, 2, 3])
        self.assertEqual([e["classification"] for e in all_events], ["initial", "trivial", "material"])
        self.assertIsNone(all_events[0]["previous_receipt_id"])
        self.assertEqual(all_events[0]["receipt_id"], r1.receipt["receipt_id"])
        self.assertEqual(all_events[1]["previous_receipt_id"], r1.receipt["receipt_id"])
        self.assertEqual(all_events[1]["receipt_id"], r2.receipt["receipt_id"])
        self.assertEqual(all_events[1]["changed_fields"], ["Rank"])
        self.assertEqual(all_events[2]["previous_receipt_id"], r2.receipt["receipt_id"])
        self.assertEqual(all_events[2]["receipt_id"], r3.receipt["receipt_id"])
        self.assertEqual(all_events[2]["changed_fields"], ["summary"])
        self.assertEqual(all_events[2]["changed_sections"], ["overview"])

        mat_events = list_changes(self.bucket, material_only=True)
        self.assertEqual([e["seq"] for e in mat_events], [1, 3])

        # Consumer cursors advance independently and idempotently.
        self.assertEqual([e["seq"] for e in list_changes(self.bucket, consumer="falcon-librarian")], [1, 2, 3])
        ack_lib = ack_consumer(self.bucket, "falcon-librarian", 1)
        self.assertEqual(ack_lib["acked_seq"], 1)
        self.assertEqual([e["seq"] for e in list_changes(self.bucket, consumer="falcon-librarian")], [2, 3])
        self.assertEqual(
            [e["seq"] for e in list_changes(self.bucket, consumer="falcon-librarian", material_only=True)],
            [3],
        )
        # Second consumer is independent.
        self.assertEqual([e["seq"] for e in list_changes(self.bucket, consumer="engineer")], [1, 2, 3])
        ack_consumer(self.bucket, "engineer", 2)
        self.assertEqual([e["seq"] for e in list_changes(self.bucket, consumer="engineer")], [3])

        # Re-acking an earlier or equal seq is idempotent and does not regress acked_seq.
        ack_again = ack_consumer(self.bucket, "engineer", 1)
        self.assertEqual(ack_again["acked_seq"], 2)

        # Invalid consumer name or out-of-range seq raises BucketError.
        with self.assertRaises(BucketError):
            load_consumer_state(self.bucket, "../escape")
        with self.assertRaises(BucketError):
            ack_consumer(self.bucket, "engineer", 99)
        with self.assertRaises(BucketError):
            ack_consumer(self.bucket, "engineer", -1)

    def test_material_only_and_correction_of_chaining_across_v1_v2_v3(self) -> None:
        drop_dir = self.root / "drop-v1-v2-v3"
        cohort_dir = self.root / "cohort-v1-v2-v3"
        tickets_dir = self.root / "tickets-v1-v2-v3"

        # v1 (initial)
        r1 = self.bucket.record(
            connector="jira",
            origin_kind="declared-remote",
            system="jira",
            instance="https://example.atlassian.net",
            upstream_id="PROJ-99",
            upstream_version="1",
            locator="https://example.atlassian.net/browse/PROJ-99",
            artifact_bytes=b'{"key":"PROJ-99","version":1}\n',
            artifact_filename="PROJ-99.json",
            artifact_mime="application/json",
            renditions=[
                RenditionInput(
                    role="markdown",
                    data=b"# PROJ-99\n\nInitial specification v1.\n",
                    filename="PROJ-99.md",
                    mime="text/markdown",
                ),
                RenditionInput(
                    role="normalized-ticket",
                    data=b'{"key":"PROJ-99","summary":"Initial v1"}\n',
                    filename="PROJ-99.ticket.json",
                    mime="application/json",
                ),
            ],
            attachments=[
                AttachmentInput(
                    attachment_id="500",
                    filename="architecture.pdf",
                    data=b"%PDF-1.4 stable attachment bytes",
                    mime="application/pdf",
                )
            ],
            handling=detect_handling(b"# PROJ-99\n", mime="text/markdown"),
            observed_at="2026-12-09T11:00:00Z",
        )

        drop_v1 = export_librarian_drop(
            self.bucket,
            drop_dir,
            consumer="falcon-librarian",
            material_only=True,
        )
        self.assertEqual(drop_v1["exported_submissions"], 2)
        v1_descriptors = {
            json.loads(p.read_text(encoding="utf-8"))["format"]: json.loads(p.read_text(encoding="utf-8"))
            for p in drop_dir.glob("*.submission.json")
        }
        self.assertEqual(set(v1_descriptors.keys()), {"text", "pdf"})
        v1_primary_sub_id = v1_descriptors["text"]["submission_id"]
        v1_att_sub_id = v1_descriptors["pdf"]["submission_id"]
        self.assertIsNone(v1_descriptors["text"]["correction_of"])
        self.assertIsNone(v1_descriptors["pdf"]["correction_of"])

        cohort_v1 = export_cohort_inbox(
            self.bucket,
            cohort_dir,
            consumer="cohort-sync",
            material_only=True,
        )
        self.assertEqual(cohort_v1["files_written"], 2)
        id_tag = compute_upstream_key(r1.receipt["origin"])[:12]
        staged_md = cohort_dir / "jira" / f"PROJ-99--{id_tag}" / "PROJ-99.md"
        self.assertEqual(staged_md.read_text(encoding="utf-8"), "# PROJ-99\n\nInitial specification v1.\n")

        ticket_v1 = export_jira_ticket(
            self.bucket,
            None,
            tickets_dir,
            consumer="engineer",
            material_only=True,
        )
        self.assertEqual(ticket_v1["exported_tickets"], 1)
        staged_ticket = tickets_dir / f"PROJ-99--{id_tag}" / "ticket.json"
        self.assertEqual(json.loads(staged_ticket.read_text(encoding="utf-8"))["summary"], "Initial v1")

        # v2 (trivial): upstream version bumped and raw JSON changed, but classified as trivial.
        r2 = self.bucket.record(
            connector="jira",
            origin_kind="declared-remote",
            system="jira",
            instance="https://example.atlassian.net",
            upstream_version="2",
            upstream_id="PROJ-99",
            locator="https://example.atlassian.net/browse/PROJ-99",
            artifact_bytes=b'{"key":"PROJ-99","version":2,"rank":"0|i0009:"}\n',
            artifact_filename="PROJ-99.json",
            artifact_mime="application/json",
            renditions=[
                RenditionInput(
                    role="markdown",
                    data=b"# PROJ-99\n\nInitial specification v1.  \n",
                    filename="PROJ-99.md",
                    mime="text/markdown",
                ),
                RenditionInput(
                    role="normalized-ticket",
                    data=b'{"key":"PROJ-99","summary":"Initial v1","rank":"0|i0009:"}\n',
                    filename="PROJ-99.ticket.json",
                    mime="application/json",
                ),
            ],
            attachments=[
                AttachmentInput(
                    attachment_id="500",
                    filename="architecture.pdf",
                    data=b"%PDF-1.4 stable attachment bytes",
                    mime="application/pdf",
                )
            ],
            handling=detect_handling(b"# PROJ-99\n", mime="text/markdown"),
            metadata={"diff": {"classification": "trivial", "changed_fields": ["Rank"], "changed_sections": []}},
            observed_at="2026-12-09T11:05:00Z",
        )
        self.assertTrue(r2.created)

        # Exporting on v2 with --material-only keeps v1 staged and skips restaging trivial churn.
        drop_v2 = export_librarian_drop(
            self.bucket,
            drop_dir,
            consumer="falcon-librarian",
            material_only=True,
        )
        self.assertEqual(drop_v2["exported_submissions"], 2)
        self.assertEqual(drop_v2["updated_submissions"], 0)
        self.assertEqual(drop_v2["skipped_unchanged"], 2)
        v2_descriptors = {
            json.loads(p.read_text(encoding="utf-8"))["format"]: json.loads(p.read_text(encoding="utf-8"))
            for p in drop_dir.glob("*.submission.json")
        }
        self.assertEqual(v2_descriptors["text"]["submission_id"], v1_primary_sub_id)
        self.assertIsNone(v2_descriptors["text"]["correction_of"])

        export_cohort_inbox(
            self.bucket,
            cohort_dir,
            consumer="cohort-sync",
            material_only=True,
        )
        self.assertEqual(staged_md.read_text(encoding="utf-8"), "# PROJ-99\n\nInitial specification v1.\n")

        ticket_v2 = export_jira_ticket(
            self.bucket,
            None,
            tickets_dir,
            consumer="engineer",
            material_only=True,
        )
        self.assertEqual(ticket_v2["exported_tickets"], 0)
        self.assertEqual(json.loads(staged_ticket.read_text(encoding="utf-8"))["summary"], "Initial v1")

        # v3 (material): prose and ticket summary change materially while attachment stays identical.
        r3 = self.bucket.record(
            connector="jira",
            origin_kind="declared-remote",
            system="jira",
            instance="https://example.atlassian.net",
            upstream_id="PROJ-99",
            upstream_version="3",
            locator="https://example.atlassian.net/browse/PROJ-99",
            artifact_bytes=b'{"key":"PROJ-99","version":3}\n',
            artifact_filename="PROJ-99.json",
            artifact_mime="application/json",
            renditions=[
                RenditionInput(
                    role="markdown",
                    data=b"# PROJ-99\n\nMaterially updated specification v3.\n",
                    filename="PROJ-99.md",
                    mime="text/markdown",
                ),
                RenditionInput(
                    role="normalized-ticket",
                    data=b'{"key":"PROJ-99","summary":"Material v3"}\n',
                    filename="PROJ-99.ticket.json",
                    mime="application/json",
                ),
            ],
            attachments=[
                AttachmentInput(
                    attachment_id="500",
                    filename="architecture.pdf",
                    data=b"%PDF-1.4 stable attachment bytes",
                    mime="application/pdf",
                )
            ],
            handling=detect_handling(b"# PROJ-99\n", mime="text/markdown"),
            metadata={"diff": {"classification": "material", "changed_fields": ["description", "summary"]}},
            observed_at="2026-12-09T11:10:00Z",
        )
        self.assertTrue(r3.created)

        drop_v3 = export_librarian_drop(
            self.bucket,
            drop_dir,
            consumer="falcon-librarian",
            material_only=True,
        )
        self.assertEqual(drop_v3["exported_submissions"], 2)
        self.assertEqual(drop_v3["updated_submissions"], 1)
        self.assertEqual(drop_v3["skipped_unchanged"], 1)
        v3_descriptors = {
            json.loads(p.read_text(encoding="utf-8"))["format"]: json.loads(p.read_text(encoding="utf-8"))
            for p in drop_dir.glob("*.submission.json")
        }
        self.assertEqual(set(v3_descriptors.keys()), {"text", "pdf"})
        self.assertNotEqual(v3_descriptors["text"]["submission_id"], v1_primary_sub_id)
        self.assertEqual(v3_descriptors["text"]["correction_of"], v1_primary_sub_id)
        self.assertEqual(v3_descriptors["text"]["origin"]["version"], "3")
        # Unchanged attachment keeps its original submission_id and correction_of: None.
        self.assertEqual(v3_descriptors["pdf"]["submission_id"], v1_att_sub_id)
        self.assertIsNone(v3_descriptors["pdf"]["correction_of"])
        # Stale v1 primary staged file and descriptor were pruned.
        self.assertFalse((drop_dir / v1_descriptors["text"]["name"]).exists())
        self.assertFalse((drop_dir / f"{v1_descriptors['text']['name']}.submission.json").exists())

        export_cohort_inbox(
            self.bucket,
            cohort_dir,
            consumer="cohort-sync",
            material_only=True,
        )
        self.assertEqual(staged_md.read_text(encoding="utf-8"), "# PROJ-99\n\nMaterially updated specification v3.\n")

        ticket_v3 = export_jira_ticket(
            self.bucket,
            None,
            tickets_dir,
            consumer="engineer",
            material_only=True,
        )
        self.assertEqual(ticket_v3["exported_tickets"], 1)
        self.assertEqual(json.loads(staged_ticket.read_text(encoding="utf-8"))["summary"], "Material v3")
        prev_rcpt_path = tickets_dir / f"PROJ-99--{id_tag}" / "previous-receipt.json"
        prev_rcpt = json.loads(prev_rcpt_path.read_text(encoding="utf-8"))
        self.assertEqual(prev_rcpt["receipt_id"], r1.receipt["receipt_id"])

        # Exporting v1 -> v3 into a fresh drop directory using the existing consumer state
        # re-stages the files with correction_of preserved.
        fresh_drop = self.root / "drop-fresh"
        drop_fresh_res = export_librarian_drop(
            self.bucket,
            fresh_drop,
            consumer="falcon-librarian",
            material_only=True,
        )
        self.assertEqual(drop_fresh_res["exported_submissions"], 2)
        fresh_descs = {
            json.loads(p.read_text(encoding="utf-8"))["format"]: json.loads(p.read_text(encoding="utf-8"))
            for p in fresh_drop.glob("*.submission.json")
        }
        self.assertEqual(fresh_descs["text"]["submission_id"], v3_descriptors["text"]["submission_id"])
        self.assertEqual(fresh_descs["text"]["correction_of"], v1_primary_sub_id)
        self.assertEqual(fresh_descs["pdf"]["submission_id"], v1_att_sub_id)
        self.assertIsNone(fresh_descs["pdf"]["correction_of"])

        # Validate descriptors against Librarian contract (and live drop_submit if available).
        for desc in fresh_descs.values():
            self.assertEqual(desc["version"], 1)
            self.assertRegex(desc["submission_id"], r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")
            if desc["correction_of"] is not None:
                self.assertRegex(desc["correction_of"], r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")
                self.assertNotEqual(desc["correction_of"], desc["submission_id"])
            self.assertTrue((fresh_drop / desc["name"]).is_file())

    def test_review_regressions_rollback_shared_consumer_and_ticket_predecessor(self) -> None:
        # 1. Shared consumer between librarian-drop and cohort-inbox preserves submissions map.
        drop_dir = self.root / "shared-drop"
        cohort_dir = self.root / "shared-cohort"
        r_a = self._record_local("policy.md", b"# Policy A\n", observed_at="2026-12-09T12:00:00Z")
        export_librarian_drop(self.bucket, drop_dir, consumer="shared-consumer")
        descs_a = [json.loads(p.read_text(encoding="utf-8")) for p in drop_dir.glob("*.submission.json")]
        self.assertEqual(len(descs_a), 1)
        sub_a1 = descs_a[0]["submission_id"]

        # Running cohort-inbox with the same consumer must NOT wipe submissions tracking.
        export_cohort_inbox(self.bucket, cohort_dir, consumer="shared-consumer")
        state_after_cohort = load_consumer_state(self.bucket, "shared-consumer")
        ukey = compute_upstream_key(r_a.receipt["origin"])
        self.assertIn("submissions", state_after_cohort["items"][ukey])

        # 2. Content transition A -> B -> A allocates a distinct submission_id for the rollback to A
        #    and chains correction_of: A1 -> B -> A2 (no cycle back to A1's submission_id).
        self._record_local("policy.md", b"# Policy B\n", observed_at="2026-12-09T12:05:00Z")
        export_librarian_drop(self.bucket, drop_dir, consumer="shared-consumer")
        descs_b = [json.loads(p.read_text(encoding="utf-8")) for p in drop_dir.glob("*.submission.json")]
        self.assertEqual(len(descs_b), 1)
        sub_b = descs_b[0]["submission_id"]
        self.assertEqual(descs_b[0]["correction_of"], sub_a1)
        self.assertNotEqual(sub_b, sub_a1)

        # Revert back to A's exact bytes (reuses r_a receipt_id, emits a new change event).
        self._record_local("policy.md", b"# Policy A\n", observed_at="2026-12-09T12:10:00Z")
        export_librarian_drop(self.bucket, drop_dir, consumer="shared-consumer")
        descs_a2 = [json.loads(p.read_text(encoding="utf-8")) for p in drop_dir.glob("*.submission.json")]
        self.assertEqual(len(descs_a2), 1)
        sub_a2 = descs_a2[0]["submission_id"]
        self.assertEqual(descs_a2[0]["correction_of"], sub_b)
        self.assertNotEqual(sub_a2, sub_a1)
        self.assertNotEqual(sub_a2, sub_b)

        # 3. Single-receipt jira-ticket export with material_only resolves predecessor of the material
        #    receipt (r1 -> r2 material -> r3 trivial => exporting r3 with material_only stages r2 with prev r1),
        #    and exporting r1 into the same directory removes stale previous-receipt.json.
        jr1 = self.bucket.record(
            connector="jira",
            origin_kind="declared-remote",
            system="jira",
            instance="https://example.atlassian.net",
            upstream_id="PROJ-55",
            upstream_version="1",
            locator="https://example.atlassian.net/browse/PROJ-55",
            artifact_bytes=b'{"key":"PROJ-55","v":1}\n',
            artifact_filename="PROJ-55.json",
            artifact_mime="application/json",
            renditions=[
                RenditionInput(
                    role="normalized-ticket",
                    data=b'{"key":"PROJ-55","summary":"v1"}\n',
                    filename="PROJ-55.ticket.json",
                    mime="application/json",
                )
            ],
            handling=detect_handling(b"v1", mime="text/plain"),
            observed_at="2026-12-09T12:20:00Z",
        )
        jr2 = self.bucket.record(
            connector="jira",
            origin_kind="declared-remote",
            system="jira",
            instance="https://example.atlassian.net",
            upstream_id="PROJ-55",
            upstream_version="2",
            locator="https://example.atlassian.net/browse/PROJ-55",
            artifact_bytes=b'{"key":"PROJ-55","v":2}\n',
            artifact_filename="PROJ-55.json",
            artifact_mime="application/json",
            renditions=[
                RenditionInput(
                    role="normalized-ticket",
                    data=b'{"key":"PROJ-55","summary":"v2 material"}\n',
                    filename="PROJ-55.ticket.json",
                    mime="application/json",
                )
            ],
            handling=detect_handling(b"v2", mime="text/plain"),
            metadata={"diff": {"classification": "material", "changed_fields": ["summary"]}},
            observed_at="2026-12-09T12:25:00Z",
        )
        jr3 = self.bucket.record(
            connector="jira",
            origin_kind="declared-remote",
            system="jira",
            instance="https://example.atlassian.net",
            upstream_id="PROJ-55",
            upstream_version="3",
            locator="https://example.atlassian.net/browse/PROJ-55",
            artifact_bytes=b'{"key":"PROJ-55","v":3}\n',
            artifact_filename="PROJ-55.json",
            artifact_mime="application/json",
            renditions=[
                RenditionInput(
                    role="normalized-ticket",
                    data=b'{"key":"PROJ-55","summary":"v2 material","rank":"1"}\n',
                    filename="PROJ-55.ticket.json",
                    mime="application/json",
                )
            ],
            handling=detect_handling(b"v2", mime="text/plain"),
            metadata={"diff": {"classification": "trivial", "changed_fields": ["Rank"]}},
            observed_at="2026-12-09T12:30:00Z",
        )

        single_ticket_dir = self.root / "single-ticket"
        bundle_r3_mat = export_jira_ticket(
            self.bucket,
            jr3.receipt["receipt_id"],
            single_ticket_dir,
            material_only=True,
        )
        self.assertEqual(bundle_r3_mat["receipt_id"], jr2.receipt["receipt_id"])
        self.assertEqual(bundle_r3_mat["previous_receipt_id"], jr1.receipt["receipt_id"])
        self.assertTrue((single_ticket_dir / "previous-receipt.json").is_file())
        self.assertEqual(
            json.loads((single_ticket_dir / "previous-receipt.json").read_text(encoding="utf-8"))["receipt_id"],
            jr1.receipt["receipt_id"],
        )

        # Now export jr1 (which has no predecessor) into the same directory: previous-receipt.json is removed.
        bundle_r1 = export_jira_ticket(self.bucket, jr1.receipt["receipt_id"], single_ticket_dir)
        self.assertNotIn("previous_receipt_id", bundle_r1)
        self.assertFalse((single_ticket_dir / "previous-receipt.json").exists())

        # 4. Interrupted index/change-feed recovery: if index/by-upstream was written before changes.jsonl
        #    received the event for jr3, re-recording jr3 appends the missing change event.
        changes_lines = self.bucket.changes_path.read_text(encoding="utf-8").splitlines(keepends=True)
        self.bucket.changes_path.write_text("".join(changes_lines[:-1]), encoding="utf-8")
        before_count = len(list_changes(self.bucket))
        self.bucket.sync_upstream_index(jr3.receipt)
        after_events = list_changes(self.bucket)
        self.assertEqual(len(after_events), before_count + 1)
        self.assertEqual(after_events[-1]["receipt_id"], jr3.receipt["receipt_id"])
        self.assertEqual(after_events[-1]["previous_receipt_id"], jr2.receipt["receipt_id"])

    def test_private_config_file_loads_through_parent_relative_path(self) -> None:
        env_file = self.root / "cfg" / "atlassian.env"
        write_private_env_file(env_file, {"COLLECTOR_ATLASSIAN_EMAIL": "bot@example.org"})
        (self.root / "other").mkdir()
        relative = self.root / "other" / ".." / "cfg" / "atlassian.env"
        self.assertEqual(parse_env_file(relative)["COLLECTOR_ATLASSIAN_EMAIL"], "bot@example.org")

    def test_config_helpers_accept_str_and_path_inputs(self) -> None:
        env_file_str = str(self.root / "atlassian-str.env")
        write_private_env_file(
            env_file_str,
            {
                "COLLECTOR_ATLASSIAN_BASE": "https://example.atlassian.net/",
                "COLLECTOR_ATLASSIAN_EMAIL": "bot@example.org",
                "COLLECTOR_ATLASSIAN_TOKEN": "synthetic-secret",
            },
        )
        parsed = parse_env_file(env_file_str)
        self.assertEqual(parsed["COLLECTOR_ATLASSIAN_EMAIL"], "bot@example.org")

        atl_cfg = load_atlassian_config(config_file=env_file_str, environ={})
        self.assertEqual(atl_cfg["base_url"], "https://example.atlassian.net")
        self.assertEqual(atl_cfg["config_path"], str(Path(env_file_str).expanduser()))

        mail_file_str = str(self.root / "mail-str.env")
        saved_path = save_mail_setup(
            "https://script.google.com/macros/s/synth/exec",
            rclone_remote="synth-remote",
            config_file=mail_file_str,
        )
        self.assertEqual(saved_path, Path(mail_file_str))
        mail_cfg = load_mail_config(config_file=mail_file_str, environ={})
        self.assertEqual(mail_cfg["webapp_url"], "https://script.google.com/macros/s/synth/exec")
        self.assertEqual(mail_cfg["rclone_remote"], "synth-remote")


if __name__ == "__main__":
    unittest.main()
