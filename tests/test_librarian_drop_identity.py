"""Librarian drop descriptors carry the Collector receipt identity (synthetic data only)."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from typing import Any

from collector.bucket import AttachmentInput, CollectorBucket, StoredReceipt, compute_upstream_key
from collector.export import export_librarian_drop
from collector.handling import detect_handling

DESCRIPTOR_ORIGIN_KEYS = {"kind", "system", "locator", "version", "upstream_id", "instance"}


class LibrarianDropIdentityTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.bucket = CollectorBucket(self.root / "bucket")

    def _record(self, **params: Any) -> StoredReceipt:
        payload = params.pop("payload", b"# Synthetic note\n")
        defaults: dict[str, Any] = {
            "upstream_version": None,
            "artifact_bytes": payload,
            "artifact_mime": "text/markdown",
            "handling": detect_handling(payload, mime="text/markdown"),
        }
        defaults.update(params)
        return self.bucket.record(**defaults)

    def _export(self, name: str = "drop", *, identity: bool = True) -> dict[str, dict[str, Any]]:
        out = self.root / name
        export_librarian_drop(self.bucket, out, actor="unit-test", reason="Synthetic test", receipt_identity=identity)
        return {
            path.name: json.loads(path.read_text(encoding="utf-8")) for path in sorted(out.glob("*.submission.json"))
        }

    def _record_all_origin_kinds(self) -> dict[str, StoredReceipt]:
        return {
            "jira": self._record(
                connector="jira",
                origin_kind="declared-remote",
                system="jira",
                instance="https://example.atlassian.net",
                upstream_id="PROJ-1",
                upstream_version="2026-12-09T10:00:00Z",
                locator="https://example.atlassian.net/browse/PROJ-1",
                artifact_filename="PROJ-1.md",
            ),
            "confluence": self._record(
                connector="confluence",
                origin_kind="declared-remote",
                system="confluence",
                instance="https://example.atlassian.net/wiki",
                upstream_id="12345",
                upstream_version="7",
                locator="https://example.atlassian.net/wiki/spaces/DOC/pages/12345",
                artifact_filename="page-12345.md",
            ),
            "gmail": self._record(
                connector="gmail",
                origin_kind="declared-remote",
                system="gmail",
                instance="mailbox@example.test",
                upstream_id="msg-0001",
                upstream_version="1765000000000",
                locator="gmail://mailbox@example.test/msg-0001",
                artifact_filename="msg-0001.md",
            ),
            "eml": self._record(
                connector="eml",
                origin_kind="local-path",
                system="eml",
                instance=None,
                upstream_id="inbox/note.eml",
                locator="inbox/note.eml",
                artifact_filename="note.md",
            ),
            "dropbox": self._record(
                connector="human-dropbox",
                origin_kind="local-path",
                system="human-dropbox",
                instance=None,
                upstream_id="team/memo.md",
                locator="team/memo.md",
                artifact_filename="memo.md",
            ),
        }

    def test_descriptors_carry_receipt_id_and_upstream_key_for_every_connector(self) -> None:
        receipts = self._record_all_origin_kinds()
        descriptors = self._export()
        self.assertEqual(len(descriptors), len(receipts))
        by_receipt = {d["collector_receipt_id"]: d for d in descriptors.values()}
        for name, stored in receipts.items():
            origin = stored.receipt["origin"]
            desc = by_receipt[stored.receipt["receipt_id"]]
            self.assertEqual(desc["upstream_key"], compute_upstream_key(origin), name)
            self.assertEqual(set(desc["origin"]), DESCRIPTOR_ORIGIN_KEYS, name)
            self.assertEqual(desc["origin"]["upstream_id"], origin["upstream_id"], name)
            self.assertEqual(desc["origin"]["instance"], origin["instance"], name)
            self.assertEqual(desc["origin"]["system"], origin["system"], name)
            self.assertEqual(desc["origin"]["locator"], origin["locator"], name)

    def test_default_export_is_plain_v1_the_librarian_accepts(self) -> None:
        self._record_all_origin_kinds()
        root_keys = {
            "version", "submission_id", "correction_of", "format", "name", "actor", "reason", "origin",
            "expected_sha256",
        }  # fmt: skip
        descriptors = self._export("plain", identity=False)
        self.assertEqual(len(descriptors), 5)
        for desc in descriptors.values():
            self.assertEqual(set(desc), root_keys)
            self.assertEqual(set(desc["origin"]), {"kind", "system", "locator", "version"})

    def test_default_re_export_after_identity_export_is_byte_identical_per_submission(self) -> None:
        self._record_all_origin_kinds()
        self._export("mixed", identity=True)
        before = {p.name: p.read_bytes() for p in (self.root / "mixed").glob("*.submission.json")}
        self._export("mixed", identity=False)
        after = {p.name: p.read_bytes() for p in (self.root / "mixed").glob("*.submission.json")}
        self.assertEqual(before, after)

    def test_identity_enabled_after_plain_export_keeps_staged_sidecars_byte_identical(self) -> None:
        self._record_all_origin_kinds()
        self._export("upgrade", identity=False)
        before = {p.name: p.read_bytes() for p in (self.root / "upgrade").glob("*.submission.json")}
        self._export("upgrade", identity=True)
        after = {p.name: p.read_bytes() for p in (self.root / "upgrade").glob("*.submission.json")}
        self.assertEqual(before, after)

    def test_golden_jira_descriptor(self) -> None:
        stored = self._receipt_for_golden_jira()
        (desc,) = self._export().values()
        self.assertEqual(
            desc,
            {
                "version": 1,
                "submission_id": desc["submission_id"],
                "correction_of": None,
                "format": "text",
                "name": desc["name"],
                "actor": "unit-test",
                "reason": "Synthetic test",
                "origin": {
                    "kind": "declared-remote",
                    "system": "jira",
                    "locator": "https://example.atlassian.net/browse/PROJ-1",
                    "version": "2026-12-09T10:00:00Z",
                    "upstream_id": "PROJ-1",
                    "instance": "https://example.atlassian.net",
                },
                "expected_sha256": stored.receipt["artifact"]["sha256"],
                "collector_receipt_id": stored.receipt["receipt_id"],
                "upstream_key": compute_upstream_key(stored.receipt["origin"]),
            },
        )

    def _receipt_for_golden_jira(self) -> StoredReceipt:
        return self._record(
            connector="jira",
            origin_kind="declared-remote",
            system="jira",
            instance="https://example.atlassian.net",
            upstream_id="PROJ-1",
            upstream_version="2026-12-09T10:00:00Z",
            locator="https://example.atlassian.net/browse/PROJ-1",
            artifact_filename="PROJ-1.md",
        )

    def test_local_path_descriptor_has_null_instance_and_keeps_upstream_id(self) -> None:
        stored = self._record(
            connector="human-dropbox",
            origin_kind="local-path",
            system="human-dropbox",
            instance=None,
            upstream_id="team/memo.md",
            locator="team/memo.md",
            artifact_filename="memo.md",
        )
        (desc,) = self._export().values()
        self.assertIsNone(desc["origin"]["instance"])
        self.assertEqual(desc["origin"]["upstream_id"], "team/memo.md")
        self.assertEqual(desc["collector_receipt_id"], stored.receipt["receipt_id"])

    def test_operator_supplied_descriptor_leaves_identity_null(self) -> None:
        self._record(
            connector="human-dropbox",
            origin_kind="operator-supplied",
            system="human-dropbox",
            instance=None,
            upstream_id="loose/note.md",
            locator="loose/note.md",
            artifact_filename="note.md",
        )
        (desc,) = self._export().values()
        self.assertEqual(
            desc["origin"],
            {
                "kind": "operator-supplied",
                "system": None,
                "locator": None,
                "version": None,
                "upstream_id": None,
                "instance": None,
            },
        )
        self.assertIsNone(desc["collector_receipt_id"])
        self.assertIsNone(desc["upstream_key"])

    def test_re_export_is_idempotent(self) -> None:
        self._record_all_origin_kinds()
        first = self._export("drop-a")
        again = self._export("drop-a")
        fresh = self._export("drop-b")
        self.assertEqual(first, again)
        self.assertEqual(first, fresh)

    def test_attachment_descriptor_shares_the_parent_receipt_identity(self) -> None:
        stored = self._record(
            connector="jira",
            origin_kind="declared-remote",
            system="jira",
            instance="https://example.atlassian.net",
            upstream_id="PROJ-2",
            upstream_version="2026-12-09T10:00:00Z",
            locator="https://example.atlassian.net/browse/PROJ-2",
            artifact_filename="PROJ-2.md",
            attachments=[
                AttachmentInput(
                    attachment_id="9", filename="spec.pdf", data=b"%PDF-1.4 synthetic", mime="application/pdf"
                )
            ],
        )
        descriptors = list(self._export().values())
        self.assertEqual(len(descriptors), 2)
        for desc in descriptors:
            self.assertEqual(desc["collector_receipt_id"], stored.receipt["receipt_id"])
            self.assertEqual(desc["upstream_key"], compute_upstream_key(stored.receipt["origin"]))
            self.assertEqual(desc["origin"]["upstream_id"], "PROJ-2")

    def test_reused_attachment_submission_keeps_its_original_receipt_in_every_destination(self) -> None:
        attachment = AttachmentInput(
            attachment_id="9", filename="spec.pdf", data=b"%PDF-1.4 synthetic", mime="application/pdf"
        )
        common: dict[str, Any] = {
            "connector": "jira",
            "origin_kind": "declared-remote",
            "system": "jira",
            "instance": "https://example.atlassian.net",
            "upstream_id": "PROJ-3",
            "locator": "https://example.atlassian.net/browse/PROJ-3",
            "artifact_filename": "PROJ-3.md",
            "attachments": [attachment],
        }
        first = self._record(upstream_version="1", payload=b"# Synthetic v1\n", **common)
        existing = self._export("existing")
        second = self._record(upstream_version="2", payload=b"# Synthetic v2\n", **common)
        self.assertNotEqual(first.receipt["receipt_id"], second.receipt["receipt_id"])
        export_librarian_drop(
            self.bucket, self.root / "existing", actor="unit-test", reason="Synthetic test", receipt_identity=True
        )
        fresh = self._export("fresh")

        def pdf_descriptors(drop: str) -> list[dict[str, Any]]:
            found = [
                json.loads(p.read_text(encoding="utf-8")) for p in (self.root / drop).glob("*.submission.json")
            ]
            return [d for d in found if d["format"] == "pdf"]

        (existing_pdf,) = pdf_descriptors("existing")
        (fresh_pdf,) = pdf_descriptors("fresh")
        self.assertEqual(existing_pdf, fresh_pdf)
        self.assertEqual(fresh_pdf["collector_receipt_id"], first.receipt["receipt_id"])
        self.assertEqual(fresh_pdf["origin"]["version"], "1")
        text_ids = {d["collector_receipt_id"] for d in fresh.values() if d["format"] == "text"}
        self.assertEqual(text_ids, {second.receipt["receipt_id"]})
        self.assertEqual(len(existing), 2)

    def test_eval_script_reports_full_recovery(self) -> None:
        import sys

        sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
        try:
            import eval_drop_identity
        finally:
            sys.path.pop(0)
        result = eval_drop_identity.measure(self.root / "eval")
        self.assertEqual(result["non_operator_descriptors"], 6)
        self.assertEqual(result["percent"], 100.0)
        default = eval_drop_identity.measure(self.root / "eval-default", receipt_identity=False)
        self.assertEqual(default["percent"], 0.0)


if __name__ == "__main__":
    unittest.main()
