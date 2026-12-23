"""Drive collection against a synthetic Drive v3 API: binary and native exports, reruns, scope, handoff."""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import tempfile
import unittest
import unittest.mock
from pathlib import Path
from typing import Any

from fake_drive import DOC, FOLDER, SHORTCUT, FakeDrive, meta
from schema_check import schema_errors

from collector.bucket import CollectorBucket
from collector.cli import run
from collector.connectors.gdrive import DriveClient
from collector.connectors.gdrive_collect import DriveCollectError, collect_gdrive, validate_collect_roots
from collector.export import export_cohort_inbox, export_librarian_drop
from collector.handling import HandlingFloor

HANDLING = HandlingFloor("internal", False, ())
PDF = b"%PDF-1.4 synthetic plan"
MD5 = hashlib.md5(PDF, usedforsecurity=False).hexdigest()
DOCX_MIME = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
XLSX_MIME = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
SHEET = "application/vnd.google-apps.spreadsheet"
SCHEMA = json.loads(
    (Path(__file__).resolve().parent.parent / "schemas" / "collector-receipt-v1.schema.json").read_text("utf-8")
)


class CollectBase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.bucket = CollectorBucket(self.root / "bucket")
        self.api = FakeDrive()
        self.client = DriveClient(
            token_provider=lambda: "synthetic-token",
            api_base="https://drive.example.test/drive/v3",
            opener=self.api.opener,
        )
        self.api.put(meta("proj-f", "Projects", mimeType=FOLDER, parents=["rootid"]))
        self.api.put(meta("sub-f", "Alpha Plans", mimeType=FOLDER, parents=["proj-f"]))
        self.api.put(
            meta("file-1", "plan.pdf", parents=["sub-f"], size=str(len(PDF)), headRevisionId="rev1", md5Checksum=MD5)
        )
        self.api.contents["file-1"] = PDF
        self.api.put(meta("doc-1", "Design Notes", mimeType=DOC, parents=["proj-f"], version="7"))
        self.api.exports[("doc-1", DOCX_MIME)] = b"PK-docx-v7"
        self.api.exports[("doc-1", "text/plain")] = b"Design notes version seven\n"
        self.api.put(meta("sheet-1", "Budget", mimeType=SHEET, parents=["proj-f"], version="3"))
        self.api.exports[("sheet-1", XLSX_MIME)] = b"PK-xlsx-v3"
        self.api.put(meta("trash-1", "old.pdf", parents=["proj-f"], trashed=True, headRevisionId="r0"))
        self.api.put(
            meta("sc-1", "link", mimeType=SHORTCUT, parents=["proj-f"], shortcutDetails={"targetId": "file-1"})
        )
        self.api.put(meta("other-1", "elsewhere.pdf", parents=["other-f"], headRevisionId="r9"))
        self.api.files["rootid"] = meta("rootid", "My Drive", mimeType=FOLDER)

    def collect(self, **kw: Any) -> dict[str, Any]:
        params: dict[str, Any] = {"roots": ["proj-f"], "floor": HANDLING}
        params.update(kw)
        return collect_gdrive(self.bucket, self.client, **params)

    def receipt(self, file_id: str) -> dict[str, Any]:
        rows = self.bucket.iter_receipts(connector="gdrive", latest_only=True)
        (found,) = [r for r in rows if r["origin"]["upstream_id"] == file_id]
        return found


class CollectTests(CollectBase):
    def test_collects_binary_and_native_files_with_provenance(self) -> None:
        report = self.collect()
        self.assertEqual(report["scan_completeness"], "complete")
        self.assertEqual(len(report["created_receipts"]), 3)
        self.assertEqual({s["reason"] for s in report["skipped"]}, {"shortcut"})
        self.assertEqual({m for m, _ in self.api.calls}, {"GET"})

        pdf = self.receipt("file-1")
        self.assertEqual(self.bucket.read_blob(pdf["artifact"]), PDF)
        self.assertEqual(pdf["origin"]["upstream_version"], f"rev:rev1;md5:{MD5}")
        self.assertEqual(pdf["origin"]["connector"], "gdrive")
        self.assertEqual(pdf["metadata"]["path"], "Projects/Alpha Plans")
        self.assertEqual(pdf["metadata"]["collect_root"], "proj-f")
        self.assertEqual(pdf["artifact"]["filename"], "plan.pdf")

        doc = self.receipt("doc-1")
        self.assertEqual(doc["origin"]["upstream_version"], f"v7;export={DOCX_MIME}")
        self.assertEqual(doc["artifact"]["mime"], DOCX_MIME)
        self.assertEqual(doc["artifact"]["filename"], "Design_Notes.docx")
        self.assertEqual([r["role"] for r in doc["renditions"]], ["plain-text"])
        self.assertEqual(doc["metadata"]["export_mime"], DOCX_MIME)
        self.assertEqual(doc["metadata"]["source_mime"], DOC)

        sheet = self.receipt("sheet-1")
        self.assertEqual(sheet["origin"]["upstream_version"], f"v3;export={XLSX_MIME}")
        self.assertEqual(sheet["renditions"], [])

        for found in (pdf, doc, sheet):
            self.assertEqual(schema_errors(found, SCHEMA), [])
        self.assertEqual(self.bucket.verify()["receipts_verified"], 3)

    def test_trashed_files_and_files_outside_the_root_are_not_collected(self) -> None:
        self.collect()
        ids = {r["origin"]["upstream_id"] for r in self.bucket.iter_receipts(connector="gdrive")}
        self.assertEqual(ids, {"file-1", "doc-1", "sheet-1"})

    def test_rerun_is_idempotent_and_skips_fetching_unchanged_items(self) -> None:
        self.collect()
        self.api.calls.clear()
        again = self.collect()
        self.assertEqual(again["created_receipts"], [])
        self.assertEqual(len(again["unchanged_receipts"]), 3)
        self.assertEqual(self.bucket.verify()["receipts_verified"], 3)
        fetched = [url for _, url in self.api.calls if "alt=media" in url or "/export" in url]
        self.assertEqual(fetched, [])

    def test_changed_revision_writes_a_new_receipt_and_keeps_history(self) -> None:
        self.collect()
        old = self.receipt("doc-1")["receipt_id"]
        self.api.put(meta("doc-1", "Design Notes", mimeType=DOC, parents=["proj-f"], version="8"))
        self.api.exports[("doc-1", DOCX_MIME)] = b"PK-docx-v8"
        self.api.exports[("doc-1", "text/plain")] = b"Design notes version eight\n"
        report = self.collect()
        self.assertEqual(len(report["created_receipts"]), 1)
        new = self.receipt("doc-1")
        self.assertNotEqual(new["receipt_id"], old)
        self.assertEqual(new["origin"]["upstream_version"], f"v8;export={DOCX_MIME}")
        self.bucket.get_receipt(old)  # earlier revision stays retained
        self.assertEqual(self.bucket.verify()["receipts_verified"], 4)

    def test_rename_and_move_keep_one_identity(self) -> None:
        self.collect()
        self.api.put(
            meta(
                "file-1",
                "renamed plan.pdf",
                parents=["proj-f"],
                size=str(len(PDF)),
                headRevisionId="rev1",
                md5Checksum=MD5,
            )
        )
        self.collect()
        pdfs = [r for r in self.bucket.iter_receipts(connector="gdrive") if r["origin"]["upstream_id"] == "file-1"]
        self.assertEqual(len(pdfs), 1)  # same version: no duplicate receipt for a rename or move

    def test_missing_items_are_reported_unobserved_not_deleted(self) -> None:
        self.collect()
        self.api.remove("file-1")
        report = self.collect()
        self.assertEqual([u["file_id"] for u in report["unobserved"]], ["file-1"])
        self.bucket.get_receipt(self.receipt("file-1")["receipt_id"])  # receipt and bytes remain
        self.assertEqual(self.bucket.verify()["receipts_verified"], 3)

    def test_partial_runs_never_report_unobserved(self) -> None:
        self.collect()
        self.api.remove("file-1")
        self.api.denied.add("sub-f")
        report = self.collect()
        self.assertEqual(report["scan_completeness"], "partial")
        self.assertEqual(report["unobserved"], [])

    def test_md5_mismatch_is_an_error_and_records_nothing(self) -> None:
        self.api.contents["file-1"] = b"tampered"
        report = self.collect()
        self.assertEqual(report["scan_completeness"], "partial")
        self.assertTrue(any("md5Checksum" in e for e in report["errors"]))
        self.assertNotIn("file-1", {r["origin"]["upstream_id"] for r in self.bucket.iter_receipts()})

    def test_file_changing_during_export_is_not_recorded(self) -> None:
        def mutate(fid: str) -> None:
            if fid == "doc-1" and self.api.files["doc-1"]["version"] == "7":
                self.api.files["doc-1"] = {**self.api.files["doc-1"], "version": "8"}

        self.api.media_hook = mutate
        report = self.collect()
        self.assertTrue(any("changed while" in e for e in report["errors"]))
        self.assertNotIn("doc-1", {r["origin"]["upstream_id"] for r in self.bucket.iter_receipts()})

    def test_text_export_failure_records_a_partial_receipt_then_completes(self) -> None:
        del self.api.exports[("doc-1", "text/plain")]
        report = self.collect()
        self.assertEqual(report["scan_completeness"], "partial")
        self.assertEqual(self.receipt("doc-1")["scan_completeness"], "partial")
        self.api.exports[("doc-1", "text/plain")] = b"Design notes version seven\n"
        fixed = self.collect()
        self.assertEqual(fixed["scan_completeness"], "complete")
        self.assertEqual(self.receipt("doc-1")["scan_completeness"], "complete")

    def test_limit_truncates_and_reports_partial(self) -> None:
        report = self.collect(limit=1)
        self.assertTrue(report["truncated"])
        self.assertEqual(report["scan_completeness"], "partial")
        self.assertEqual(len(report["created_receipts"]), 1)
        self.assertEqual(report["unobserved"], [])

    def test_small_limit_makes_progress_across_reruns(self) -> None:
        for expected in (1, 2, 3):
            report = self.collect(limit=1)
            self.assertEqual(len(self.bucket.iter_receipts(connector="gdrive", latest_only=True)), expected)
        final = self.collect(limit=1)  # nothing left to fetch: unchanged items spend no budget
        self.assertEqual(final["scan_completeness"], "complete")
        self.assertFalse(final["truncated"])
        self.assertEqual(report["created_receipts"].__len__(), 1)

    def test_move_between_roots_is_tracked_under_the_new_root(self) -> None:
        self.api.put(meta("proj-g", "Archive", mimeType=FOLDER, parents=["rootid"]))
        self.collect(roots=["proj-f", "proj-g"])
        self.api.put(
            meta("file-1", "plan.pdf", parents=["proj-g"], size=str(len(PDF)), headRevisionId="rev1", md5Checksum=MD5)
        )
        moved = self.collect(roots=["proj-f", "proj-g"])
        self.assertEqual(moved["created_receipts"], [])  # an unchanged move adds no receipt
        self.assertEqual(moved["unobserved"], [])
        self.api.remove("file-1")
        gone = self.collect(roots=["proj-g"])  # only the new root is scanned
        self.assertEqual([u["file_id"] for u in gone["unobserved"]], ["file-1"])

    def test_oversized_and_unsupported_native_files_are_skipped_visibly(self) -> None:
        self.api.put(meta("big-1", "huge.bin", parents=["proj-f"], size=str(10**12), headRevisionId="rb"))
        self.api.put(meta("form-1", "Survey", mimeType="application/vnd.google-apps.form", parents=["proj-f"]))
        report = self.collect()
        reasons = {s["file_id"]: s["reason"] for s in report["skipped"]}
        self.assertEqual(reasons["big-1"], "too-large")
        self.assertEqual(reasons["form-1"], "unsupported-native-type")

    def test_explicit_handling_floor_is_recorded(self) -> None:
        self.collect(floor=HandlingFloor("restricted", True, ("CUI//SP-PRVCY",)))
        got = self.receipt("file-1")["handling"]
        self.assertTrue(got["cui"])
        self.assertIn("CUI//SP-PRVCY", got["markings"])
        self.assertEqual(got["source_scope"], "restricted")

    def test_cui_banner_in_native_text_export_is_detected(self) -> None:
        self.api.exports[("doc-1", "text/plain")] = b"CUI//SP-PRVCY\nDesign notes\n"
        self.collect()
        self.assertTrue(self.receipt("doc-1")["handling"]["cui"])

    def test_shared_drive_root_is_accepted(self) -> None:
        self.api.drives = {"drive-aaaa1": "Team Drive"}
        self.api.put(
            meta("td-file", "charter.pdf", driveId="drive-aaaa1", parents=["drive-aaaa1"], headRevisionId="rt")
        )
        self.api.contents["td-file"] = b"charter"
        report = self.collect(roots=["drive-aaaa1"])
        self.assertEqual(report["roots"][0]["name"], "Team Drive")
        self.assertEqual(self.receipt("td-file")["metadata"]["drive_id"], "drive-aaaa1")

    def test_unreadable_root_is_an_error(self) -> None:
        report = self.collect(roots=["missing-root"])
        self.assertEqual(report["scan_completeness"], "partial")
        self.assertIn("not found or is not readable", report["errors"][0])
        self.assertEqual(report["created_receipts"], [])
        self.api.denied.add("proj-f")
        self.assertEqual(self.collect()["scan_completeness"], "partial")


class TokenFailureTests(CollectBase):
    def test_token_failure_is_a_drive_error_and_records_nothing(self) -> None:
        from collector.config import ConfigError
        from collector.connectors.gdrive import DriveClient, DriveError

        def failing() -> str:
            raise ConfigError("Google OAuth token refresh failed.")

        client = DriveClient(token_provider=failing, api_base="https://drive.example.test/drive/v3")
        with self.assertRaises(DriveError):
            client.get_file("any-id")
        with self.assertRaises(DriveError):
            client.download("any-id")
        report = collect_gdrive(self.bucket, client, roots=["rootid"], allowed_roots=None, floor=HANDLING)
        self.assertNotEqual(report["scan_completeness"], "complete")
        self.assertTrue(any("token refresh failed" in e for e in report["errors"]), report["errors"])
        self.assertEqual(list(self.bucket.iter_receipts(connector="gdrive", latest_only=True)), [])


class ScopeTests(unittest.TestCase):
    def test_roots_are_validated_and_allowlist_is_fail_closed(self) -> None:
        self.assertEqual(validate_collect_roots(["abcde", "abcde"], allowed=None), ["abcde"])
        self.assertEqual(validate_collect_roots([], allowed=["allowed-1"]), ["allowed-1"])
        with self.assertRaises(DriveCollectError):
            validate_collect_roots(["bad id!"], allowed=None)
        with self.assertRaises(DriveCollectError):
            validate_collect_roots(["other-folder"], allowed=["allowed-1"])
        with self.assertRaises(DriveCollectError):
            validate_collect_roots([], allowed=None)
        with self.assertRaises(DriveCollectError):
            validate_collect_roots([], allowed=[])


class HandoffTests(CollectBase):
    def test_exports_feed_librarian_drop_and_cohort_inbox_without_review_state(self) -> None:
        self.collect()
        drop = self.root / "drop"
        res = export_librarian_drop(self.bucket, drop, actor="collector", reason="synthetic")
        self.assertEqual(res["exported_submissions"], 3)
        descriptors = [json.loads(p.read_text()) for p in sorted(drop.glob("*.submission.json"))]
        self.assertEqual({d["format"] for d in descriptors}, {"pdf", "docx", "xlsx"})
        self.assertTrue(all(d["origin"]["system"] == "gdrive" for d in descriptors))
        fields = {"version", "submission_id", "correction_of", "format", "name", "actor", "reason", "origin"}
        # Only the existing v1 descriptor fields: no review or selection state, so selection stays human.
        self.assertTrue(all(set(d) == fields | {"expected_sha256"} for d in descriptors))
        versions = {d["origin"]["version"] for d in descriptors}
        self.assertIn(f"v7;export={DOCX_MIME}", versions)

        inbox = self.root / "inbox"
        export_cohort_inbox(self.bucket, inbox)
        names = sorted(str(p.relative_to(inbox)) for p in inbox.rglob("*") if p.is_file())
        self.assertEqual({n.rsplit("/", 1)[1] for n in names}, {"plan.pdf", "Design_Notes.docx", "Budget.xlsx"})
        self.assertTrue(all(n.startswith("gdrive/") for n in names))


class CollectCliTests(CollectBase):
    def setUp(self) -> None:
        super().setUp()
        patcher = unittest.mock.patch("collector.cli._build_gdrive_client", return_value=self.client)
        patcher.start()
        self.addCleanup(patcher.stop)

    def call(self, argv: list[str], *, expect: int = 0) -> Any:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = run(argv)
        self.assertEqual(rc, expect, err.getvalue())
        return json.loads(out.getvalue()) if out.getvalue().strip() else None

    def profile(self, roots: list[str]) -> list[str]:
        cfg = self.root / "config"
        cfg.mkdir(exist_ok=True)
        path = cfg / "profiles.local.json"
        path.write_text(
            json.dumps(
                {
                    "schema": "collector.profiles/v1",
                    "profiles": {
                        "alpha": {
                            "audience": "synthetic-audience",
                            "handling": {"source_scope": "internal", "cui": False, "markings": []},
                            "bucket": ".local/bucket/alpha",
                            "state_dir": ".local/state/alpha",
                            "outbox_dir": ".local/outbox/alpha",
                            "gdrive": {"collect_roots": roots},
                        }
                    },
                }
            )
        )
        path.chmod(0o600)
        return ["--root", str(self.root), "--profile", "alpha"]

    def test_cli_collects_with_explicit_bucket(self) -> None:
        report = self.call(["gdrive", "collect", "--bucket", str(self.root / "bucket"), "--folder", "proj-f"])
        self.assertEqual(len(report["created_receipts"]), 3)
        self.call(["gdrive", "collect", "--bucket", str(self.root / "bucket")], expect=1)  # no root requested

    def test_cli_exit_code_is_nonzero_for_partial_runs(self) -> None:
        self.api.contents["file-1"] = b"tampered"
        report = self.call(["gdrive", "collect", "--bucket", str(self.root / "bucket"), "--folder", "proj-f"], expect=1)
        self.assertEqual(report["scan_completeness"], "partial")

    def test_profile_scope_is_enforced_and_used_by_default(self) -> None:
        base = self.profile(["proj-f"])
        report = self.call([*base, "gdrive", "collect"])
        self.assertEqual(len(report["created_receipts"]), 3)
        self.assertEqual(self.call([*base, "bucket", "verify"])["receipts_verified"], 3)
        self.call([*base, "gdrive", "collect", "--folder", "sub-f"], expect=1)  # not an allowed root

    def test_sync_collects_profile_roots(self) -> None:
        base = self.profile(["proj-f"])
        summary = self.call([*base, "sync", "--connector", "gdrive"])
        self.assertEqual(len(summary["gdrive"][0]["created_receipts"]), 3)
        again = self.call([*base, "sync", "--connector", "gdrive"])
        self.assertEqual(again["gdrive"][0]["created_receipts"], [])
        profile = self.call([*base, "profile", "show", "alpha"])
        self.assertEqual(profile["gdrive"]["collect_roots"], ["proj-f"])

    def test_profile_collect_roots_fail_closed_on_bad_values(self) -> None:
        from collector.config import ConfigError
        from collector.instance import validate_profiles_payload

        with self.assertRaises(ConfigError):
            validate_profiles_payload(
                {
                    "schema": "collector.profiles/v1",
                    "profiles": {
                        "alpha": {
                            "audience": "a",
                            "handling": {"source_scope": "internal", "cui": False, "markings": []},
                            "bucket": ".local/bucket/alpha",
                            "state_dir": ".local/state/alpha",
                            "outbox_dir": ".local/outbox/alpha",
                            "gdrive": {"collect_roots": ["bad id!"]},
                        }
                    },
                },
                instance_root=self.root,
                enforce_private=False,
            )

    def test_sync_exits_nonzero_when_drive_collection_is_partial(self) -> None:
        base = self.profile(["proj-f"])
        self.api.contents["file-1"] = b"tampered"
        summary = self.call([*base, "sync", "--connector", "gdrive"], expect=1)
        self.assertEqual(summary["gdrive"][0]["scan_completeness"], "partial")
        self.assertEqual(len(summary["gdrive"][0]["created_receipts"]), 2)  # written receipts stay valid
        self.api.contents["file-1"] = PDF
        self.api.put(meta("file-9", "extra.pdf", parents=["proj-f"], headRevisionId="r9a"))
        self.api.contents["file-9"] = b"extra"
        self.call([*base, "sync", "--connector", "gdrive", "--max", "1"], expect=1)  # truncated by the limit
        self.call([*base, "sync", "--connector", "gdrive"])

    def test_cli_polls_the_changes_feed_and_reports_counts(self) -> None:
        bucket = str(self.root / "bucket")
        first = self.call(["gdrive", "collect", "--changes", "--bucket", bucket, "--folder", "proj-f"])
        self.assertEqual(first["changes"]["feeds"][0]["mode"], "full")
        self.api.put(meta("n1", "fresh.pdf", parents=["proj-f"], size="3", headRevisionId="r1"))
        self.api.contents["n1"] = b"abc"
        idle = self.call(["gdrive", "collect", "--changes", "--bucket", bucket, "--folder", "proj-f"])
        self.assertEqual(len(idle["created_receipts"]), 1)
        self.assertEqual(idle["changes"]["seen"], 1)

    def test_cli_exits_nonzero_when_a_change_cannot_be_collected(self) -> None:
        base = self.profile(["proj-f"])
        self.call([*base, "gdrive", "collect", "--changes"])
        self.api.put(meta("n1", "fresh.pdf", parents=["proj-f"], size="3", headRevisionId="r1"))
        self.api.contents["n1"] = b"abc"
        self.api.denied.add("n1")
        report = self.call([*base, "gdrive", "collect", "--changes"], expect=1)
        self.assertEqual(report["scan_completeness"], "partial")
        self.api.denied.clear()
        self.assertEqual(len(self.call([*base, "gdrive", "collect", "--changes"])["created_receipts"]), 1)

    def test_token_arguments_are_refused_before_any_drive_request(self) -> None:
        for argv in (
            ["gdrive", "collect", "--bucket", str(self.root / "bucket"), "--folder", "proj-f", "--token", "x"],
            ["inventory", "scan", "--bucket", str(self.root / "bucket"), "--platform", "gdrive", "--token", "x"],
        ):
            with self.subTest(argv=argv[:2]), contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as refused:
                    run(argv)
                self.assertNotEqual(refused.exception.code, 0)
        self.assertEqual(self.api.calls, [])


if __name__ == "__main__":
    unittest.main()
