"""A Google Doc that exceeds Drive's export size limit is an explicit omission, never a hidden failure."""

from __future__ import annotations

import json
from typing import Any

from fake_drive import DOC, meta
from test_gdrive_changes import ChangesBase
from test_gdrive_collect import DOCX_MIME

BIG = "big-1"


class ExportLimitTests(ChangesBase):
    def put_big(self, version: str, *, exportable: bool = False) -> None:
        self.api.put(meta(BIG, "Huge Minutes", mimeType=DOC, parents=["proj-f"], version=version))
        if exportable:
            self.api.export_denied.discard(BIG)
            self.api.exports[(BIG, DOCX_MIME)] = f"PK-docx-v{version}".encode()
            self.api.exports[(BIG, "text/plain")] = f"minutes v{version}\n".encode()
        else:
            self.api.export_denied.add(BIG)

    def omission(self, report: dict[str, Any]) -> dict[str, Any]:
        (found,) = report["export_omissions"]
        return found

    def export_calls(self, since: int) -> int:
        return sum(1 for path in self.new_calls(since) if path == f"/files/{BIG}/export")

    def test_oversized_document_is_reported_and_neighbors_and_cursor_are_kept(self) -> None:
        self.put_big("4")
        report = self.poll()
        self.assertEqual(report["scan_completeness"], "complete")
        self.assertEqual(report["errors"], [])
        self.assertEqual(len(report["created_receipts"]), 3)  # the pdf, the doc and the sheet beside it
        self.assertNotIn(BIG, {r["origin"]["upstream_id"] for r in self.bucket.iter_receipts(connector="gdrive")})
        found = self.omission(report)
        self.assertEqual((found["file_id"], found["reason"], found["name"]), (BIG, "export-size-limit", "Huge Minutes"))
        self.assertEqual(found["upstream_version"], f"v4;export={DOCX_MIME}")
        self.assertTrue(report["changes"]["feeds"][0]["cursor_saved"])

    def test_idle_poll_after_an_omission_uses_changes_without_a_folder_walk(self) -> None:
        self.put_big("4")
        self.poll()
        mark = len(self.api.calls)
        report = self.poll()
        self.assertEqual(self.new_calls(mark), ["/changes"])
        self.assertEqual(report["export_omissions"], [])

    def test_known_omitted_version_is_listed_again_but_not_requested_again(self) -> None:
        self.put_big("4")
        self.poll()
        mark = len(self.api.calls)
        report = self.poll(full_rescan=True)
        self.assertEqual(self.export_calls(mark), 0)
        self.assertEqual(self.omission(report)["status"], "known")
        self.assertEqual(report["scan_completeness"], "complete")

    def test_retry_omitted_requests_the_same_version_again(self) -> None:
        self.put_big("4")
        self.poll()
        self.api.export_denied.clear()
        self.api.exports[(BIG, DOCX_MIME)] = b"PK-docx-v4"
        self.api.exports[(BIG, "text/plain")] = b"minutes\n"
        self.assertEqual(self.poll(full_rescan=True)["created_receipts"], [])
        report = self.poll(full_rescan=True, retry_omitted=True)
        self.assertEqual(report["export_omissions"], [])
        self.assertEqual(self.bucket.read_blob(self.receipt(BIG)["artifact"]), b"PK-docx-v4")

    def test_later_exportable_version_is_collected_and_the_omission_cleared(self) -> None:
        self.put_big("4")
        self.poll()
        self.put_big("5", exportable=True)
        report = self.poll()
        self.assertEqual(len(report["created_receipts"]), 1)
        self.assertEqual(report["export_omissions"], [])
        self.assertEqual(self.receipt(BIG)["origin"]["upstream_version"], f"v5;export={DOCX_MIME}")
        mark = len(self.api.calls)
        self.assertEqual(self.poll(full_rescan=True)["export_omissions"], [])
        self.assertEqual(self.export_calls(mark), 0)  # collected, so recognised by version

    def test_newer_oversized_version_keeps_prior_bytes_and_names_the_retained_receipt(self) -> None:
        self.put_big("4", exportable=True)
        self.poll()
        prior = self.receipt(BIG)
        self.put_big("5")
        report = self.poll()
        found = self.omission(report)
        self.assertEqual(found["retained_receipt_id"], prior["receipt_id"])
        self.assertEqual(self.receipt(BIG)["receipt_id"], prior["receipt_id"])
        self.assertEqual(self.bucket.read_blob(self.receipt(BIG)["artifact"]), b"PK-docx-v4")
        self.assertEqual(report["scan_completeness"], "complete")

    def test_omission_state_holds_no_content_and_is_private(self) -> None:
        self.put_big("4")
        self.poll()
        state = self.bucket.root / "state" / "gdrive-export-omissions.json"
        self.assertEqual(state.stat().st_mode & 0o777, 0o600)
        entry = json.loads(state.read_text())["files"][BIG]
        self.assertEqual(entry["upstream_version"], f"v4;export={DOCX_MIME}")
        self.assertNotIn("content", json.dumps(entry))

    def test_mixed_failures_still_hold_the_cursor_and_lose_no_change(self) -> None:
        self.poll()
        self.put_big("4")
        self.add_pdf("new-1", "fresh.pdf", "proj-f")
        self.api.denied.add("new-1")  # a real download failure beside the oversized document
        failed = self.poll()
        self.assertEqual(failed["scan_completeness"], "partial")
        self.assertFalse(failed["changes"]["feeds"][0]["cursor_saved"])
        self.assertEqual(self.omission(failed)["file_id"], BIG)
        self.api.denied.clear()
        mark = len(self.api.calls)
        recovered = self.poll()
        self.assertEqual(len(recovered["created_receipts"]), 1)
        self.assertEqual(recovered["scan_completeness"], "complete")
        self.assertEqual(self.export_calls(mark), 0)  # the omitted version is not requested again
        self.assertEqual(self.omission(recovered)["status"], "known")

    def test_other_export_refusals_stay_errors_and_hold_the_cursor(self) -> None:
        refusals = {
            "permission": (403, json.dumps({"error": {"errors": [{"reason": "forbidden"}]}})),
            "quota": (403, json.dumps({"error": {"errors": [{"reason": "userRateLimitExceeded"}]}})),
            "text-match": (403, "the words exportSizeLimitExceeded appear outside a reason field"),
            "wrong-status": (404, json.dumps({"error": {"errors": [{"reason": "exportSizeLimitExceeded"}]}})),
            "server": (500, "backend error"),
        }
        for label, refusal in refusals.items():
            with self.subTest(label):
                self.api.export_denied.discard(BIG)
                self.api.export_failures[BIG] = refusal
                self.api.put(meta(BIG, "Huge Minutes", mimeType=DOC, parents=["proj-f"], version=f"{len(label)}9"))
                report = self.poll()
                self.assertEqual(report["export_omissions"], [])
                self.assertEqual(report["scan_completeness"], "partial")
                self.assertFalse(report["changes"]["feeds"][0]["cursor_saved"])
                self.assertEqual(len(report["errors"]), 1)

    def test_plain_collect_reports_the_omission_too(self) -> None:
        self.put_big("4")
        report = self.collect()
        self.assertEqual(report["scan_completeness"], "complete")
        self.assertEqual(self.omission(report)["file_id"], BIG)

    def test_retry_omitted_works_in_an_idle_poll_by_file_id_without_a_folder_walk(self) -> None:
        self.put_big("4")
        self.poll()
        self.api.export_denied.clear()
        self.api.exports[(BIG, DOCX_MIME)] = b"PK-docx-v4"
        self.api.exports[(BIG, "text/plain")] = b"minutes\n"
        mark = len(self.api.calls)
        report = self.poll(retry_omitted=True)
        self.assertEqual(len(report["created_receipts"]), 1)
        self.assertEqual(report["export_omissions"], [])
        self.assertNotIn("/files", [p for p in self.new_calls(mark)])  # no listing, only by-ID reads

    def test_trashed_document_drops_its_omission(self) -> None:
        self.put_big("4")
        self.poll()
        self.api.put(meta(BIG, "Huge Minutes", mimeType=DOC, parents=["proj-f"], version="4", trashed=True))
        self.poll()
        self.assertEqual(self.poll()["export_omissions_outstanding"], 0)

    def test_cli_retry_omitted_reaches_an_idle_poll_and_collects_by_id(self) -> None:
        import contextlib
        import io
        import unittest.mock

        from collector.cli import run

        def cli(*extra: str) -> dict[str, Any]:
            argv = ["gdrive", "collect", "--changes", "--bucket", str(self.bucket.root), "--folder", "proj-f", *extra]
            out = io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(run(argv), 0)
            return json.loads(out.getvalue())

        with unittest.mock.patch("collector.cli._build_gdrive_client", return_value=self.client):
            self.put_big("4")
            cli()  # first poll lists once and records the omission
            self.api.export_denied.clear()
            self.api.exports[(BIG, DOCX_MIME)] = b"PK-docx-v4"
            self.api.exports[(BIG, "text/plain")] = b"minutes\n"
            mark = len(self.api.calls)
            idle = cli()
            self.assertEqual(idle["created_receipts"], [])  # without the flag the version is not requested again
            self.assertEqual(self.export_calls(mark), 0)
            mark = len(self.api.calls)
            retried = cli("--retry-omitted")
        self.assertEqual(len(retried["created_receipts"]), 1)
        self.assertEqual(retried["export_omissions_outstanding"], 0)
        self.assertEqual(self.bucket.read_blob(self.receipt(BIG)["artifact"]), b"PK-docx-v4")
        self.assertNotIn("/files", self.new_calls(mark))  # fetched by ID, no folder walk

    def test_long_structured_refusal_is_still_recognised(self) -> None:
        padded = {"error": {"code": 403, "message": "x" * 900, "errors": [{"reason": "exportSizeLimitExceeded"}]}}
        self.api.export_failures[BIG] = (403, json.dumps(padded, indent=2))
        self.api.put(meta(BIG, "Huge Minutes", mimeType=DOC, parents=["proj-f"], version="4"))
        report = self.poll()
        self.assertEqual(self.omission(report)["file_id"], BIG)
        self.assertEqual(report["scan_completeness"], "complete")

    def test_retry_drops_a_file_that_moved_out_of_every_approved_root(self) -> None:
        self.put_big("4")
        self.poll()
        self.api.put(meta(BIG, "Huge Minutes", mimeType=DOC, parents=["other-f"], version="4"))
        self.api.export_denied.clear()
        self.api.exports[(BIG, DOCX_MIME)] = b"PK-docx-v4"
        self.api.exports[(BIG, "text/plain")] = b"minutes\n"
        report = self.poll(retry_omitted=True)
        self.assertEqual(report["created_receipts"], [])
        self.assertEqual(report["export_omissions_outstanding"], 0)

    def test_retry_drops_a_removed_file_instead_of_failing(self) -> None:
        self.put_big("4")
        self.collect()
        self.api.remove(BIG)
        report = self.collect(retry_omitted=True)
        self.assertEqual(report["scan_completeness"], "complete")
        self.assertEqual(report["export_omissions_outstanding"], 0)

    def test_retry_keeps_the_omission_on_a_permission_failure(self) -> None:
        self.put_big("4")
        self.poll()
        self.api.denied.add(BIG)
        report = self.poll(retry_omitted=True)
        self.assertEqual(report["scan_completeness"], "partial")
        self.assertEqual(report["export_omissions_outstanding"], 1)

    def test_shared_with_me_omission_is_retried_by_id(self) -> None:
        from test_gdrive_shared_with_me import HOST, selector, shared

        sel = selector(("org-a", HOST))
        self.api.put(shared(BIG, "2026/01/02 09:00 EST - Transcript", version="4"))
        self.api.export_denied.add(BIG)
        self.assertEqual(self.omission(self.poll(shared_with_me=sel))["file_id"], BIG)
        self.api.export_denied.clear()
        self.api.exports[(BIG, DOCX_MIME)] = b"PK-docx-v4"
        self.api.exports[(BIG, "text/plain")] = b"transcript\n"
        mark = len(self.api.calls)
        report = self.poll(shared_with_me=sel, retry_omitted=True)
        self.assertEqual(len(report["created_receipts"]), 1)
        self.assertEqual(report["export_omissions_outstanding"], 0)
        self.assertNotIn("/files", self.new_calls(mark))
