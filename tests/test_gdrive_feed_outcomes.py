"""Feed outcomes that must hold however feed execution is organized (synthetic Drive only)."""

from __future__ import annotations

from fake_drive import meta
from test_gdrive_changes import ChangesBase

from collector.cursors import CursorStore


class FeedOutcomeTests(ChangesBase):
    def test_first_poll_reads_the_start_token_before_any_listing(self) -> None:
        self.poll()
        paths = self.new_calls(0)
        self.assertIn("/changes/startPageToken", paths)
        self.assertLess(paths.index("/changes/startPageToken"), paths.index("/files"))

    def test_tied_changes_to_one_file_collect_only_its_latest_state(self) -> None:
        self.poll()
        self.add_pdf("tie-1", "first.pdf", "proj-f", b"first body")
        self.add_pdf("tie-1", "second.pdf", "sub-f", b"second body")  # same page of the feed, same file
        report = self.poll()
        self.assertEqual(report["changes"]["seen"], 2)
        self.assertEqual(len(report["created_receipts"]), 1)
        receipt = self.receipt("tie-1")
        self.assertEqual(self.bucket.read_blob(receipt["artifact"]), b"second body")
        self.assertEqual(receipt["metadata"]["path"], "Projects/Alpha Plans")

    def test_lost_access_in_a_tied_pair_keeps_the_token_and_the_old_receipt(self) -> None:
        self.add_pdf("tie-2", "kept.pdf", "proj-f", b"kept body")
        self.poll()
        before = CursorStore(self.bucket).load()
        self.api.remove("tie-2")
        self.api.put(meta("tie-2", "kept.pdf", parents=["proj-f"], size="9", headRevisionId="rev-tie-2"))
        self.api.remove("tie-2")  # the last change wins: removed
        report = self.poll()
        self.assertEqual(report["created_receipts"], [])
        self.assertEqual(report["scan_completeness"], "complete")
        self.assertEqual(self.bucket.read_blob(self.receipt("tie-2")["artifact"]), b"kept body")
        self.assertNotEqual(CursorStore(self.bucket).load(), before)  # the feed advanced past the changes
