"""Incremental Drive collection from the changes feed, against the synthetic Drive API."""

from __future__ import annotations

import http.client
import ssl
import urllib.error
import urllib.parse
from typing import Any

from fake_drive import FOLDER, meta
from test_gdrive_collect import HANDLING, CollectBase

from collector.connectors.gdrive import DriveClient
from collector.connectors.gdrive_collect import collect_gdrive_changes
from collector.cursors import CursorStore


class ChangesBase(CollectBase):
    def setUp(self) -> None:
        super().setUp()
        self.sleeps: list[float] = []
        self.client = DriveClient(
            token_provider=lambda: "synthetic-token",
            api_base="https://drive.example.test/drive/v3",
            opener=self.api.opener,
            retries=2,
            sleeper=self.sleeps.append,
        )

    def poll(self, **kw: Any) -> dict[str, Any]:
        params: dict[str, Any] = {"roots": ["proj-f"], "floor": HANDLING}
        params.update(kw)
        return collect_gdrive_changes(self.bucket, self.client, **params)

    def add_pdf(self, file_id: str, name: str, parent: str, data: bytes = b"synthetic body") -> None:
        self.api.put(meta(file_id, name, parents=[parent], size=str(len(data)), headRevisionId=f"rev-{file_id}"))
        self.api.contents[file_id] = data

    def new_calls(self, since: int) -> list[str]:
        return [urllib.parse.urlparse(url).path.rsplit("/drive/v3", 1)[-1] for _m, url in self.api.calls[since:]]


class ChangesFeedTests(ChangesBase):
    def test_populated_folder_moved_into_a_root_is_collected_without_child_changes(self) -> None:
        self.api.put(meta("away-f", "Moved Folder", mimeType=FOLDER, parents=["other-f"]))
        self.add_pdf("kid-1", "inside.pdf", "away-f")
        self.poll()
        self.api.put(meta("away-f", "Moved Folder", mimeType=FOLDER, parents=["sub-f"]))  # only the folder changes
        report = self.poll()
        self.assertEqual(len(report["created_receipts"]), 1)
        self.assertEqual(self.receipt("kid-1")["metadata"]["path"], "Projects/Alpha Plans/Moved Folder")

    def test_root_that_moves_into_a_shared_drive_follows_its_new_feed(self) -> None:
        self.poll()
        self.api.drives["0Adrive1"] = "Shared Plans"
        self.api.put(meta("proj-f", "Projects", mimeType=FOLDER, parents=["0Adrive1"], driveId="0Adrive1"))
        self.api.log.append({"changeType": "file", "fileId": "proj-f", "removed": True})  # what My Drive sees
        report = self.poll()
        self.assertEqual([(f["feed"], f["mode"]) for f in report["changes"]["feeds"]], [("0Adrive1", "full")])
        self.api.put(meta("late-1", "later.pdf", parents=["proj-f"], driveId="0Adrive1", size="3", headRevisionId="r"))
        self.api.contents["late-1"] = b"abc"
        later = self.poll()
        self.assertEqual(later["changes"]["feeds"][0]["mode"], "incremental")
        self.assertEqual(len(later["created_receipts"]), 1)

    def test_ancestry_deeper_than_the_limit_is_an_error_not_out_of_scope(self) -> None:
        from collector.connectors.gdrive import DriveError, PathResolver

        resolver = PathResolver(self.client, roots={"proj-f": "Projects"}, max_depth=1)
        self.api.put(meta("deep-f", "Deep", mimeType=FOLDER, parents=["sub-f"]))
        with self.assertRaises(DriveError):
            resolver.find_root(["deep-f"])
        self.assertEqual(resolver.find_root(["proj-f"]), ("proj-f", "Projects"))

    def test_new_file_under_an_approved_root_is_collected_with_a_receipt(self) -> None:
        first = self.poll()
        self.assertEqual(first["changes"]["feeds"][0]["mode"], "full")
        self.assertEqual(len(first["created_receipts"]), 3)
        self.add_pdf("new-1", "fresh.pdf", "sub-f")
        self.api.put(meta("elsewhere-2", "unrelated.pdf", parents=["other-f"], headRevisionId="r5"))
        report = self.poll()
        self.assertEqual(report["scan_completeness"], "complete")
        self.assertEqual(report["changes"]["feeds"][0]["mode"], "incremental")
        self.assertEqual(len(report["created_receipts"]), 1)
        self.assertEqual(report["changes"]["seen"], 2)
        self.assertEqual(report["changes"]["out_of_scope"], 1)
        receipt = self.receipt("new-1")
        self.assertEqual(receipt["metadata"]["path"], "Projects/Alpha Plans")
        self.assertEqual(self.bucket.read_blob(receipt["artifact"]), b"synthetic body")

    def test_idle_poll_is_one_call_and_no_listing(self) -> None:
        self.poll()
        mark = len(self.api.calls)
        report = self.poll()
        self.assertEqual(self.new_calls(mark), ["/changes"])
        self.assertEqual(report["changes"]["seen"], 0)
        self.assertEqual(report["created_receipts"], [])

    def test_expired_token_falls_back_to_a_full_listing_without_gaps_or_duplicates(self) -> None:
        self.poll()
        saved = CursorStore(self.bucket).load()
        (cursor,) = saved.values()
        self.api.bad_tokens.add(cursor.page_token or "")
        self.add_pdf("missed-1", "while-away.pdf", "proj-f")
        before = len(list(self.bucket.iter_receipts(connector="gdrive")))
        report = self.poll()
        feed = report["changes"]["feeds"][0]
        self.assertEqual((feed["mode"], feed["reason"]), ("full", "stale-token"))
        self.assertEqual(len(report["created_receipts"]), 1)  # only the missed file is new
        self.assertEqual(len(list(self.bucket.iter_receipts(connector="gdrive"))), before + 1)
        self.assertEqual(self.poll()["changes"]["feeds"][0]["mode"], "incremental")

    def test_rate_limit_is_retried_with_backoff(self) -> None:
        self.poll()
        self.add_pdf("new-1", "fresh.pdf", "proj-f")
        self.api.changes_failures = [429, 503]
        report = self.poll()
        self.assertEqual(report["scan_completeness"], "complete")
        self.assertEqual(len(report["created_receipts"]), 1)
        self.assertTrue(self.sleeps, "transient failures must be waited out before retrying")
        self.assertTrue(all(wait > 0 for wait in self.sleeps))
        self.assertEqual(self.sleeps, sorted(self.sleeps), "waits must not shrink while the server keeps failing")
        self.assertTrue(report["changes"]["feeds"][0]["cursor_saved"])
        self.assertEqual(self.poll()["created_receipts"], [])  # recovered without a duplicate or a gap

    def test_persistent_server_error_keeps_the_cursor_so_the_change_is_not_lost(self) -> None:
        self.poll()
        self.add_pdf("new-1", "fresh.pdf", "proj-f")
        self.api.changes_failures = [500, 500, 500]
        failed = self.poll()
        self.assertEqual(failed["scan_completeness"], "partial")
        self.assertFalse(failed["changes"]["feeds"][0]["cursor_saved"])
        recovered = self.poll()
        self.assertEqual(recovered["scan_completeness"], "complete")
        self.assertEqual(len(recovered["created_receipts"]), 1)

    def test_connection_reset_mid_poll_is_retried_without_losing_progress(self) -> None:
        self.poll()
        for n in range(3):  # enough changes for several /changes pages
            self.add_pdf(f"new-{n}", f"fresh-{n}.pdf", "proj-f")
        reset = ConnectionResetError(104, "Connection reset by peer")
        eof = urllib.error.URLError(ssl.SSLEOFError(8, "EOF occurred in violation of protocol"))
        self.api.transport_failures = [None, reset, eof]  # first page succeeds, then two drops
        report = self.poll()
        self.assertEqual(report["scan_completeness"], "complete")
        self.assertEqual(len(report["created_receipts"]), 3)
        self.assertEqual(self.sleeps, [1.0, 2.0])
        self.assertTrue(report["changes"]["feeds"][0]["cursor_saved"])
        self.assertEqual(self.poll()["created_receipts"], [])

    def test_remote_disconnect_during_a_download_is_retried(self) -> None:
        self.poll()
        self.add_pdf("new-1", "fresh.pdf", "proj-f")
        self.api.transport_failures = [None, http.client.RemoteDisconnected("closed without response")]
        report = self.poll()
        self.assertEqual(report["scan_completeness"], "complete")
        self.assertEqual(len(report["created_receipts"]), 1)
        self.assertEqual(self.sleeps, [1.0])

    def test_persistent_connection_drops_keep_the_cursor_and_report_partial(self) -> None:
        self.poll()
        self.add_pdf("new-1", "fresh.pdf", "proj-f")
        self.api.transport_failures = [ConnectionResetError(104, "reset")] * 3  # initial try plus two retries
        failed = self.poll()
        self.assertEqual(failed["scan_completeness"], "partial")
        self.assertFalse(failed["changes"]["feeds"][0]["cursor_saved"])
        self.assertEqual(self.sleeps, [1.0, 2.0])
        recovered = self.poll()
        self.assertEqual(recovered["scan_completeness"], "complete")
        self.assertEqual(len(recovered["created_receipts"]), 1)

    def test_permanent_client_errors_and_auth_failures_are_not_retried(self) -> None:
        from collector.config import ConfigError
        from collector.connectors.gdrive import DriveError

        self.api.denied.add("file-1")
        with self.assertRaises(DriveError):
            self.client.get_file("file-1")
        self.assertEqual(len(self.api.calls), 1)

        def refused() -> str:
            raise ConfigError("Google OAuth token refresh failed.")

        calls: list[int] = []
        client = DriveClient(
            token_provider=refused, opener=lambda *_: calls.append(1) or b"{}", retries=2, sleeper=self.sleeps.append
        )
        with self.assertRaises(DriveError):
            client.get_file("any-id")
        self.assertEqual((calls, self.sleeps), ([], []))

    def test_failed_download_keeps_the_cursor_so_the_change_is_retried(self) -> None:
        self.poll()
        self.add_pdf("new-1", "fresh.pdf", "proj-f")
        self.api.denied.add("new-1")
        failed = self.poll()
        self.assertEqual(failed["scan_completeness"], "partial")
        self.api.denied.clear()
        self.assertEqual(len(self.poll()["created_receipts"]), 1)

    def test_changed_root_set_lists_again(self) -> None:
        self.poll()
        report = self.poll(roots=["proj-f", "sub-f"])
        feed = report["changes"]["feeds"][0]
        self.assertEqual((feed["mode"], feed["reason"]), ("full", "roots-changed"))

    def test_shared_drive_root_uses_its_own_feed(self) -> None:
        self.api.drives["0Adrive1"] = "Shared Plans"
        self.api.put(meta("sd-f", "Specs", mimeType=FOLDER, parents=["0Adrive1"], driveId="0Adrive1"))
        first = self.poll(roots=["0Adrive1"])
        self.assertEqual(first["changes"]["feeds"][0]["feed"], "0Adrive1")
        self.api.put(
            meta("sd-1", "spec.pdf", parents=["sd-f"], driveId="0Adrive1", size="3", headRevisionId="rs1")
        )
        self.api.contents["sd-1"] = b"abc"
        report = self.poll(roots=["0Adrive1"])
        self.assertEqual(report["changes"]["feeds"][0]["mode"], "incremental")
        self.assertEqual(self.receipt("sd-1")["metadata"]["path"], "Shared Plans/Specs")

    def test_trashed_and_removed_files_are_not_collected(self) -> None:
        self.poll()
        self.api.put(meta("gone-1", "gone.pdf", parents=["proj-f"], trashed=True, headRevisionId="rg"))
        self.api.remove("file-1")
        report = self.poll()
        self.assertEqual(report["created_receipts"], [])
        self.assertEqual(report["scan_completeness"], "complete")
