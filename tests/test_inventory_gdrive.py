"""Drive inventory scans against a synthetic Drive v3 API (pages, shared drives, shortcuts, trash, moves, loss)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from typing import Any

from fake_drive import DOC, FOLDER, SHORTCUT, FakeDrive, meta

from collector.bucket import CollectorBucket
from collector.connectors.gdrive import DriveClient, DriveError, drive_revision
from collector.constants import INVENTORY_CURSOR_PREFIX
from collector.cursors import CursorStore
from collector.handling import HandlingFloor
from collector.inventory import InventoryError, get_item, list_items
from collector.inventory_scan import scan_gdrive, validate_gdrive_request

HANDLING = HandlingFloor("internal", False, ())
MD5 = "d41d8cd98f00b204e9800998ecf8427e"


class GdriveScanTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.bucket = CollectorBucket(Path(self._tmp.name) / "bucket")
        self.bucket.initialize()
        self.api = FakeDrive()
        self.client = DriveClient(
            token_provider=lambda: "synthetic-token",
            api_base="https://drive.example.test/drive/v3",
            opener=self.api.opener,
        )
        self.api.put(meta("root-f", "Projects", mimeType=FOLDER, parents=["rootid"]))
        self.api.put(meta("sub-f", "Alpha", mimeType=FOLDER, parents=["root-f"]))
        self.api.put(
            meta(
                "file-1",
                "plan.pdf",
                parents=["sub-f"],
                size="12",
                modifiedTime="2026-12-01T00:00:00Z",
                headRevisionId="rev1",
                md5Checksum=MD5,
            )
        )
        self.api.put(meta("file-2", "notes", mimeType=DOC, parents=["root-f"], version="7"))
        self.api.put(meta("shared-1", "theirs.pdf", ownedByMe=False, parents=["unreadable-folder"]))
        self.api.put(meta("file-3", "old.pdf", parents=["root-f"], trashed=True))
        self.api.put(
            meta(
                "sc-1",
                "link",
                mimeType=SHORTCUT,
                parents=["root-f"],
                shortcutDetails={"targetId": "file-1", "targetMimeType": "application/pdf"},
            )
        )
        self.api.denied.add("unreadable-folder")
        self.api.drives = {"drive-aaaa1": "Team Drive"}
        self.api.put(
            meta("td-folder", "Team Docs", mimeType=FOLDER, driveId="drive-aaaa1", parents=["drive-aaaa1"], owners=[])
        )
        self.api.put(meta("td-file", "charter.pdf", driveId="drive-aaaa1", parents=["td-folder"], owners=[]))
        # Drive reports the My Drive root as a folder without parents.
        self.api.files["rootid"] = meta("rootid", "My Drive", mimeType=FOLDER)

    def scan(self, **kw: Any) -> list[dict[str, Any]]:
        params: dict[str, Any] = {"collections": ["my-drive"], "floor": HANDLING, "profile": "alpha"}
        params.update(kw)
        return scan_gdrive(self.bucket, self.client, **params)

    def item(self, item_id: str) -> dict[str, Any]:
        found = get_item(self.bucket, "gdrive", item_id, include_cui=True)
        assert found is not None, item_id
        return found

    def test_my_drive_scan_paginates_and_records_location_revision_and_flags(self) -> None:
        (result,) = self.scan()
        self.assertEqual(result["scan_completeness"], "complete")
        self.assertGreater(self.api.calls.index(next(c for c in self.api.calls if "pageToken=2" in c[1])), 0)  # paged
        plan = self.item("file-1")
        self.assertEqual(plan["path"], "Projects/Alpha")
        self.assertEqual(plan["location"]["parents"], ["sub-f"])
        self.assertEqual((plan["name"], plan["mime"], plan["size"]), ("plan.pdf", "application/pdf", 12))
        self.assertEqual(plan["revision"], f"rev:rev1;md5:{MD5}")
        self.assertEqual(plan["owner"], "Owner One")
        self.assertEqual(plan["collection"], "my-drive")
        self.assertEqual(plan["web_url"], "https://drive.example.test/file/file-1")
        self.assertEqual(self.item("file-2")["revision"], "v7")  # native file: version, no export claim
        self.assertTrue(self.item("file-3")["trashed"])
        self.assertEqual(self.item("sc-1")["shortcut_target"], "file-1")
        self.assertEqual(self.item("file-1")["handling"], HANDLING.to_dict())
        self.assertNotIn("shared-1", {i["item_id"] for i in list_items(self.bucket, include_cui=True)["items"]})
        self.assertTrue({m for m, _ in self.api.calls} == {"GET"})

    def test_shared_with_me_keeps_item_when_parent_is_unreadable(self) -> None:
        (result,) = self.scan(collections=["shared-with-me"])
        self.assertEqual(result["scan_completeness"], "complete")
        shared = self.item("shared-1")
        self.assertEqual((shared["collection"], shared["path"]), ("shared-with-me", None))
        self.assertFalse(shared["location"]["path_complete"])
        self.assertEqual(shared["location"]["parents"], ["unreadable-folder"])

    def test_shared_drive_scan_names_the_drive_and_uses_drive_corpus(self) -> None:
        (result,) = self.scan(collections=["shared-drive"], drive_ids=["drive-aaaa1"])
        self.assertEqual(result["drive_id"], "drive-aaaa1")
        item = self.item("td-file")
        self.assertEqual(
            (item["collection"], item["container"], item["path"]),
            ("shared-drive", "drive-aaaa1", "Team Drive/Team Docs"),
        )
        self.assertEqual(item["location"]["drive_name"], "Team Drive")
        self.assertTrue(any("corpora=drive" in url for _, url in self.api.calls))

    def test_rename_and_move_keep_identity_and_incremental_updates_descendants(self) -> None:
        self.scan()
        token = CursorStore(self.bucket).load()
        self.assertTrue(any(c.connector == f"{INVENTORY_CURSOR_PREFIX}gdrive" and c.page_token for c in token.values()))
        before = self.item("file-1")
        calls_before = len(self.api.calls)
        self.api.put(meta("sub-f", "Beta", mimeType=FOLDER, parents=["root-f"]))  # folder rename
        self.api.put(meta("file-2", "notes", mimeType=DOC, parents=["sub-f"], version="8"))  # move
        (result,) = self.scan()
        self.assertEqual(result["scan_completeness"], "complete")
        self.assertTrue(any("/changes" in url for _, url in self.api.calls[calls_before:]))
        self.assertFalse(
            any("/files?" in url and "q=" in url for _, url in self.api.calls[calls_before:])
        )  # no relisting
        self.assertEqual(self.item("file-1")["path"], "Projects/Beta")  # descendant path refreshed, same id
        self.assertEqual(self.item("file-2")["path"], "Projects/Beta")
        self.assertEqual(self.item("file-1")["first_observed_at"], before["first_observed_at"])
        self.assertEqual(self.item("file-2")["revision"], "v8")

    def test_incremental_removal_and_access_loss_are_unobserved_not_deleted(self) -> None:
        self.scan()
        self.api.remove("file-1")
        self.api.put(
            meta("file-2", "notes", mimeType=DOC, parents=["root-f"], version="7", ownedByMe=False)
        )  # moved out of scope
        self.scan()
        self.assertEqual(self.item("file-1")["state"], "unobserved")
        self.assertEqual(self.item("file-2")["state"], "unobserved")
        self.assertEqual(self.item("sc-1")["state"], "observed")

    def test_full_rescan_marks_missing_unobserved_and_partial_scan_does_not(self) -> None:
        self.scan()
        del self.api.files["file-3"]
        self.api.fail_list_after = 4
        (partial,) = self.scan(full_rescan=True)
        self.assertEqual(partial["scan_completeness"], "partial")
        self.assertEqual(self.item("file-3")["state"], "observed")  # a failed listing proves nothing
        self.api.fail_list_after = None
        (full,) = self.scan(full_rescan=True)
        self.assertEqual(full["scan_completeness"], "complete")
        self.assertEqual(self.item("file-3")["state"], "unobserved")
        self.assertNotIn("deleted", self.item("file-3"))

    def test_expired_changes_token_falls_back_to_full_scan(self) -> None:
        self.scan()
        store = CursorStore(self.bucket)
        for cur in store.load().values():
            self.api.bad_tokens.add(cur.page_token or "")
        self.api.put(meta("file-9", "new.pdf", parents=["root-f"]))
        (result,) = self.scan()
        self.assertEqual(result["mode"], "full")
        self.assertEqual(self.item("file-9")["state"], "observed")

    def test_lost_shared_drive_access_makes_its_items_unobserved(self) -> None:
        self.scan(collections=["shared-drive"], drive_ids=["drive-aaaa1"])
        self.api.denied.add("drive-aaaa1")
        del self.api.drives["drive-aaaa1"]
        (result,) = self.scan(collections=["shared-drive"], drive_ids=["drive-aaaa1"])
        self.assertTrue(result["access_lost"])
        self.assertEqual(self.item("td-file")["state"], "unobserved")

    def test_profile_drive_allowlist_is_enforced_and_selects_drives(self) -> None:
        with self.assertRaises(InventoryError):
            validate_gdrive_request(["shared-drive"], ["drive-bbbb2"], allow_drives=["drive-aaaa1"])
        with self.assertRaises(InventoryError):
            validate_gdrive_request(["shared-drive"], [], allow_drives=None)
        with self.assertRaises(InventoryError):
            validate_gdrive_request(["shared-drive"], ["bad id!"], allow_drives=None)
        self.assertEqual(
            validate_gdrive_request(["shared-drive"], [], allow_drives=["drive-aaaa1"]),
            (["shared-drive"], ["drive-aaaa1"]),
        )
        # Allowlist wins even when nothing is allowed: fail closed.
        with self.assertRaises(InventoryError):
            validate_gdrive_request(["shared-drive"], [], allow_drives=[])

    def test_inventory_never_downloads_content(self) -> None:
        self.scan()
        self.assertFalse(any("alt=media" in url or "/export" in url for _, url in self.api.calls))

    def test_revision_rules_match_versions_module(self) -> None:
        self.assertEqual(drive_revision({"mimeType": "application/pdf", "headRevisionId": "r9"}), "rev:r9")
        self.assertIsNone(drive_revision({"mimeType": "application/pdf"}))
        self.assertIsNone(drive_revision({"mimeType": DOC}))

    def test_http_failure_status_is_exposed(self) -> None:
        with self.assertRaises(DriveError) as ctx:
            self.client.get_file("nope")
        self.assertEqual(ctx.exception.status, 404)


if __name__ == "__main__":
    unittest.main()
