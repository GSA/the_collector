"""Inventory store: identity, scans, unobserved handling, queries, receipt join, CUI audience, and file safety."""

from __future__ import annotations

import os
import sqlite3
import stat
import tempfile
import unittest
from pathlib import Path
from typing import Any

from collector.bucket import CollectorBucket
from collector.constants import INVENTORY_RELATIVE
from collector.inventory import (
    InventoryError,
    InventoryStore,
    get_item,
    list_items,
    make_item,
)

HANDLING = {"cui": False, "markings": [], "source_scope": "internal"}


def _item(item_id: str, name: str = "report.pdf", **overrides: Any) -> dict[str, Any]:
    params: dict[str, Any] = {
        "platform": "gdrive",
        "item_id": item_id,
        "instance": "https://drive.example.test",
        "name": name,
        "path": "Reports/2026",
        "location": {"parents": ["fold-1"]},
        "collection": "my-drive",
        "container": None,
        "mime": "application/pdf",
        "size": 10,
        "modified_time": "2026-12-01T10:00:00Z",
        "profile": "alpha",
        "join_system": "gdrive",
        "join_id": item_id,
        **HANDLING,
    }
    params.update(overrides)
    return make_item(**params)


class InventoryTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.bucket = CollectorBucket(self.root / "bucket")
        self.bucket.initialize()
        self.store = InventoryStore(self.bucket)

    def scan(
        self, items: list[dict[str, Any]], *, scope: str = "gdrive:user", mode: str = "full", sweep: bool = True
    ) -> str:
        with self.store.session("gdrive", scope, mode=mode, profile="alpha") as session:
            for item in items:
                session.upsert(item)
            if sweep:
                session.sweep()
        return session.scan_id


class StoreTests(InventoryTestBase):
    def test_rename_and_move_update_location_without_new_identity(self) -> None:
        self.scan([_item("f1", "old.pdf", path="A")])
        first = get_item(self.bucket, "gdrive", "f1", include_cui=True)
        self.scan([_item("f1", "new.pdf", path="B/C")])
        second = get_item(self.bucket, "gdrive", "f1", include_cui=True)
        assert first is not None and second is not None
        self.assertEqual(list_items(self.bucket, include_cui=True)["total"], 1)
        self.assertEqual((second["name"], second["path"]), ("new.pdf", "B/C"))
        self.assertEqual(first["first_observed_at"], second["first_observed_at"])

    def test_full_sweep_marks_missing_items_unobserved_never_deleted(self) -> None:
        self.scan([_item("f1"), _item("f2", "b.pdf")])
        self.scan([_item("f1")])
        gone = get_item(self.bucket, "gdrive", "f2", include_cui=True)
        assert gone is not None
        self.assertEqual(gone["state"], "unobserved")
        self.assertIsNotNone(gone["unobserved_at"])
        self.assertNotIn("deleted", gone)
        self.assertEqual(get_item(self.bucket, "gdrive", "f1", include_cui=True)["state"], "observed")  # type: ignore[index]
        # Seeing it again restores it without a new identity.
        self.scan([_item("f1"), _item("f2", "b.pdf")])
        back = get_item(self.bucket, "gdrive", "f2", include_cui=True)
        assert back is not None
        self.assertEqual((back["state"], back["unobserved_at"]), ("observed", None))

    def test_partial_scan_never_marks_unobserved(self) -> None:
        self.scan([_item("f1"), _item("f2", "b.pdf")])
        with self.store.session("gdrive", "gdrive:user", mode="full", profile="alpha") as session:
            session.upsert(_item("f1"))
            session.error("listing failed at page 2")
            session.sweep()
        self.assertEqual(get_item(self.bucket, "gdrive", "f2", include_cui=True)["state"], "observed")  # type: ignore[index]
        self.assertEqual(get_item(self.bucket, "gdrive", "f1", include_cui=True)["scan_completeness"], "partial")  # type: ignore[index]

    def test_sweep_is_scoped_and_incremental_scans_do_not_sweep(self) -> None:
        self.scan([_item("a")], scope="gdrive:user")
        self.scan([_item("b", "b.pdf")], scope="gdrive:drive:d1")
        self.scan([], scope="gdrive:user")
        self.assertEqual(get_item(self.bucket, "gdrive", "a", include_cui=True)["state"], "unobserved")  # type: ignore[index]
        self.assertEqual(get_item(self.bucket, "gdrive", "b", include_cui=True)["state"], "observed")  # type: ignore[index]
        self.scan([_item("a")], scope="gdrive:user")
        self.scan([], scope="gdrive:user", mode="incremental", sweep=True)
        self.assertEqual(get_item(self.bucket, "gdrive", "a", include_cui=True)["state"], "observed")  # type: ignore[index]

    def test_unobserve_by_id(self) -> None:
        self.scan([_item("a"), _item("b", "b.pdf")])
        with self.store.session("gdrive", "gdrive:user", mode="incremental", profile="alpha") as session:
            self.assertEqual(session.unobserve(["a", "missing"]), 1)
        self.assertEqual(get_item(self.bucket, "gdrive", "a", include_cui=True)["state"], "unobserved")  # type: ignore[index]
        self.assertEqual(get_item(self.bucket, "gdrive", "b", include_cui=True)["state"], "observed")  # type: ignore[index]

    def test_baseline_requires_a_complete_full_scan(self) -> None:
        self.assertFalse(self.store.has_baseline("gdrive:user"))
        self.scan([_item("a")], mode="incremental", sweep=False)
        self.assertFalse(self.store.has_baseline("gdrive:user"))
        self.scan([_item("a")])
        self.assertTrue(self.store.has_baseline("gdrive:user"))

    def test_rebuildable_deleting_file_loses_nothing_authoritative(self) -> None:
        self.scan([_item("a")])
        self.store.path.unlink()
        with self.assertRaises(InventoryError):
            list_items(self.bucket, include_cui=True)
        self.assertFalse(InventoryStore(self.bucket).has_baseline("gdrive:user"))
        self.scan([_item("a")])
        self.assertEqual(list_items(self.bucket, include_cui=True)["total"], 1)


class PeerPreloadTests(InventoryTestBase):
    def peer_scan(self, items: list[dict[str, Any]], peer: str = "coll-" + "a" * 24) -> None:
        with self.store.session("gdrive", f"collector:{peer}", mode="full", profile="alpha") as session:
            for item in items:
                session.upsert(item)
            session.sweep()

    def test_peer_preload_seeds_items_with_via_and_original_platform(self) -> None:
        self.peer_scan([_item("f1", via=["coll-" + "a" * 24])])
        item = get_item(self.bucket, "gdrive", "f1", include_cui=True)
        assert item is not None
        self.assertEqual((item["platform"], item["via"]), ("gdrive", ["coll-" + "a" * 24]))

    def test_direct_observation_wins_and_preload_never_overwrites_it(self) -> None:
        self.scan([_item("f1", "live-name.pdf")])
        self.peer_scan([_item("f1", "stale-name.pdf", via=["coll-" + "a" * 24])])
        item = get_item(self.bucket, "gdrive", "f1", include_cui=True)
        assert item is not None
        self.assertEqual((item["name"], item["via"]), ("live-name.pdf", []))

    def test_live_scan_takes_over_a_preloaded_item(self) -> None:
        self.peer_scan([_item("f1", "peer-name.pdf", via=["coll-" + "a" * 24])])
        self.scan([_item("f1", "live-name.pdf")], scope="gdrive:user")
        item = get_item(self.bucket, "gdrive", "f1", include_cui=True)
        assert item is not None
        self.assertEqual((item["name"], item["via"]), ("live-name.pdf", []))

    def test_peer_losing_an_item_does_not_unobserve_items_other_scopes_still_see(self) -> None:
        self.peer_scan([_item("f1", via=["coll-" + "a" * 24]), _item("f2", "b.pdf", via=["coll-" + "a" * 24])])
        self.scan([_item("f1")], scope="gdrive:user")
        self.peer_scan([])  # the peer no longer reports either item
        self.assertEqual(get_item(self.bucket, "gdrive", "f1", include_cui=True)["state"], "observed")  # type: ignore[index]
        self.assertEqual(get_item(self.bucket, "gdrive", "f2", include_cui=True)["state"], "unobserved")  # type: ignore[index]

    def test_same_item_through_two_peers_is_one_item(self) -> None:
        self.peer_scan([_item("f1", via=["coll-" + "a" * 24])], peer="coll-" + "a" * 24)
        self.peer_scan([_item("f1", via=["coll-" + "b" * 24])], peer="coll-" + "b" * 24)
        self.assertEqual(list_items(self.bucket, include_cui=True)["total"], 1)


class QueryTests(InventoryTestBase):
    def setUp(self) -> None:
        super().setUp()
        self.scan(
            [
                _item("f1", "Budget_2026.xlsx", mime="application/vnd.ms-excel", path="Finance"),
                _item("f2", "notes.txt", mime="text/plain", collection="shared-with-me", path="Shared/Team"),
                _item("f3", "Old Budget.pdf", trashed=True, path="Archive"),
                _item("f4", "secret.pdf", cui=True, markings=["CUI//SP-PRVCY"], source_scope="restricted"),
            ]
        )

    def ids(self, **filters: Any) -> list[str]:
        filters.setdefault("include_cui", True)
        return [i["item_id"] for i in list_items(self.bucket, **filters)["items"]]

    def test_filters_search_pagination_and_stable_order(self) -> None:
        self.assertEqual(sorted(self.ids()), ["f1", "f2", "f3", "f4"])
        self.assertEqual(self.ids(q="budget"), ["f1", "f3"])
        self.assertEqual(self.ids(q="team"), ["f2"])  # matches location path
        self.assertEqual(self.ids(q="f4"), ["f4"])  # matches durable id
        self.assertEqual(self.ids(collection="shared-with-me"), ["f2"])
        self.assertEqual(self.ids(trashed=True), ["f3"])
        self.assertEqual(self.ids(mime="text/plain"), ["f2"])
        self.assertEqual(self.ids(q="100%"), [])  # LIKE wildcards are escaped
        page1 = list_items(self.bucket, limit=3, offset=0, include_cui=True)
        page2 = list_items(self.bucket, limit=3, offset=3, include_cui=True)
        self.assertEqual((page1["total"], page1["next_offset"], page2["next_offset"]), (4, 3, None))
        self.assertEqual(len(page1["items"]) + len(page2["items"]), 4)
        self.assertEqual(len({i["item_id"] for i in page1["items"] + page2["items"]}), 4)

    def test_invalid_filters_are_rejected(self) -> None:
        for bad in ({"limit": 0}, {"limit": 100000}, {"offset": -1}, {"platform": "ftp"}, {"state": "deleted"}):
            with self.subTest(bad=bad), self.assertRaises(InventoryError):
                list_items(self.bucket, include_cui=True, **bad)

    def test_cui_items_are_hidden_without_authorized_audience_and_do_not_leak(self) -> None:
        self.assertEqual(sorted(self.ids(include_cui=False)), ["f1", "f2", "f3"])
        self.assertEqual(list_items(self.bucket, include_cui=False)["total"], 3)
        self.assertIsNone(get_item(self.bucket, "gdrive", "f4", include_cui=False))
        self.assertEqual(self.ids(q="secret", include_cui=False), [])
        item = get_item(self.bucket, "gdrive", "f4", include_cui=True)
        assert item is not None
        self.assertEqual(item["handling"], {"cui": True, "markings": ["CUI//SP-PRVCY"], "source_scope": "restricted"})

    def test_receipt_join_shows_receipt_id_and_receipt_cui_hides_item(self) -> None:
        stored = self.bucket.record(
            connector="gdrive",
            origin_kind="declared-remote",
            system="gdrive",
            instance="https://drive.google.com",
            upstream_id="f1",
            upstream_version="rev:r1;md5:" + "a" * 32,
            locator="https://drive.example.test/file/f1",
            artifact_bytes=b"CUI//SP-PRVCY\nbody\n",
            artifact_filename="Budget.txt",
            artifact_mime="text/plain",
            handling={
                "cui": True,
                "markings": ["CUI//SP-PRVCY"],
                "detected_banner": "CUI//SP-PRVCY",
                "source_scope": "restricted",
            },
        )
        rid = stored.receipt["receipt_id"]
        self.assertEqual(get_item(self.bucket, "gdrive", "f1", include_cui=True)["collected"], rid)  # type: ignore[index]
        self.assertIsNone(get_item(self.bucket, "gdrive", "f2", include_cui=True)["collected"])  # type: ignore[index]
        self.assertEqual(self.ids(collected=True), ["f1"])
        self.assertEqual(sorted(self.ids(collected=False)), ["f2", "f3", "f4"])
        # A CUI receipt makes the inventory item CUI even when the inventory scan did not know.
        self.assertNotIn("f1", self.ids(include_cui=False))
        self.assertTrue(get_item(self.bucket, "gdrive", "f1", include_cui=True)["handling"]["cui"])  # type: ignore[index]


class SafetyTests(InventoryTestBase):
    def test_file_is_private_and_lives_beside_the_catalog(self) -> None:
        self.scan([_item("a")])
        self.assertEqual(self.store.path, self.bucket.root / INVENTORY_RELATIVE)
        self.assertEqual(stat.S_IMODE(os.stat(self.store.path).st_mode), 0o600)
        con = sqlite3.connect(self.store.path)
        self.addCleanup(con.close)
        tables = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertTrue({"items", "scans", "meta"} <= tables)
        columns = {r[1] for r in con.execute("PRAGMA table_info(items)")}
        self.assertFalse({"content", "body", "data", "bytes"} & columns)  # metadata only

    def test_symlinked_inventory_path_is_refused(self) -> None:
        target = self.root / "elsewhere.sqlite"
        target.write_bytes(b"")
        self.store.path.parent.mkdir(parents=True, exist_ok=True)
        self.store.path.symlink_to(target)
        with self.assertRaises(Exception):  # noqa: B017 - BucketError or InventoryError, both are refusals
            self.scan([_item("a")])
        with self.assertRaises(Exception):  # noqa: B017
            list_items(self.bucket, include_cui=True)

    def test_inventory_is_excluded_from_backups(self) -> None:
        from collector.backup import _collect_snapshot_files

        self.scan([_item("a")])
        names = [rel for rel, _ in _collect_snapshot_files(self.bucket)]
        self.assertNotIn(INVENTORY_RELATIVE, names)


if __name__ == "__main__":
    unittest.main()
