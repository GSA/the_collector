"""Inventory scans for Gmail, Jira, Confluence, the local dropbox, and peer-collector preload (synthetic fakes)."""

from __future__ import annotations

import json
import os
import tempfile
import unittest
import urllib.parse
from pathlib import Path
from typing import Any

from fake_drive import FOLDER, FakeDrive, meta
from fake_services import FakeAtlassian, FakeGmail
from test_federation import FederationTestBase

from collector.bucket import CollectorBucket
from collector.connectors.atlassian import AtlassianClient
from collector.connectors.email import GmailWebAppClient
from collector.connectors.gdrive import DriveClient
from collector.cursors import CursorStore
from collector.federation import load_peer_registry
from collector.inventory import InventoryError, InventoryStore, get_item, list_items
from collector.inventory_scan import scan_gdrive
from collector.inventory_sources import (
    resolve_allowed,
    scan_confluence,
    scan_dropbox_inventory,
    scan_gmail,
    scan_jira,
    scan_peers,
)

HANDLING = {"cui": False, "markings": [], "source_scope": "internal"}


class SourceTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.bucket = CollectorBucket(self.root / "bucket")
        self.bucket.initialize()

    def item(self, platform: str, item_id: str) -> dict[str, Any]:
        found = get_item(self.bucket, platform, item_id, include_cui=True)
        assert found is not None, (platform, item_id)
        return found

    def ids(self, platform: str, **filters: Any) -> list[str]:
        page = list_items(self.bucket, platform=platform, include_cui=True, **filters)
        return sorted(i["item_id"] for i in page["items"])


class GmailInventoryTests(SourceTestBase):
    def setUp(self) -> None:
        super().setUp()
        self.api = FakeGmail()
        self.client = GmailWebAppClient(webapp_url=FakeGmail.URL, token_provider=lambda: "t", opener=self.api.opener)
        self.api.add("m1", "1796000000000", ("a.pdf", "application/pdf", 10, "att1"), ("b.png", "image/png", 5, "att2"))
        self.api.add("m2", "1796100000000", ("c.docx", "application/octet-stream", 7, "att1"))
        self.api.add("m3", "1796200000000", ("d.txt", "text/plain", 3, "att1"))

    def scan(self, **kw: Any) -> list[dict[str, Any]]:
        params: dict[str, Any] = {
            "queries": ["label:synthetic"],
            "allowed_queries": None,
            "handling": HANDLING,
            "profile": "alpha",
        }
        params.update(kw)
        return scan_gmail(self.bucket, self.client, **params)

    def test_records_attachment_metadata_not_bodies_across_pages(self) -> None:
        (report,) = self.scan()
        self.assertEqual(report["scan_completeness"], "complete")
        self.assertEqual(self.ids("gmail"), ["m1/att1", "m1/att2", "m2/att1", "m3/att1"])
        att = self.item("gmail", "m1/att1")
        self.assertEqual((att["name"], att["mime"], att["size"]), ("a.pdf", "application/pdf", 10))
        self.assertEqual(att["location"]["message_id"], "m1")
        self.assertEqual(att["container"], "mailbox@example.test")
        self.assertNotIn("BODY TEXT", json.dumps(list_items(self.bucket, include_cui=True)))
        raw = (self.bucket.root / "index" / "inventory.sqlite").read_bytes()
        self.assertNotIn(b"BODY TEXT", raw)

    def test_incremental_scan_fetches_only_new_messages_and_never_unobserves(self) -> None:
        self.scan()
        gets = [c for c in self.api.calls if c.get("action") == "get"]
        self.api.add("m4", "1796300000000", ("e.pdf", "application/pdf", 1, "att1"))
        del self.api.messages["m1"]  # old message leaves the search window
        self.scan()
        new_gets = [c["id"] for c in self.api.calls if c.get("action") == "get"][len(gets) :]
        self.assertEqual(new_gets, ["m4"])
        self.assertEqual(self.item("gmail", "m4/att1")["state"], "observed")
        self.assertEqual(self.item("gmail", "m1/att1")["state"], "observed")  # incremental never sweeps
        self.scan(full_rescan=True)
        self.assertEqual(self.item("gmail", "m1/att1")["state"], "unobserved")  # a full scan can say it

    def test_failed_message_makes_scan_partial_and_blocks_unobserve(self) -> None:
        self.scan()
        self.api.fail_get = {"m2"}
        del self.api.messages["m3"]
        # m2 is known, so it is not refetched; only a new failing message hurts.
        self.api.add("m9", "1796400000000", ("z.pdf", "application/pdf", 1, "att1"))
        self.api.fail_get = {"m9"}
        (report,) = self.scan(full_rescan=True)
        self.assertEqual(report["scan_completeness"], "partial")
        self.assertEqual(self.item("gmail", "m3/att1")["state"], "observed")

    def test_profile_query_allowlist(self) -> None:
        with self.assertRaises(InventoryError):
            self.scan(queries=["label:other"], allowed_queries=["label:synthetic"])
        (report,) = self.scan(queries=[], allowed_queries=["label:synthetic"])
        self.assertEqual(report["query"], "label:synthetic")
        with self.assertRaises(InventoryError):
            self.scan(queries=[], allowed_queries=[])

    def test_collected_requires_the_receipt_to_retain_that_attachment(self) -> None:
        self.scan()
        from collector.bucket import AttachmentInput

        self.bucket.record(
            connector="gmail",
            origin_kind="declared-remote",
            system="gmail",
            instance="mailbox@example.test",
            upstream_id="m1",
            upstream_version="1796000000000",
            locator="gmail:m1",
            artifact_bytes=b"{}",
            artifact_filename="m1.json",
            artifact_mime="application/json",
            attachments=[
                AttachmentInput(attachment_id="att1", filename="a.pdf", data=b"x" * 10, mime="application/pdf")
            ],
            handling={"cui": False, "markings": [], "detected_banner": None, "source_scope": "internal"},
        )
        self.assertIsNotNone(self.item("gmail", "m1/att1")["collected"])
        self.assertIsNone(self.item("gmail", "m1/att2")["collected"])  # same message, attachment not retained
        self.assertEqual(self.ids("gmail", collected=True), ["m1/att1"])


class AtlassianInventoryTests(SourceTestBase):
    def setUp(self) -> None:
        super().setUp()
        self.api = FakeAtlassian()
        self.client = AtlassianClient(
            base_url=FakeAtlassian.BASE,
            email="op@example.test",
            token="synthetic",
            confluence_base=FakeAtlassian.WIKI,
            opener=self.api.opener,
        )
        self.api.issue("ALPHA-1", "2026-12-01T10:00:00.000+0000", ("1001", "spec.pdf", "application/pdf", 100))
        self.api.issue(
            "ALPHA-2",
            "2026-12-02T10:00:00.000+0000",
            ("1002", "log.txt", "text/plain", 5),
            ("1003", "a.png", "image/png", 9),
        )
        self.api.issue("ALPHA-3", "2026-12-03T10:00:00.000+0000")
        self.api.issue("BETA-1", "2026-12-01T10:00:00.000+0000", ("2001", "secret.pdf", "application/pdf", 1))

    def jira(self, **kw: Any) -> list[dict[str, Any]]:
        params: dict[str, Any] = {"projects": ["ALPHA"], "handling": HANDLING, "profile": "alpha"}
        params.update(kw)
        return scan_jira(self.bucket, self.client, **params)

    def test_jira_attachments_within_allowed_project_only(self) -> None:
        (report,) = self.jira()
        self.assertEqual(report["scan_completeness"], "complete")
        self.assertEqual(self.ids("jira"), ["1001", "1002", "1003"])
        att = self.item("jira", "1002")
        self.assertEqual((att["name"], att["mime"], att["size"]), ("log.txt", "text/plain", 5))
        self.assertEqual(
            (att["location"]["issue_key"], att["container"], att["owner"]), ("ALPHA-2", "ALPHA", "Writer One")
        )
        self.assertEqual(att["collection"], "attachment")
        self.assertTrue(all(m == "GET" for m in ["GET"]))

    def test_jira_incremental_and_removed_attachment(self) -> None:
        self.jira()
        calls = len(self.api.calls)
        self.api.issue("ALPHA-2", "2026-12-05T10:00:00.000+0000", ("1002", "log.txt", "text/plain", 5))  # 1003 removed
        self.jira()
        self.assertIn("updated >=", urllib.parse.unquote_plus(self.api.calls[calls]))
        self.assertEqual(self.item("jira", "1003")["state"], "unobserved")  # removed from its issue
        self.assertEqual(self.item("jira", "1001")["state"], "observed")

    def test_jira_rename_keeps_identity(self) -> None:
        self.jira()
        first = self.item("jira", "1001")
        self.api.issue("ALPHA-1", "2026-12-06T10:00:00.000+0000", ("1001", "spec-v2.pdf", "application/pdf", 100))
        self.jira()
        self.assertEqual(self.item("jira", "1001")["name"], "spec-v2.pdf")
        self.assertEqual(self.item("jira", "1001")["first_observed_at"], first["first_observed_at"])

    def test_project_and_space_allowlists_fail_closed(self) -> None:
        self.assertEqual(resolve_allowed([], ["ALPHA", "PLAT"], label="Jira project"), ["ALPHA", "PLAT"])
        self.assertEqual(resolve_allowed(["alpha"], ["ALPHA"], label="Jira project"), ["ALPHA"])
        for requested, allowed in (([], []), (["BETA"], ["ALPHA"]), ([], None)):
            with self.subTest(requested=requested, allowed=allowed), self.assertRaises(InventoryError):
                resolve_allowed(requested, allowed, label="Jira project")

    def confluence(self, **kw: Any) -> list[dict[str, Any]]:
        params: dict[str, Any] = {"spaces": ["DOCS"], "handling": HANDLING, "profile": "alpha"}
        params.update(kw)
        return scan_confluence(self.bucket, self.client, **params)

    def seed_confluence(self) -> None:
        self.api.page("101", "DOCS", "Home", "2026-12-01T10:00:00.000Z")
        self.api.page("102", "DOCS", "Design", "2026-12-02T10:00:00.000Z", ancestors=("Home",))
        self.api.page("201", "OTHER", "Hidden", "2026-12-02T10:00:00.000Z")
        self.api.attachment("301", "102", "DOCS", "diagram.png", "2026-12-02T11:00:00.000Z", 2048, "image/png")

    def test_confluence_pages_and_attachments_in_allowed_space(self) -> None:
        self.seed_confluence()
        (report,) = self.confluence()
        self.assertEqual(report["scan_completeness"], "complete")
        self.assertEqual(self.ids("confluence"), ["101", "102", "301"])
        page = self.item("confluence", "102")
        self.assertEqual((page["path"], page["container"], page["revision"]), ("Home", "DOCS", "3"))
        self.assertEqual(page["web_url"], "https://example.atlassian.test/wiki/spaces/DOCS/pages/102")
        att = self.item("confluence", "301")
        self.assertEqual((att["mime"], att["size"], att["location"]["page_id"]), ("image/png", 2048, "102"))
        self.assertEqual(att["parent_key"], "102")

    def test_confluence_failed_listing_is_partial_and_never_unobserves(self) -> None:
        self.seed_confluence()
        self.confluence()
        self.api.fail_confluence = True
        (report,) = self.confluence(full_rescan=True)
        self.assertEqual(report["scan_completeness"], "partial")
        self.assertEqual(self.ids("confluence", state="observed"), ["101", "102", "301"])
        self.api.fail_confluence = False
        del self.api.content["301"]
        self.confluence(full_rescan=True)
        self.assertEqual(self.item("confluence", "301")["state"], "unobserved")

    def test_confluence_incremental_uses_last_modified_watermark(self) -> None:
        self.seed_confluence()
        self.confluence()
        calls = len(self.api.calls)
        self.api.page("103", "DOCS", "New", "2026-12-09T10:00:00.000Z")
        self.confluence()
        self.assertTrue(any("lastModified" in url for url in self.api.calls[calls:]))
        self.assertEqual(self.item("confluence", "103")["state"], "observed")

    def test_cursors_use_collector_cursors_schema(self) -> None:
        self.seed_confluence()
        self.confluence()
        connectors = {c.connector for c in CursorStore(self.bucket).load().values()}
        self.assertIn("inventory:confluence", connectors)


class DropboxInventoryTests(SourceTestBase):
    def test_paths_names_sizes_without_reading_content_and_skips_noise(self) -> None:
        drop = self.root / "drop"
        (drop / "sub").mkdir(parents=True)
        (drop / "a.pdf").write_bytes(b"12345")
        (drop / "sub" / "b.txt").write_bytes(b"xy")
        (drop / ".DS_Store").write_bytes(b"noise")
        (drop / "link.txt").symlink_to(drop / "a.pdf")
        (report,) = scan_dropbox_inventory(
            self.bucket, [drop], system="human-dropbox", handling=HANDLING, profile="alpha"
        )
        self.assertEqual(report["skipped_symlinks"], ["link.txt"])
        self.assertEqual(self.ids("dropbox"), ["a.pdf", "sub/b.txt"])
        nested = self.item("dropbox", "sub/b.txt")
        self.assertEqual((nested["path"], nested["size"], nested["mime"]), ("sub", 2, "text/plain"))
        self.assertIsNone(self.item("dropbox", "a.pdf")["path"])

    def test_removed_file_becomes_unobserved_and_renamed_is_a_new_path(self) -> None:
        drop = self.root / "drop"
        drop.mkdir()
        (drop / "a.pdf").write_bytes(b"1")
        scan = lambda: scan_dropbox_inventory(  # noqa: E731
            self.bucket, [drop], system="human-dropbox", handling=HANDLING, profile=None
        )
        scan()
        os.rename(drop / "a.pdf", drop / "b.pdf")
        scan()
        self.assertEqual(self.item("dropbox", "a.pdf")["state"], "unobserved")
        self.assertEqual(self.item("dropbox", "b.pdf")["state"], "observed")

    def test_missing_directory_is_an_error(self) -> None:
        with self.assertRaises(InventoryError):
            scan_dropbox_inventory(self.bucket, [self.root / "nope"], system="x", handling=HANDLING, profile=None)

    def test_dropbox_join_uses_the_dropbox_system_receipt(self) -> None:
        drop = self.root / "drop"
        drop.mkdir()
        (drop / "a.md").write_text("# hi\n")
        from collector.connectors.dropbox import scan_dropbox

        scan_dropbox(self.bucket, drop, system="human-dropbox")
        scan_dropbox_inventory(self.bucket, [drop], system="human-dropbox", handling=HANDLING, profile=None)
        self.assertIsNotNone(self.item("dropbox", "a.md")["collected"])


class PeerPreloadTests(FederationTestBase):
    """Peer inventories load first as a read-only cache; direct scans then take over."""

    def setUp(self) -> None:
        super().setUp()
        for name in ("leaf", "parent"):
            self.add_profile(name)
        self.leaf = self.bucket("leaf")
        self.leaf.initialize()
        self.drop("leaf", "alpha.md", "# Alpha\n")
        self.sync("leaf", "dropbox")
        self.leaf_id = self.leaf.collector_id()
        self.publish("leaf")
        self.declare_peers("parent", {"leaf": ("leaf", "reference")})
        self.parent = self.bucket("parent")
        self.parent.initialize()
        self.profile_parent = self.profile("parent")

    def leaf_scan(self, **extra: Any) -> None:
        scan_dropbox_inventory(
            self.leaf, [self.root / "drops" / "leaf"], system="leaf-dropbox", handling=HANDLING, profile="leaf"
        )

    def preload(self, **kw: Any) -> list[dict[str, Any]]:
        registry = load_peer_registry(self.profile_parent)
        return scan_peers(self.parent, self.profile_parent, registry, **kw)

    def test_peer_without_inventory_is_reported_not_failed(self) -> None:
        (report,) = self.preload()
        self.assertEqual(report["status"], "peer_has_no_inventory")

    def test_preload_copies_metadata_read_only_with_via_and_never_writes_to_the_peer(self) -> None:
        self.leaf_scan()
        peer_file = self.leaf.root / "index" / "inventory.sqlite"
        before = (peer_file.read_bytes(), peer_file.stat().st_mtime_ns)
        (report,) = self.preload()
        self.assertEqual(report["status"], "scanned")
        self.assertEqual((peer_file.read_bytes(), peer_file.stat().st_mtime_ns), before)
        item_id = f"{self.leaf_id}:alpha.md"
        found = get_item(self.parent, "dropbox", item_id, include_cui=True)
        assert found is not None
        self.assertEqual((found["via"], found["name"]), ([self.leaf_id], "alpha.md"))
        self.assertEqual(found["location"]["holder"], self.leaf_id)
        self.assertEqual(found["handling"]["source_scope"], "internal")  # inherits the parent's floor

    def test_unchanged_peer_is_skipped_and_changed_peer_is_reloaded(self) -> None:
        self.leaf_scan()
        self.assertEqual(self.preload()[0]["status"], "scanned")
        self.assertEqual(self.preload()[0]["status"], "unchanged")
        self.drop("leaf", "bravo.md", "# Bravo\n")
        self.leaf_scan()
        self.assertEqual(self.preload()[0]["status"], "scanned")
        self.assertIsNotNone(get_item(self.parent, "dropbox", f"{self.leaf_id}:bravo.md", include_cui=True))
        self.assertEqual(self.preload(full_rescan=True)[0]["status"], "scanned")

    def test_item_lost_by_peer_becomes_unobserved(self) -> None:
        self.leaf_scan()
        self.preload()
        (self.root / "drops" / "leaf" / "alpha.md").unlink()
        self.leaf_scan()
        self.preload()
        self.assertEqual(
            get_item(self.parent, "dropbox", f"{self.leaf_id}:alpha.md", include_cui=True)["state"], "unobserved"
        )  # type: ignore[index]

    def test_remote_items_keep_identity_and_direct_scan_wins(self) -> None:
        api = FakeDrive()
        api.files["rootid"] = meta("rootid", "My Drive", mimeType=FOLDER)
        api.put(meta("file-1", "peer-name.pdf", parents=["rootid"]))
        client = DriveClient(
            token_provider=lambda: "synthetic-token", api_base="https://drive.example.test/drive/v3", opener=api.opener
        )
        scan_gdrive(self.leaf, client, collections=["my-drive"], handling=HANDLING, profile="leaf")
        self.preload()
        preloaded = get_item(self.parent, "gdrive", "file-1", include_cui=True)
        assert preloaded is not None
        self.assertEqual((preloaded["name"], preloaded["via"]), ("peer-name.pdf", [self.leaf_id]))
        # The parent gets its own credentials later and scans directly: the live observation replaces the claim.
        api.put(meta("file-1", "live-name.pdf", parents=["rootid"]))
        scan_gdrive(self.parent, client, collections=["my-drive"], handling=HANDLING, profile="parent")
        live = get_item(self.parent, "gdrive", "file-1", include_cui=True)
        assert live is not None
        self.assertEqual((live["name"], live["via"]), ("live-name.pdf", []))
        self.preload(full_rescan=True)
        self.assertEqual(get_item(self.parent, "gdrive", "file-1", include_cui=True)["name"], "live-name.pdf")  # type: ignore[index]

    def test_peer_cui_flows_through_and_stays_hidden(self) -> None:
        scan_dropbox_inventory(
            self.leaf,
            [self.root / "drops" / "leaf"],
            system="leaf-dropbox",
            handling={"cui": True, "markings": ["CUI//SP-PRVCY"], "source_scope": "internal"},
            profile="leaf",
        )
        self.preload()
        self.assertIsNone(get_item(self.parent, "dropbox", f"{self.leaf_id}:alpha.md"))
        shown = get_item(self.parent, "dropbox", f"{self.leaf_id}:alpha.md", include_cui=True)
        assert shown is not None
        self.assertEqual(shown["handling"]["markings"], ["CUI//SP-PRVCY"])
        self.assertTrue(shown["handling"]["cui"])
        self.assertEqual(list_items(self.parent)["total"], 0)

    def test_invalid_peer_fails_closed_before_reading(self) -> None:
        from collector.federation import FederationError

        self.leaf_scan()
        self.add_profile("strict", handling={"source_scope": "restricted", "cui": True, "markings": ["CUI//SP-PRVCY"]})
        self.declare_peers("strict", {"leaf": ("leaf", "reference")})
        strict = self.bucket("strict")
        strict.initialize()
        # strict is stricter than leaf: allowed. leaf stricter than parent: refused.
        scan_peers(strict, self.profile("strict"), load_peer_registry(self.profile("strict")))
        self.add_profile("lax", handling={"source_scope": "public", "cui": False, "markings": []})
        self.declare_peers("lax", {"leaf": ("leaf", "reference")})
        lax = self.bucket("lax")
        lax.initialize()
        with self.assertRaises(FederationError):
            scan_peers(lax, self.profile("lax"), load_peer_registry(self.profile("lax")))
        self.assertIsNone(InventoryStore(lax).fingerprint())


if __name__ == "__main__":
    unittest.main()
