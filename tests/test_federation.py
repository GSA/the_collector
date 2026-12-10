"""Federation: manifest, peer registry, reference/mirror sync, provenance chain, locate/resolve, and safety."""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from typing import Any

from schema_check import schema_errors

from collector.bucket import BucketError, CollectorBucket, RenditionInput, validate_receipt
from collector.changes import list_changes
from collector.cli import run
from collector.constants import MANIFEST_SCHEMA
from collector.federation import (
    FederationError,
    load_peer_registry,
    parse_peer_registry,
    publish_manifest,
    sync_peers,
    validate_manifest,
)
from collector.instance import resolve_profile

SCHEMAS = Path(__file__).resolve().parent.parent / "schemas"
RECEIPT_SCHEMA = json.loads((SCHEMAS / "collector-receipt-v1.schema.json").read_text(encoding="utf-8"))
MANIFEST_SCHEMA_DOC = json.loads((SCHEMAS / "collector-manifest-v1.schema.json").read_text(encoding="utf-8"))

HANDLING = {"source_scope": "internal", "cui": False, "markings": []}


def _profile(
    name: str, *, audience: str = "synthetic-audience", handling: dict[str, Any] | None = None
) -> dict[str, Any]:
    return {
        "audience": audience,
        "handling": handling or HANDLING,
        "bucket": f".local/bucket/{name}",
        "state_dir": f".local/state/{name}",
        "outbox_dir": f".local/outbox/{name}",
        "dropbox": {"paths": [f"drops/{name}"], "system": f"{name}-dropbox"},
    }


class FederationTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.profiles: dict[str, dict[str, Any]] = {}

    def add_profile(self, name: str, **kwargs: Any) -> None:
        self.profiles[name] = _profile(name, **kwargs)
        (self.root / "drops" / name).mkdir(parents=True, exist_ok=True)
        self.write_profiles()

    def write_profiles(self) -> None:
        cfg = self.root / "config" / "profiles.local.json"
        cfg.parent.mkdir(parents=True, exist_ok=True)
        cfg.write_text(json.dumps({"schema": "collector.profiles/v1", "profiles": self.profiles}), encoding="utf-8")
        cfg.chmod(0o600)

    def drop(self, name: str, filename: str, text: str) -> None:
        (self.root / "drops" / name / filename).write_text(text, encoding="utf-8")

    def profile(self, name: str) -> Any:
        return resolve_profile(name, instance_root=self.root)

    def bucket(self, name: str) -> CollectorBucket:
        return CollectorBucket(self.profile(name).bucket_dir)

    def declare_peers(
        self, name: str, peers: dict[str, tuple[str, str]], **extra: Any
    ) -> None:
        """peers: peer name -> (profile name of the peer, mode)."""
        doc: dict[str, Any] = {"schema": "collector.peers/v1", "peers": {}, **extra}
        for peer_name, (peer_profile, mode) in peers.items():
            doc["peers"][peer_name] = {
                "collector_id": self.bucket(peer_profile).collector_id(),
                "locator": f".local/bucket/{peer_profile}",
                "mode": mode,
            }
        path = self.root / "config" / f"peers.{name}.local.json"
        path.write_text(json.dumps(doc), encoding="utf-8")
        path.chmod(0o600)

    def cli(self, *argv: str, expect: int = 0) -> Any:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = run(["--root", str(self.root), *argv])
        self.assertEqual(rc, expect, err.getvalue())
        if expect != 0:
            return err.getvalue()
        return json.loads(out.getvalue()) if out.getvalue().strip().startswith(("{", "[")) else out.getvalue()

    def sync(self, name: str, *connectors: str) -> Any:
        extra = [arg for c in connectors for arg in ("--connector", c)]
        return self.cli("sync", "--profile", name, *extra)

    def publish(self, name: str) -> Any:
        return publish_manifest(self.bucket(name), self.profile(name), load_peer_registry(self.profile(name)))


class ThreeLevelFederationTests(FederationTestBase):
    """leaf-a, leaf-b -> product-a (reference) -> program-x (reference)."""

    def build_tree(self, product_mode: str = "reference", program_mode: str = "reference") -> None:
        for name in ("leaf-a", "leaf-b", "product-a", "program-x"):
            self.add_profile(name)
        self.drop("leaf-a", "alpha.md", "# Alpha\nOnly leaf-a has this.\n")
        self.drop("leaf-b", "bravo.md", "# Bravo\nOnly leaf-b has this.\n")
        self.sync("leaf-a", "dropbox")
        self.sync("leaf-b", "dropbox")
        self.declare_peers("product-a", {"leaf-a": ("leaf-a", product_mode), "leaf-b": ("leaf-b", product_mode)})
        self.sync("product-a", "collector")
        self.declare_peers("program-x", {"product-a": ("product-a", program_mode)})
        self.sync("program-x", "collector")

    def test_locate_and_resolve_item_collected_only_by_leaf_b(self) -> None:
        self.build_tree()
        leaf_b_id = self.bucket("leaf-b").collector_id()

        all_hits = self.cli("locate", "--profile", "program-x", "bravo.md")
        # One reference per holder: program-x, product-a, and the retaining leaf-b (listed first).
        self.assertEqual(
            [(h["collector_id"], h["retained"]) for h in all_hits],
            [
                (leaf_b_id, True),
                *sorted(
                    [
                        (self.bucket("program-x").collector_id(), False),
                        (self.bucket("product-a").collector_id(), False),
                    ]
                ),
            ],
        )
        self.assertEqual(len({h["item_key"] for h in all_hits}), 1)
        hit = next(h for h in all_hits if h["collector_id"] == self.bucket("program-x").collector_id())
        self.assertFalse(hit["retained"])
        self.assertEqual(hit["origin"]["connector"], "human-dropbox")
        self.assertEqual(hit["origin"]["upstream_id"], "bravo.md")
        self.assertEqual([h["collector_id"] for h in hit["via"]][-1], leaf_b_id)

        resolved = self.cli("resolve", "--profile", "program-x", hit["receipt_id"])
        self.assertEqual(resolved["collector_id"], leaf_b_id)
        leaf_receipt = self.bucket("leaf-b").iter_receipts()[0]
        self.assertEqual(resolved["receipt"], leaf_receipt)
        blob = Path(resolved["blob_path"])
        self.assertTrue(blob.is_file())
        self.assertEqual(blob.read_bytes(), b"# Bravo\nOnly leaf-b has this.\n")
        self.assertTrue(str(blob).startswith(str(self.profile("leaf-b").bucket_dir)))
        self.assertEqual([h["collector_id"] for h in resolved["hops"]], [
            self.bucket("program-x").collector_id(),
            self.bucket("product-a").collector_id(),
        ])

    def test_reference_receipts_have_via_chain_original_origin_and_no_blob_copy(self) -> None:
        self.build_tree()
        program = self.bucket("program-x")
        receipts = program.iter_receipts()
        self.assertEqual(len(receipts), 2)
        self.assertEqual(list((program.root / "blobs" / "sha256").glob("*/*")), [])
        by_id = {r["origin"]["upstream_id"]: r for r in receipts}
        bravo = by_id["bravo.md"]
        self.assertEqual(bravo["origin"]["connector"], "collector")
        self.assertEqual(bravo["origin"]["system"], "leaf-b-dropbox")
        self.assertEqual(bravo["origin"]["kind"], "local-path")
        self.assertIsNone(bravo["origin"]["upstream_version"])
        self.assertEqual(bravo["federation"], {"mode": "reference", "origin_connector": "human-dropbox"})
        product_id = self.bucket("product-a").collector_id()
        leaf_b_id = self.bucket("leaf-b").collector_id()
        self.assertEqual([h["collector_id"] for h in bravo["via"]], [product_id, leaf_b_id])
        product_receipt = next(
            r for r in self.bucket("product-a").iter_receipts() if r["origin"]["upstream_id"] == "bravo.md"
        )
        leaf_receipt = self.bucket("leaf-b").iter_receipts()[0]
        self.assertEqual(bravo["via"][0]["receipt_id"], product_receipt["receipt_id"])
        self.assertEqual(bravo["via"][1]["receipt_id"], leaf_receipt["receipt_id"])
        self.assertEqual(bravo["artifact"]["sha256"], leaf_receipt["artifact"]["sha256"])
        self.assertIs(bravo["artifact"]["retained"], False)
        self.assertEqual(errors_for(bravo, RECEIPT_SCHEMA), [])
        # Receipts survive a validate round trip and stay verifiable.
        validate_receipt(bravo)
        self.assertEqual(program.verify()["blob_refs_verified"], 0)

    def test_receipt_schema_validates_retained_and_reference_receipts(self) -> None:
        self.build_tree()
        for name in ("leaf-a", "product-a", "program-x"):
            for receipt in self.bucket(name).iter_receipts():
                self.assertEqual(errors_for(receipt, RECEIPT_SCHEMA), [], (name, receipt["receipt_id"]))
        # A retained receipt must not claim federation fields, and vice versa.
        retained = self.bucket("leaf-a").iter_receipts()[0]
        forged = {**retained, "via": [{"collector_id": "x", "receipt_id": "y"}]}
        self.assertNotEqual(errors_for(forged, RECEIPT_SCHEMA), [])
        reference = self.bucket("program-x").iter_receipts()[0]
        no_via = {k: v for k, v in reference.items() if k != "via"}
        self.assertNotEqual(errors_for(no_via, RECEIPT_SCHEMA), [])

    def test_manifest_validates_against_schema_and_matches_cli(self) -> None:
        self.build_tree()
        doc = self.cli("manifest", "--profile", "product-a", "--json")
        self.assertEqual(errors_for(doc, MANIFEST_SCHEMA_DOC), [])
        validate_manifest(doc)
        self.assertEqual(doc["schema"], MANIFEST_SCHEMA)
        self.assertEqual(doc["collector_id"], self.bucket("product-a").collector_id())
        self.assertEqual(doc["bucket"]["receipts"], 2)
        self.assertEqual(doc["bucket"]["reference_receipts"], 2)
        self.assertEqual(doc["bucket"]["blobs"], 0)
        self.assertEqual(doc["change_feed"]["latest_seq"], 2)
        self.assertEqual(sorted(p["name"] for p in doc["peers"]), ["leaf-a", "leaf-b"])
        self.assertEqual(doc["federation"]["depth"], 1)
        self.assertEqual(
            sorted(doc["federation"]["reachable_collector_ids"]),
            sorted([self.bucket("leaf-a").collector_id(), self.bucket("leaf-b").collector_id()]),
        )
        self.assertEqual(sorted(doc["scope"]["systems"]), ["leaf-a-dropbox", "leaf-b-dropbox"])
        program = self.cli("manifest", "--profile", "program-x", "--json")
        self.assertEqual(program["federation"]["depth"], 2)
        # No credentials, no blob bytes: only identity, scope, stats and peers.
        self.assertNotIn("Only leaf-b", json.dumps(program))
        # Leaf manifests list no peers.
        self.assertEqual(self.cli("manifest", "--profile", "leaf-a", "--json")["peers"], [])

    def test_resync_unchanged_peers_is_idempotent(self) -> None:
        self.build_tree()
        before = {n: self.bucket(n).iter_receipts() for n in ("product-a", "program-x")}
        feed_before = {n: self.bucket(n).changes_path.read_bytes() for n in ("product-a", "program-x")}
        self.sync("product-a", "collector")
        again = self.sync("program-x", "collector")
        self.assertEqual(again["collector"][0]["created_receipts"], [])
        for name in ("product-a", "program-x"):
            self.assertEqual(self.bucket(name).iter_receipts(), before[name])
            self.assertEqual(self.bucket(name).changes_path.read_bytes(), feed_before[name])

    def test_resync_after_cursor_reset_does_not_duplicate_feed_events(self) -> None:
        self.build_tree()
        feed_before = self.bucket("program-x").changes_path.read_bytes()
        (self.profile("program-x").bucket_dir / "state" / "cursors.json").unlink()
        self.sync("program-x", "collector")
        self.assertEqual(self.bucket("program-x").changes_path.read_bytes(), feed_before)

    def test_new_leaf_version_propagates_with_via_chain_and_previous_receipt(self) -> None:
        self.build_tree()
        self.drop("leaf-b", "bravo.md", "# Bravo\nRevised content from leaf-b.\n")
        self.sync("leaf-b", "dropbox")
        self.sync("product-a", "collector")
        self.sync("program-x", "collector")

        leaf_b = self.bucket("leaf-b")
        leaf_receipts = [r for r in leaf_b.iter_receipts() if r["origin"]["upstream_id"] == "bravo.md"]
        self.assertEqual(len(leaf_receipts), 2)
        leaf_new = leaf_receipts[-1]["receipt_id"]
        leaf_prev = leaf_receipts[0]["receipt_id"]

        for level, name in enumerate(("product-a", "program-x"), start=1):
            bucket = self.bucket(name)
            changes = [ev for ev in list_changes(bucket) if ev["origin"]["upstream_id"] == "bravo.md"]
            self.assertEqual(len(changes), 2, name)
            self.assertIsNone(changes[0]["previous_receipt_id"])
            self.assertEqual(changes[1]["previous_receipt_id"], changes[0]["receipt_id"])
            self.assertEqual(changes[1]["classification"], "material")
            newest = bucket.get_receipt(changes[1]["receipt_id"])
            self.assertEqual(len(newest["via"]), level)
            self.assertEqual(newest["via"][-1], {"collector_id": leaf_b.collector_id(), "receipt_id": leaf_new})
            older = bucket.get_receipt(changes[0]["receipt_id"])
            self.assertEqual(older["via"][-1]["receipt_id"], leaf_prev)
            index = bucket.get_upstream_index(changes[1]["upstream_key"])
            self.assertEqual(index["latest_receipt_id"], newest["receipt_id"])
        latest_id = self.bucket("program-x").iter_receipts(latest_only=True)[-1]["receipt_id"]
        resolved = self.cli("resolve", "--profile", "program-x", latest_id)
        self.assertTrue(resolved["receipt"]["artifact"]["sha256"])

    def test_reverted_upstream_content_updates_latest_receipt(self) -> None:
        for name in ("leaf", "parent"):
            self.add_profile(name)
        for text in ("# Doc\nfirst\n", "# Doc\nsecond\n", "# Doc\nfirst\n"):
            self.drop("leaf", "doc.md", text)
            self.sync("leaf", "dropbox")
            self.declare_peers("parent", {"leaf": ("leaf", "reference")})
            self.sync("parent", "collector")
        parent = self.bucket("parent")
        events = [ev for ev in list_changes(parent) if ev["origin"]["upstream_id"] == "doc.md"]
        self.assertEqual(len(events), 3)
        latest = parent.iter_receipts(latest_only=True)[0]
        self.assertEqual(latest["receipt_id"], events[2]["receipt_id"])
        self.assertEqual(events[2]["receipt_id"], events[0]["receipt_id"])
        self.assertEqual(events[2]["previous_receipt_id"], events[1]["receipt_id"])
        leaf_latest = self.bucket("leaf").iter_receipts(latest_only=True)[0]
        self.assertEqual(latest["via"][-1]["receipt_id"], leaf_latest["receipt_id"])

    def test_dedupe_same_item_arriving_through_two_peers(self) -> None:
        for name in ("leaf-a", "mid-1", "mid-2", "top"):
            self.add_profile(name)
        self.drop("leaf-a", "shared.md", "# Shared\n")
        self.sync("leaf-a", "dropbox")
        self.declare_peers("mid-1", {"leaf": ("leaf-a", "reference")})
        self.declare_peers("mid-2", {"leaf": ("leaf-a", "reference")})
        self.sync("mid-1", "collector")
        self.sync("mid-2", "collector")
        self.declare_peers("top", {"one": ("mid-1", "reference"), "two": ("mid-2", "reference")})
        res = self.sync("top", "collector")
        top = self.bucket("top")
        self.assertEqual(len(top.iter_receipts()), 1)
        self.assertEqual(len(top.iter_receipts(latest_only=True)), 1)
        self.assertEqual(sum(len(p["created_receipts"]) for p in res["collector"]), 1)
        holders = {h["collector_id"] for h in self.cli("locate", "--profile", "top", "shared.md")}
        self.assertIn(self.bucket("leaf-a").collector_id(), holders)
        self.assertEqual(len({h["item_key"] for h in self.cli("locate", "--profile", "top", "shared.md")}), 1)

    def test_mirror_mode_copies_bytes_and_keeps_receipt_valid(self) -> None:
        self.build_tree(product_mode="mirror", program_mode="reference")
        product = self.bucket("product-a")
        receipts = product.iter_receipts()
        self.assertEqual(len(receipts), 2)
        for receipt in receipts:
            self.assertEqual(receipt["federation"]["mode"], "mirror")
            self.assertNotIn("retained", receipt["artifact"])
            self.assertEqual(errors_for(receipt, RECEIPT_SCHEMA), [])
            leaf_bucket = self.bucket("leaf-b" if "bravo" in receipt["origin"]["upstream_id"] else "leaf-a")
            leaf = leaf_bucket.iter_receipts()[0]
            self.assertEqual(product.read_blob(receipt["artifact"]), leaf_bucket.read_blob(leaf["artifact"]))
        self.assertEqual(product.verify()["blob_refs_verified"], 2)
        # Mirrors retain bytes, so resolving stops at the mirror itself.
        top_hit = next(
            h
            for h in self.cli("locate", "--profile", "program-x", "bravo.md")
            if h["collector_id"] == self.bucket("program-x").collector_id()
        )
        resolved = self.cli("resolve", "--profile", "program-x", top_hit["receipt_id"])
        self.assertEqual(resolved["collector_id"], product.collector_id())

    def test_mirror_rejects_tampered_peer_blob(self) -> None:
        for name in ("leaf-a", "product-a"):
            self.add_profile(name)
        self.drop("leaf-a", "alpha.md", "# Alpha\n")
        self.sync("leaf-a", "dropbox")
        leaf = self.bucket("leaf-a")
        blob = leaf.root / leaf.iter_receipts()[0]["artifact"]["blob_path"]
        blob.write_bytes(b"# Tampered\n")
        self.declare_peers("product-a", {"leaf": ("leaf-a", "mirror")})
        result = self.sync("product-a", "collector")
        self.assertEqual(result["collector"][0]["created_receipts"], [])
        self.assertEqual(len(result["collector"][0]["errors"]), 1)
        self.assertIn("Integrity mismatch", result["collector"][0]["errors"][0]["error"])
        self.assertEqual(self.bucket("product-a").iter_receipts(), [])
        self.assertEqual(list((self.profile("product-a").bucket_dir / "blobs" / "sha256").glob("*/*")), [])

    def test_mirror_of_reference_only_peer_is_refused(self) -> None:
        self.build_tree()
        self.declare_peers("program-x", {"product-a": ("product-a", "mirror")})
        res = self.sync("program-x", "collector")
        self.assertEqual(res["collector"][0]["errors"], [])  # cursor already past existing events
        self.drop("leaf-a", "later.md", "# Later\n")
        self.sync("leaf-a", "dropbox")
        self.sync("product-a", "collector")
        res = self.sync("program-x", "collector")
        self.assertEqual(len(res["collector"][0]["errors"]), 1)
        self.assertIn("holds only a reference", res["collector"][0]["errors"][0]["error"])


def errors_for(doc: Any, schema: dict[str, Any]) -> list[str]:
    return schema_errors(doc, schema)


class FederationSafetyTests(FederationTestBase):
    def test_peer_cycle_is_rejected_by_validate_and_sync(self) -> None:
        for name in ("one", "two"):
            self.add_profile(name)
        self.drop("one", "a.md", "# A\n")
        self.sync("one", "dropbox")
        self.sync("two", "dropbox")
        self.declare_peers("one", {"two": ("two", "reference")})
        self.sync("one", "collector")  # one -> two is fine until two federates from one
        self.declare_peers("two", {"one": ("one", "reference")})
        message = self.cli("peers", "validate", "--profile", "two", expect=1)
        self.assertIn("cycle", message)
        message = self.cli("sync", "--profile", "two", "--connector", "collector", expect=1)
        self.assertIn("cycle", message)
        self.assertEqual(self.bucket("two").iter_receipts(), [])

    def test_self_peer_is_rejected(self) -> None:
        self.add_profile("solo")
        self.declare_peers("solo", {"me": ("solo", "reference")})
        self.assertIn("itself", self.cli("peers", "validate", "--profile", "solo", expect=1))

    def test_handling_downgrade_is_rejected(self) -> None:
        self.add_profile("leaf", handling={"source_scope": "restricted", "cui": True, "markings": ["CUI"]})
        self.add_profile("parent", handling=HANDLING)
        self.sync("leaf", "dropbox")
        self.declare_peers("parent", {"leaf": ("leaf", "reference")})
        for argv in (("peers", "validate"), ("sync", "--connector", "collector")):
            message = self.cli(*argv, "--profile", "parent", expect=1)
            self.assertIn("exceeds", message)
        self.assertEqual(self.bucket("parent").iter_receipts(), [])

    def test_stricter_parent_floor_is_accepted_and_applied_to_items(self) -> None:
        self.add_profile("leaf", handling=HANDLING)
        self.add_profile("parent", handling={"source_scope": "restricted", "cui": True, "markings": ["CUI"]})
        self.drop("leaf", "doc.md", "# Doc\n")
        self.sync("leaf", "dropbox")
        self.declare_peers("parent", {"leaf": ("leaf", "reference")})
        self.sync("parent", "collector")
        handling = self.bucket("parent").iter_receipts()[0]["handling"]
        self.assertTrue(handling["cui"])
        self.assertEqual(handling["source_scope"], "restricted")
        self.assertIn("CUI", handling["markings"])

    def test_audience_mismatch_is_rejected_unless_accepted(self) -> None:
        self.add_profile("leaf", audience="other-audience")
        self.add_profile("parent", audience="synthetic-audience")
        self.sync("leaf", "dropbox")
        self.declare_peers("parent", {"leaf": ("leaf", "reference")})
        self.assertIn("audience", self.cli("peers", "validate", "--profile", "parent", expect=1))
        self.declare_peers("parent", {"leaf": ("leaf", "reference")}, accept_audiences=["other-audience"])
        self.cli("peers", "validate", "--profile", "parent")

    def test_max_depth_is_enforced(self) -> None:
        for name in ("l0", "l1", "l2"):
            self.add_profile(name)
        self.drop("l0", "a.md", "# A\n")
        self.sync("l0", "dropbox")
        self.declare_peers("l1", {"p": ("l0", "reference")})
        self.sync("l1", "collector")
        self.declare_peers("l2", {"p": ("l1", "reference")}, max_depth=1)
        self.assertIn("max_depth", self.cli("peers", "validate", "--profile", "l2", expect=1))

    def test_peer_locator_safety_checks(self) -> None:
        self.add_profile("leaf")
        self.add_profile("parent")
        self.sync("leaf", "dropbox")
        self.declare_peers("parent", {"leaf": ("leaf", "reference")})
        peers_path = self.root / "config" / "peers.parent.local.json"
        good = json.loads(peers_path.read_text(encoding="utf-8"))

        def write(locator: str) -> None:
            doc = json.loads(json.dumps(good))
            doc["peers"]["leaf"]["locator"] = locator
            peers_path.write_text(json.dumps(doc), encoding="utf-8")

        write("../escape")
        self.assertIn("traversal", self.cli("peers", "validate", "--profile", "parent", expect=1))

        link = self.root / "linked-bucket"
        link.symlink_to(self.profile("leaf").bucket_dir)
        write("linked-bucket")
        self.assertIn("symlink", self.cli("peers", "validate", "--profile", "parent", expect=1).lower())

        write(".local/bucket/leaf")
        self.profile("leaf").bucket_dir.chmod(0o755)
        self.assertIn("0700", self.cli("peers", "validate", "--profile", "parent", expect=1))
        self.profile("leaf").bucket_dir.chmod(0o700)

        write(".local/bucket/parent")
        self.assertIn("overlaps", self.cli("peers", "validate", "--profile", "parent", expect=1))

        peers_path.write_text(json.dumps(good), encoding="utf-8")
        peers_path.chmod(0o644)
        self.assertIn("0600", self.cli("peers", "validate", "--profile", "parent", expect=1))

    def test_wrong_collector_id_is_rejected(self) -> None:
        self.add_profile("leaf")
        self.add_profile("parent")
        self.sync("leaf", "dropbox")
        self.declare_peers("parent", {"leaf": ("leaf", "reference")})
        path = self.root / "config" / "peers.parent.local.json"
        doc = json.loads(path.read_text(encoding="utf-8"))
        doc["peers"]["leaf"]["collector_id"] = "coll-" + "0" * 24
        path.write_text(json.dumps(doc), encoding="utf-8")
        self.assertIn("mismatch", self.cli("peers", "validate", "--profile", "parent", expect=1))

    def test_sync_never_writes_into_peer_bucket(self) -> None:
        self.add_profile("leaf")
        self.add_profile("parent")
        self.drop("leaf", "a.md", "# A\n")
        self.sync("leaf", "dropbox")

        def snapshot() -> dict[str, tuple[int, int]]:
            root = self.profile("leaf").bucket_dir
            return {
                str(p.relative_to(root)): (p.stat().st_mtime_ns, p.stat().st_size)
                for p in sorted(root.rglob("*"))
                if p.is_file()
            }

        before = snapshot()
        self.declare_peers("parent", {"leaf": ("leaf", "mirror")})
        self.sync("parent", "collector")
        self.cli("peers", "probe", "--profile", "parent")
        self.cli("locate", "--profile", "parent", "a.md")
        self.assertEqual(snapshot(), before)

    def test_peer_feed_regression_is_refused(self) -> None:
        self.add_profile("leaf")
        self.add_profile("parent")
        self.drop("leaf", "a.md", "# A\n")
        self.sync("leaf", "dropbox")
        self.declare_peers("parent", {"leaf": ("leaf", "reference")})
        self.sync("parent", "collector")
        leaf_feed = self.bucket("leaf").changes_path
        leaf_feed.write_text("", encoding="utf-8")
        self.publish("leaf")
        with self.assertRaises(FederationError):
            sync_peers(self.bucket("parent"), self.profile("parent"))

    def test_reference_receipts_cannot_be_read_as_bytes_or_exported_as_files(self) -> None:
        self.add_profile("leaf")
        self.add_profile("parent")
        self.drop("leaf", "a.md", "# A\n")
        self.sync("leaf", "dropbox")
        self.declare_peers("parent", {"leaf": ("leaf", "reference")})
        self.sync("parent", "collector")
        parent = self.bucket("parent")
        receipt = parent.iter_receipts()[0]
        with self.assertRaises(BucketError):
            parent.read_blob(receipt["artifact"])
        out = self.root / "export-out"
        result = self.cli("export", "librarian-drop", "--bucket", str(parent.root), "--out", str(out))
        self.assertEqual(result["exported_submissions"], 0)
        self.assertEqual(result["skipped_unresolved_references"], 1)
        self.assertEqual([p.name for p in out.iterdir() if p.name != ".librarian-drop"], [])
        cohort_out = str(self.root / "cohort-out")
        cohort = self.cli("export", "cohort-inbox", "--bucket", str(parent.root), "--out", cohort_out)
        self.assertEqual(cohort["files_written"], 0)
        self.assertEqual(cohort["skipped_unresolved_references"], 1)

    def test_feed_based_jira_ticket_export_reports_skipped_references(self) -> None:
        self.add_profile("leaf")
        self.add_profile("parent")
        self.bucket("leaf").record(
            connector="jira",
            origin_kind="declared-remote",
            system="jira",
            instance="https://example.invalid",
            upstream_id="SYN-1",
            upstream_version="1",
            locator="https://example.invalid/browse/SYN-1",
            artifact_bytes=b"{}",
            artifact_filename="SYN-1.json",
            artifact_mime="application/json",
            renditions=[RenditionInput(role="normalized-ticket", data=b'{"key": "SYN-1"}', filename="t.json")],
            handling={"cui": False, "markings": [], "detected_banner": None, "source_scope": "internal"},
        )
        self.publish("leaf")
        self.declare_peers("parent", {"leaf": ("leaf", "reference")})
        self.sync("parent", "collector")
        out = str(self.root / "tickets")
        parent_root = str(self.bucket("parent").root)
        result = self.cli("export", "jira-ticket", "--bucket", parent_root, "--out", out, "--since-seq", "0")
        self.assertEqual(result["exported_tickets"], 0)
        self.assertEqual(result["skipped_unresolved_references"], 1)

    def test_parse_registry_rejects_bad_documents(self) -> None:
        for payload in (
            {"schema": "wrong", "peers": {}},
            {"schema": "collector.peers/v1", "peers": {"x": {"collector_id": "nope", "locator": "a"}}},
            {
                "schema": "collector.peers/v1",
                "peers": {"x": {"collector_id": "coll-" + "a" * 24, "locator": "a", "mode": "push"}},
            },
            {"schema": "collector.peers/v1", "peers": {}, "max_depth": 0},
        ):
            with self.assertRaises(FederationError):
                parse_peer_registry(payload, instance_root=self.root)


class LocateTests(FederationTestBase):
    def test_locate_depth_limit_uses_shortest_path_in_diamond_graph(self) -> None:
        # root -> a -> shared -> leaf and root -> shared: with max depth 2, leaf is reachable via shared directly.
        for name in ("leaf", "shared", "a", "root"):
            self.add_profile(name)
        self.drop("leaf", "deep.md", "# Deep\n")
        self.sync("leaf", "dropbox")
        self.declare_peers("shared", {"leaf": ("leaf", "reference")})
        self.sync("shared", "collector")
        self.declare_peers("a", {"shared": ("shared", "reference")})
        self.sync("a", "collector")
        self.declare_peers("root", {"a": ("a", "reference"), "shared": ("shared", "reference")})
        self.sync("root", "collector")
        hits = self.cli("locate", "--profile", "root", "deep.md", "--max-depth", "2")
        self.assertIn(self.bucket("leaf").collector_id(), {h["collector_id"] for h in hits})


    def test_locate_finds_local_receipts_and_by_sha256_and_item_key(self) -> None:
        self.add_profile("leaf")
        self.add_profile("parent")
        self.drop("leaf", "note.md", "# Note\n")
        self.drop("parent", "mine.md", "# Mine\n")
        self.sync("leaf", "dropbox")
        self.sync("parent", "dropbox")
        self.declare_peers("parent", {"leaf": ("leaf", "reference")})
        self.sync("parent", "collector")
        leaf_receipt = self.bucket("leaf").iter_receipts()[0]
        hits = self.cli("locate", "--profile", "parent", leaf_receipt["artifact"]["sha256"])
        holders = {h["collector_id"] for h in hits}
        self.assertEqual(holders, {self.bucket("parent").collector_id(), self.bucket("leaf").collector_id()})
        retained = [h for h in hits if h["retained"]]
        self.assertEqual(retained[0]["collector_id"], self.bucket("leaf").collector_id())
        self.assertEqual(retained[0]["locator"], str(self.profile("leaf").bucket_dir))
        mine = self.cli("locate", "--profile", "parent", "mine.md")
        self.assertEqual([h["retained"] for h in mine], [True])
        by_key = self.cli("locate", "--profile", "parent", hits[0]["item_key"])
        self.assertGreaterEqual(len(by_key), 1)
        self.assertEqual(self.cli("locate", "--profile", "parent", "no-such-thing"), [])
