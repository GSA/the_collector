"""Backend-neutral scenarios for adopting a legacy publisher checkpoint (docs/docbank-legacy-adoption.md).

Run against the synthetic in-process vault (tests/test_docbank_legacy.py, every test run) and a real docbank daemon
built from the pinned commit (tests/test_docbank_legacy_contract.py). The legacy checkpoint schema is recreated
synthetically below; no private deployment, identifier or script is involved.
"""

from __future__ import annotations

import hashlib
import sqlite3
from pathlib import Path
from typing import Any

from docbank_scenarios import CONSUMER, INTERNAL, INTERNAL_FLOOR, PARENT, RESTRICTED_CUI, DocbankScenarios

from collector.bucket import RenditionInput, StoredReceipt
from collector.changes import load_consumer_state
from collector.docbank_legacy import adopt_legacy_checkpoint, read_checkpoint
from collector.docbank_publish import PublishError, load_publish_state, plan_files, save_legacy_marker

LEGACY_DDL = (
    "CREATE TABLE published (target_uid TEXT, receipt_id TEXT, origin TEXT, sha256 TEXT, node_id INTEGER, "
    "version_id TEXT, fact_id TEXT)"
)
LEGACY_DIR = "/legacy-tree"
SOURCE_KIND = "collector.receipt/v1"
JSON_BYTES = b'{"key": "SYN-1", "summary": "synthetic original"}\n'
MD_BYTES = b"# SYN-1\n\nSynthetic markdown rendition.\n"


class LegacyScenarios:
    vault_url: str
    vault_key: str

    setUp = DocbankScenarios.setUp
    _write_profiles = DocbankScenarios._write_profiles
    profile = DocbankScenarios.profile
    client = DocbankScenarios.client
    doc = DocbankScenarios.doc
    publish = DocbankScenarios.publish
    facts = DocbankScenarios.facts

    def fresh_vault(self) -> None:  # pragma: no cover - supplied by the backend
        raise NotImplementedError

    # -- fixtures --------------------------------------------------------------------------------------------
    @property
    def checkpoint(self) -> Path:
        return self.root / "legacy-checkpoint.sqlite"

    def legacy_put(
        self, stored: StoredReceipt, *, tag: str = "primary", bare: bool = True, name: str | None = None
    ) -> dict[str, Any]:
        """What a legacy publisher left behind for one file: a node with a (bare for primary) fact. Returns a row."""
        spec = next(s for s in plan_files(stored.receipt, "/", 1, getattr(self, "mode", "prose")) if s.tag == tag)
        client = self.client()
        client.ensure_dir(LEGACY_DIR)
        description = spec.receipt_id if (tag == "primary" and bare) else f"{spec.receipt_id}#{tag}"
        file_name = name or f"{spec.receipt_id}-{tag}-{spec.ref['filename']}"
        data = self.bucket.read_blob(dict(spec.ref))
        _, node = client.upload(
            LEGACY_DIR,
            file_name,
            data,
            spec.ref["sha256"],
            spec.ref["mime"],
            {"source_kind": SOURCE_KIND, "source_description": description, "original_path": spec.original_path},
        )
        fact = client.find_versions(SOURCE_KIND, description)[-1]
        return {
            "target_uid": client.vault_id(),
            "receipt_id": description,
            "origin": spec.original_path,
            "sha256": spec.ref["sha256"],
            "node_id": node.id,
            "version_id": fact["content_version_id"],
            "fact_id": fact["provenance_identity"],
        }

    def write_checkpoint(self, rows: list[dict[str, Any]]) -> Path:
        self.checkpoint.unlink(missing_ok=True)
        conn = sqlite3.connect(self.checkpoint)
        try:
            conn.execute(LEGACY_DDL)
            for row in rows:
                conn.execute(
                    "INSERT INTO published VALUES "
                    "(:target_uid,:receipt_id,:origin,:sha256,:node_id,:version_id,:fact_id)",
                    row,
                )
            conn.commit()
        finally:
            conn.close()
        return self.checkpoint

    def adopt(self, client: Any = None, rows: list[dict[str, Any]] | None = None, **kwargs: Any) -> dict[str, Any]:
        if rows is not None:
            self.write_checkpoint(rows)
        params: dict[str, Any] = {
            "profile": self.profile,
            "consumer": CONSUMER,
            "checkpoint": self.checkpoint,
            "target_floor": INTERNAL_FLOOR,
            "parent_path": PARENT,
        }
        params.update(kwargs)
        return adopt_legacy_checkpoint(self.bucket, client or self.client(), **params)

    def content_writes(self, client: Any) -> list[tuple[str, str]]:
        return [w for w in client.writes if w[1] != "/path/mkdir"]

    def vault_nodes(self, stored: StoredReceipt, tag: str = "primary") -> set[int]:
        found = self.client().find_versions(SOURCE_KIND, f"{stored.receipt['receipt_id']}#{tag}")
        found += self.client().find_versions(SOURCE_KIND, stored.receipt["receipt_id"]) if tag == "primary" else []
        return {v["node_id"] for v in found}

    @property
    def state_path(self) -> Path:
        return self.bucket.root / "state" / "docbank-publish" / f"{CONSUMER}.json"

    @property
    def marker_path(self) -> Path:
        return self.bucket.root / "state" / "docbank-legacy" / f"{CONSUMER}.json"

    def acked(self) -> int:
        return load_consumer_state(self.bucket, CONSUMER)["acked_seq"]

    def assertRefused(self, report: dict[str, Any], fragment: str, rows: int = 1) -> None:
        reasons = [m["reason"] for m in report["mismatches"]]
        assert any(fragment in r for r in reasons), (fragment, reasons)
        assert report["adopted_state"] is False
        assert not self.state_path.exists() and not self.marker_path.exists()

    # -- adoption --------------------------------------------------------------------------------------------
    def test_baseline_native_run_duplicates_a_legacy_primary(self) -> None:
        stored = self.doc("SYN-1", "1", b"body A\n")
        self.legacy_put(stored)
        self.publish()
        self.assertEqual(len(self.vault_nodes(stored)), 2)  # the baseline: no adoption, the primary is written again

    def test_preflight_reports_and_writes_nothing(self) -> None:
        stored = self.doc("SYN-1", "1", b"body A\n", attachments=(("att-1", "a.txt", b"first\n"),))
        rows = [self.legacy_put(stored), self.legacy_put(stored, tag="att-att-1")]
        client = self.client()
        report = self.adopt(client, rows)
        self.assertEqual(
            (report["mode"], report["rows"], report["adoptable"], report["mismatches"]), ("preflight", 2, 2, [])
        )
        self.assertEqual(self.content_writes(client), [])
        self.assertFalse(self.state_path.exists() or self.marker_path.exists())
        self.assertEqual(report["native"]["created"], 0)
        self.assertEqual(report["native"]["blocked"], [])
        self.assertEqual(self.acked(), 0)

    def test_apply_then_native_run_has_zero_duplicate_nodes_or_versions(self) -> None:
        stored = self.doc("SYN-1", "1", b"body A\n", attachments=(("att-1", "a.txt", b"first\n"),))
        rows = [self.legacy_put(stored), self.legacy_put(stored, tag="att-att-1")]
        nodes = (rows[0]["node_id"], rows[1]["node_id"])
        report = self.adopt(rows=rows, apply=True)
        self.assertEqual((report["adopted"], report["mismatches"], report["adopted_state"]), (2, [], True))
        client = self.client()
        result = self.publish(client)
        self.assertEqual(self.content_writes(client), [])
        self.assertEqual((result["created"], result["revised"], result["blocked"], result["acked_seq"]), (0, 0, [], 1))
        self.assertEqual(self.vault_nodes(stored), {nodes[0]})
        self.assertEqual(self.vault_nodes(stored, "att-att-1"), {nodes[1]})
        replay = self.client()
        self.publish(replay)
        self.assertEqual(self.content_writes(replay), [])
        files = next(iter(load_publish_state(self.bucket, CONSUMER)["items"].values()))["files"]
        self.assertEqual({f["node_id"] for f in files.values()}, set(nodes))
        self.assertEqual(self.client().get_node(nodes[0]).path.rsplit("/", 1)[0], LEGACY_DIR)  # no rename or move

    def test_next_native_revision_lands_on_the_original_node(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        row = self.legacy_put(a)
        self.adopt(rows=[row], apply=True)
        b = self.doc("SYN-1", "2", b"body B\n")
        c = self.doc("SYN-1", "3", b"body C\n")
        result = self.publish()
        self.assertEqual((result["created"], result["revised"], result["blocked"]), (0, 1, []))
        self.assertEqual(self.vault_nodes(c), {row["node_id"]})
        self.assertEqual(self.vault_nodes(b), set())
        facts = self.client().node_facts(row["node_id"])
        active = [f for f in facts if f["active"] and f["source_kind"] == SOURCE_KIND]
        self.assertEqual(len(active), 1)
        self.assertEqual(active[0]["supersedes"], row["fact_id"])
        self.assertEqual(self.client().get_node(row["node_id"]).blob_hash, c.receipt["artifact"]["sha256"])
        self.assertEqual(len(self.vault_nodes(a)), 1)

    def test_lost_publish_state_recovers_without_writes_or_duplicates(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n", attachments=(("att-1", "a.txt", b"first\n"),))
        rows = [self.legacy_put(a), self.legacy_put(a, tag="att-att-1")]
        self.adopt(rows=rows, apply=True)
        self.state_path.unlink()
        client = self.client()
        result = self.publish(client)
        self.assertEqual(self.content_writes(client), [])
        self.assertEqual((result["created"], result["blocked"], result["adopted"]), (0, [], 2))
        self.doc("SYN-1", "2", b"body B\n", attachments=(("att-1", "a.txt", b"first\n"),))
        self.state_path.unlink()
        again = self.publish()
        self.assertEqual((again["created"], again["blocked"]), (0, []))
        self.assertEqual(self.client().get_node(rows[0]["node_id"]).blob_hash, hashlib.sha256(b"body B\n").hexdigest())

    def test_apply_is_idempotent_and_resumes_after_an_interruption(self) -> None:
        stored = self.doc("SYN-1", "1", b"body A\n")
        rows = [self.legacy_put(stored)]
        self.write_checkpoint(rows)
        save_legacy_marker(
            self.bucket,
            CONSUMER,
            {"schema": "collector.docbank-legacy/v1", "consumer": CONSUMER, "vault_id": self.client().vault_id()},
        )
        first = self.adopt(apply=True)  # the marker was written, the state was not: an interrupted apply
        self.assertEqual((first["adopted"], first["already_adopted"]), (1, 0))
        second = self.adopt(apply=True)
        self.assertEqual((second["adopted"], second["already_adopted"], second["mismatches"]), (0, 1, []))
        self.assertEqual(self.acked(), 0)  # adoption never moves the cursor

    def test_every_event_is_reconciled_before_the_cursor_moves(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        row = self.legacy_put(a)
        never = self.doc("SYN-2", "1", b"never published\n")
        partial = self.doc("SYN-3", "1", b"partial\n", completeness="partial")
        self.adopt(rows=[row], apply=True)
        self.assertEqual(self.acked(), 0)
        result = self.publish()
        self.assertEqual((result["created"], result["skipped_partial"], result["events"]), (1, 1, 3))
        self.assertEqual(result["acked_seq"], 3)
        self.assertEqual(len(self.vault_nodes(never)), 1)
        self.assertEqual(self.vault_nodes(partial), set())

    def test_policy_holds_are_counted_in_the_preflight_and_kept_by_native_runs(self) -> None:
        self.profiles["alpha"]["handling"] = {"source_scope": "restricted", "cui": True, "markings": ["CUI//SP-SYN"]}
        self._write_profiles()
        a = self.doc("SYN-1", "1", b"body A\n")
        row = self.legacy_put(a)
        self.doc("SYN-1", "2", b"body B\n", handling=RESTRICTED_CUI)
        self.doc("SYN-2", "1", b"plain\n")
        report = self.adopt(rows=[row], on_policy_violation="hold")
        self.assertEqual((report["native"]["held"], report["native"]["created"]), (1, 1))
        self.adopt(on_policy_violation="hold", apply=True)
        result = self.publish(on_policy_violation="hold")
        self.assertEqual(
            (result["held"], result["created"], result["revised"], result["holds_outstanding"]), (1, 1, 0, 1)
        )
        self.assertEqual(self.client().get_node(row["node_id"]).blob_hash, hashlib.sha256(b"body A\n").hexdigest())

    def test_mixed_json_originals_adopt_under_original_mode_only(self) -> None:
        stored = self.bucket.record(
            connector="jira", origin_kind="declared-remote", system="jira", instance="https://synthetic.example.test",
            upstream_id="SYN-1", upstream_version="1", locator="https://synthetic.example.test/browse/SYN-1",
            artifact_bytes=JSON_BYTES, artifact_filename="SYN-1.json", artifact_mime="application/json",
            renditions=[RenditionInput(role="markdown", data=MD_BYTES, filename="SYN-1.md", mime="text/markdown")],
            handling=INTERNAL, observed_at="2026-12-09T10:00:00Z",
        )  # fmt: skip
        plain = self.doc("SYN-2", "1", b"plain markdown\n")
        self.mode = "original"
        rows = [self.legacy_put(stored), self.legacy_put(plain)]
        self.assertEqual(self.adopt(rows=rows, primary_mode="prose")["adoptable"], 1)  # the JSON row mismatches
        wrong = self.adopt(primary_mode="prose")
        self.assertRefused(wrong, "bytes differ")
        ok = self.adopt(primary_mode="original", apply=True)
        self.assertEqual((ok["adopted"], ok["mismatches"]), (2, []))
        client = self.client()
        result = self.publish(client, primary_mode="original")
        self.assertEqual((self.content_writes(client), result["created"], result["blocked"]), ([], 0, []))

    def test_off_layout_nodes_stay_where_they_are(self) -> None:
        stored = self.doc("SYN-1", "1", b"body A\n")
        row = self.legacy_put(stored, name="operator-chosen-name.md")
        report = self.adopt(rows=[row], apply=True)
        self.assertEqual(report["off_layout"], 1)
        client = self.client()
        self.publish(client)
        self.assertEqual(self.content_writes(client), [])
        self.assertEqual(self.client().get_node(row["node_id"]).path, f"{LEGACY_DIR}/operator-chosen-name.md")

    def test_parent_path_changes_still_move_a_native_node_after_adoption(self) -> None:
        stored = self.doc("SYN-1", "1", b"body A\n")
        spec = plan_files(stored.receipt, PARENT)[0]
        row = self.legacy_put(stored)
        client = self.client()
        client.ensure_dir(spec.item_dir)
        node = client.get_node(row["node_id"])
        client.move(node.id, node.revision, spec.path)  # the legacy node already sits in the native layout
        self.adopt(rows=[row], apply=True)
        moved = self.client()
        result = self.publish(moved, parent_path="/synthetic-moved")
        self.assertEqual((result["moved"], result["created"]), (1, 0))
        self.assertTrue(self.client().get_node(row["node_id"]).path.startswith("/synthetic-moved/"))

    # -- refusals --------------------------------------------------------------------------------------------
    def test_a_wrong_vault_is_refused_before_any_other_read(self) -> None:
        stored = self.doc("SYN-1", "1", b"body A\n")
        row = {**self.legacy_put(stored), "target_uid": "00000000-0000-4000-8000-0000000000ff"}
        report = self.adopt(rows=[row], apply=True)
        self.assertRefused(report, "not this vault")

    def test_different_bytes_are_refused(self) -> None:
        stored = self.doc("SYN-1", "1", b"body A\n")
        row = {**self.legacy_put(stored), "sha256": hashlib.sha256(b"other\n").hexdigest()}
        self.assertRefused(self.adopt(rows=[row], apply=True), "bytes differ")

    def test_a_node_replaced_since_is_refused(self) -> None:
        stored = self.doc("SYN-1", "1", b"body A\n")
        row = self.legacy_put(stored)
        node = self.client().get_node(row["node_id"])
        data = b"operator edit\n"
        self.client().request(
            "PUT",
            f"/nodes/{node.id}/content",
            headers={
                "If-Match": f'"{node.revision}"',
                "Content-Type": "text/markdown",
                "X-Docbank-Blob-Hash": hashlib.sha256(data).hexdigest(),
                "X-Docbank-Blob-Size": str(len(data)),
            },
            body=data,
        )
        self.assertRefused(self.adopt(rows=[row], apply=True), "not the recorded version")

    def test_a_superseded_fact_is_refused(self) -> None:
        stored = self.doc("SYN-1", "1", b"body A\n")
        row = self.legacy_put(stored)
        newer = self.doc("SYN-1", "2", b"body B\n")
        node = self.client().get_node(row["node_id"])
        spec = plan_files(newer.receipt, PARENT)[0]
        self.client().replace_content(
            node.id, node.revision, b"body B\n", spec.ref["sha256"], "text/markdown",
            {"source_kind": SOURCE_KIND, "source_description": f"{spec.receipt_id}#primary",
             "original_path": spec.original_path, "supersedes": row["fact_id"]},
        )  # fmt: skip
        self.assertRefused(self.adopt(rows=[row], apply=True), "locator or activity")

    def test_missing_and_trashed_nodes_are_refused(self) -> None:
        stored = self.doc("SYN-1", "1", b"body A\n")
        row = self.legacy_put(stored)
        self.trash(row["node_id"])
        self.assertRefused(self.adopt(rows=[row], apply=True), "missing or in the trash")
        self.assertRefused(self.adopt(rows=[{**row, "node_id": 99999}], apply=True), "collision")

    def test_dual_bare_and_tagged_primary_facts_are_refused(self) -> None:
        stored = self.doc("SYN-1", "1", b"body A\n")
        row = self.legacy_put(stored)
        self.legacy_put(stored, bare=False, name="second-copy.md")
        self.assertRefused(self.adopt(rows=[row], apply=True), "both a bare and a tagged")

    def test_ambiguous_attachment_ids_are_refused(self) -> None:
        stored = self.doc(
            "SYN-1", "1", b"body\n", attachments=(("att-1", "one.txt", b"one\n"), ("att-1", "two.txt", b"two\n"))
        )
        spec = next(s for s in plan_files(stored.receipt, "/", 1) if s.tag.startswith("att-att-1~"))
        row = {**self.legacy_put(stored, tag=spec.tag), "receipt_id": f"{stored.receipt['receipt_id']}#att-att-1"}
        self.assertRefused(self.adopt(rows=[row], apply=True), "ambiguous attachment id")

    def test_collisions_are_refused(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        row = self.legacy_put(a)
        report = self.adopt(rows=[row, dict(row)], apply=True)
        self.assertRefused(report, "collision")
        b = self.doc("SYN-1", "2", b"body B\n")
        other = self.legacy_put(b)
        self.assertRefused(self.adopt(rows=[row, other], apply=True), "two heads of one upstream file")

    def test_origin_and_version_mismatches_are_refused(self) -> None:
        stored = self.doc("SYN-1", "1", b"body A\n")
        row = self.legacy_put(stored)
        self.assertRefused(self.adopt(rows=[{**row, "origin": "https://elsewhere.example.test/x"}]), "original locator")
        self.assertRefused(
            self.adopt(rows=[{**row, "version_id": "00000000-0000-4000-8000-000000009999"}]), "does not match"
        )
        self.assertRefused(self.adopt(rows=[{**row, "receipt_id": "rcpt-" + "0" * 24}]), "not in this bucket")

    def test_nothing_unsafe_is_adopted_when_one_row_mismatches(self) -> None:
        good = self.doc("SYN-1", "1", b"body A\n")
        bad = self.doc("SYN-2", "1", b"body B\n")
        rows = [self.legacy_put(good), {**self.legacy_put(bad), "sha256": hashlib.sha256(b"x").hexdigest()}]
        report = self.adopt(rows=rows, apply=True)
        self.assertEqual((report["adoptable"], len(report["mismatches"])), (1, 1))
        self.assertFalse(self.state_path.exists() or self.marker_path.exists())

    def test_a_malformed_checkpoint_is_refused(self) -> None:
        conn = sqlite3.connect(self.checkpoint)
        conn.execute("CREATE TABLE published (target_uid TEXT)")
        conn.commit()
        conn.close()
        with self.assertRaises(PublishError):
            self.adopt(apply=True)
        with self.assertRaises(PublishError):
            read_checkpoint(self.root / "missing.sqlite")

    def test_the_checkpoint_is_only_read(self) -> None:
        stored = self.doc("SYN-1", "1", b"body A\n")
        rows = [self.legacy_put(stored)]
        path = self.write_checkpoint(rows)
        before = hashlib.sha256(path.read_bytes()).hexdigest()
        self.adopt(apply=True)
        self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(), before)
        self.assertEqual(self.adopt()["checkpoint_sha256"], before)

    def test_a_consumer_that_already_acknowledged_is_refused(self) -> None:
        stored = self.doc("SYN-1", "1", b"body A\n")
        row = self.legacy_put(stored)
        self.publish(consumer=CONSUMER)  # a native run first: duplicates the primary and acknowledges
        with self.assertRaises(PublishError):
            self.adopt(rows=[row], apply=True)
        self.assertEqual(self.acked(), 1)
