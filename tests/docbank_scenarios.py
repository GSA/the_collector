"""Backend-neutral publisher scenarios: the contract tests for `collector export docbank`.

Run against a synthetic in-process vault (tests/test_docbank_publish.py, every CI run) and against a real docbank
daemon built from the pinned commit (tests/test_docbank_contract.py). Synthetic receipts only.
"""

from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from typing import Any

from collector.bucket import AttachmentInput, CollectorBucket, RenditionInput, StoredReceipt
from collector.changes import load_consumer_state
from collector.docbank_client import DocbankClient, DocbankError, DocbankTransportError
from collector.docbank_publish import PublishError, load_publish_state, plan_files, publish_to_docbank
from collector.instance import HandlingFloor, resolve_profile

INTERNAL = {"cui": False, "markings": [], "detected_banner": None, "source_scope": "internal"}
RESTRICTED_CUI = {"cui": True, "markings": ["CUI//SP-SYN"], "detected_banner": None, "source_scope": "restricted"}
OPEN_FLOOR = HandlingFloor("restricted", True, ("CUI//SP-SYN",))
INTERNAL_FLOOR = HandlingFloor("internal", False, ())
CONSUMER = "synthetic-vault"
PARENT = "/synthetic-intake"


def _profile(source_scope: str = "internal", cui: bool = False, markings: tuple[str, ...] = ()) -> dict[str, Any]:
    return {
        "audience": "alpha-audience",
        "handling": {"source_scope": source_scope, "cui": cui, "markings": list(markings)},
        "bucket": ".local/bucket/alpha",
        "state_dir": ".local/state/alpha",
        "outbox_dir": ".local/outbox/alpha",
        "dropbox": {"paths": ["drops/alpha"], "system": "alpha-dropbox"},
    }


class SpyClient(DocbankClient):
    """Counts writes and can lose the response of a write that did commit (the uncertain-write case)."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.writes: list[tuple[str, str]] = []
        self.lose_response: list[tuple[str, str]] = []
        self.before_write: Any = None  # callable run once before the next content replacement (a racing writer)
        self.fail_puts = 0  # content replacements dropped before they reach the vault (nothing commits)
        self.on_write: Any = None  # callable(method, path) run before every write
        self.fail_get_after_patch = 0  # node reads that fail right after a move committed
        self._patched = False

    def request(self, method: str, path: str, **kwargs: Any) -> Any:
        write = method in ("POST", "PUT", "PATCH") and path != "/path/mkdir"
        if method == "PUT" and self.before_write is not None:
            hook, self.before_write = self.before_write, None
            hook()
        if method == "PUT" and self.fail_puts:
            self.fail_puts -= 1
            raise DocbankTransportError(f"{method} {path}: simulated dropped request")
        if method == "GET" and self._patched and self.fail_get_after_patch:
            self.fail_get_after_patch -= 1
            self._patched = False
            raise DocbankTransportError(f"{method} {path}: simulated read failure after a move")
        if write:
            self.writes.append((method, path))
            if self.on_write is not None:
                self.on_write(method, path)
        result = super().request(method, path, **kwargs)
        if method == "PATCH":
            self._patched = True
        if write and self.lose_response and (method, path.split("/")[1]) == self.lose_response[0]:
            self.lose_response.pop(0)
            raise DocbankTransportError(f"{method} {path}: simulated lost response")
        return result


class DocbankScenarios:
    """Mixin. A subclass provides `vault_url`, `vault_key`, and `fresh_vault()`; it also derives unittest.TestCase."""

    vault_url: str
    vault_key: str

    def fresh_vault(self) -> None:  # pragma: no cover - supplied by the backend
        raise NotImplementedError

    def setUp(self) -> None:
        assert isinstance(self, unittest.TestCase)
        self.fresh_vault()
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.profiles: dict[str, Any] = {"alpha": _profile()}
        self._write_profiles()
        self.bucket = CollectorBucket(self.profile.bucket_dir)

    # -- fixtures --------------------------------------------------------------------------------------------
    def _write_profiles(self) -> None:
        cfg = self.root / "config" / "profiles.local.json"
        cfg.parent.mkdir(parents=True, exist_ok=True)
        cfg.write_text(json.dumps({"schema": "collector.profiles/v1", "profiles": self.profiles}), encoding="utf-8")
        cfg.chmod(0o600)

    @property
    def profile(self) -> Any:
        return resolve_profile("alpha", instance_root=self.root)

    def client(self) -> SpyClient:
        return SpyClient(self.vault_url, self.vault_key)

    def doc(
        self,
        upstream_id: str,
        version: str,
        data: bytes,
        *,
        filename: str | None = None,
        attachments: tuple[tuple[str, str, bytes], ...] = (),
        handling: dict[str, Any] | None = None,
        completeness: str = "complete",
        system: str = "jira",
    ) -> StoredReceipt:
        return self.bucket.record(
            connector="jira",
            origin_kind="declared-remote",
            system=system,
            instance="https://synthetic.example.test",
            upstream_id=upstream_id,
            upstream_version=version,
            locator=f"https://synthetic.example.test/browse/{upstream_id}",
            artifact_bytes=data,
            artifact_filename=filename or f"{upstream_id}.md",
            artifact_mime="text/markdown",
            attachments=[
                AttachmentInput(attachment_id=a, filename=n, data=d, mime="text/plain") for a, n, d in attachments
            ],
            handling=handling or INTERNAL,
            scan_completeness=completeness,
            observed_at="2026-12-09T10:00:00Z",
        )

    def publish(self, client: DocbankClient | None = None, **kwargs: Any) -> dict[str, Any]:
        params: dict[str, Any] = {
            "profile": self.profile,
            "consumer": CONSUMER,
            "target_floor": INTERNAL_FLOOR,
            "parent_path": PARENT,
        }
        params.update(kwargs)
        return publish_to_docbank(self.bucket, client or self.client(), **params)

    def facts(self, receipt: StoredReceipt, tag: str = "primary") -> list[dict[str, Any]]:
        return self.client().find_versions("collector.receipt/v1", f"{receipt.receipt['receipt_id']}#{tag}")

    def trash(self, node_id: int) -> None:  # pragma: no cover - supplied by the backend
        raise NotImplementedError

    # -- scenarios -------------------------------------------------------------------------------------------
    def test_new_item_is_created_with_provenance_and_acked(self) -> None:
        stored = self.doc("SYN-1", "1", b"first body\n")
        client = self.client()
        result = self.publish(client)
        self.assertEqual((result["created"], result["revised"], result["blocked"]), (1, 0, []))
        fact = self.facts(stored)[0]
        self.assertTrue(fact["active"])
        self.assertEqual(fact["original_path"], "https://synthetic.example.test/browse/SYN-1")
        node = self.client().get_node(fact["node_id"])
        assert node is not None
        self.assertTrue(node.path.startswith(f"{PARENT}/jira/SYN-1--"))
        self.assertEqual(node.blob_hash, stored.receipt["artifact"]["sha256"])
        self.assertEqual(result["acked_seq"], 1)
        self.assertEqual(load_consumer_state(self.bucket, CONSUMER)["acked_seq"], 1)
        state = load_publish_state(self.bucket, CONSUMER)
        entry = next(iter(state["items"].values()))["files"]["primary"]
        self.assertEqual(
            (entry["node_id"], entry["fact_identity"], entry["sha256"], entry["receipt_id"]),
            (fact["node_id"], fact["provenance_identity"], fact["blob_hash"], stored.receipt["receipt_id"]),
        )
        self.assertEqual(entry["content_version_id"], fact["content_version_id"])

    def test_rerun_over_the_same_window_writes_nothing(self) -> None:
        self.doc("SYN-1", "1", b"first body\n")
        self.publish()
        client = self.client()
        again = self.publish(client, from_seq=1, to_seq=1)
        self.assertEqual(client.writes, [])
        self.assertEqual((again["created"], again["unchanged"]), (0, 1))
        self.assertNotIn("acked_seq", again)  # an explicit replay never moves the cursor
        later = self.publish(client)
        self.assertFalse(later["published"])
        self.assertEqual(client.writes, [])

    def test_new_revision_supersedes_the_last_published_fact_on_the_same_node(self) -> None:
        first = self.doc("SYN-1", "1", b"first body\n")
        self.publish()
        node_id = self.facts(first)[0]["node_id"]
        second = self.doc("SYN-1", "2", b"second body\n")
        result = self.publish()
        self.assertEqual((result["revised"], result["created"]), (1, 0))
        old, new = self.facts(first)[0], self.facts(second)[0]
        self.assertFalse(old["active"])
        self.assertTrue(new["active"])
        self.assertEqual(new["node_id"], node_id)
        self.assertNotEqual(old["content_version_id"], new["content_version_id"])
        node = self.client().get_node(node_id)
        assert node is not None
        self.assertEqual(node.blob_hash, second.receipt["artifact"]["sha256"])

    def test_revision_after_lost_state_finds_its_predecessor_in_the_vault(self) -> None:
        first = self.doc("SYN-1", "1", b"first body\n")
        self.publish()
        (self.bucket.root / "state" / "docbank-publish" / f"{CONSUMER}.json").unlink()
        second = self.doc("SYN-1", "2", b"second body\n")
        client = self.client()
        result = self.publish(client)
        self.assertEqual((result["revised"], result["created"]), (1, 0))
        self.assertEqual(self.facts(second)[0]["node_id"], self.facts(first)[0]["node_id"])
        self.assertEqual([w[0] for w in client.writes], ["PUT"])

    def test_skipped_intermediate_receipt_supersedes_the_last_published_one(self) -> None:
        first = self.doc("SYN-1", "1", b"v1\n")
        self.publish()
        self.doc("SYN-1", "2", b"v2\n")  # recorded but never published (publisher was not run for this window)
        third = self.doc("SYN-1", "3", b"v3\n")
        result = self.publish()
        self.assertEqual(result["revised"], 1)
        self.assertEqual(self.facts(third)[0]["node_id"], self.facts(first)[0]["node_id"])
        self.assertFalse(self.facts(first)[0]["active"])

    def test_two_items_with_identical_bytes_keep_separate_nodes_and_facts(self) -> None:
        a = self.doc("SYN-1", "1", b"shared bytes\n")
        b = self.doc("SYN-2", "1", b"shared bytes\n")
        result = self.publish()
        self.assertEqual(result["created"], 2)
        fa, fb = self.facts(a)[0], self.facts(b)[0]
        self.assertNotEqual(fa["node_id"], fb["node_id"])
        self.assertEqual(fa["blob_hash"], fb["blob_hash"])
        self.assertTrue(fa["active"] and fb["active"])

    def test_handling_only_change_with_identical_bytes_publishes_a_new_revision(self) -> None:
        first = self.doc("SYN-1", "1", b"same bytes\n")
        self.publish()
        second = self.doc("SYN-1", "1", b"same bytes\n", handling={**INTERNAL, "markings": ["SYN-NOFORN"]})
        self.assertNotEqual(first.receipt["receipt_id"], second.receipt["receipt_id"])
        floor = HandlingFloor("internal", False, ("SYN-NOFORN",))
        profile = {
            **self.profiles["alpha"],
            "handling": {"source_scope": "internal", "cui": False, "markings": ["SYN-NOFORN"]},
        }
        self.profiles["alpha"] = profile
        self._write_profiles()
        result = self.publish(target_floor=floor)
        self.assertEqual(result["revised"], 1)
        self.assertFalse(self.facts(first)[0]["active"])
        self.assertTrue(self.facts(second)[0]["active"])

    def test_attachment_is_published_beside_its_item_with_its_own_fact(self) -> None:
        stored = self.doc("SYN-1", "1", b"body\n", attachments=(("att-9", "notes.txt", b"attachment bytes\n"),))
        result = self.publish()
        self.assertEqual(result["created"], 2)
        primary, attachment = self.facts(stored)[0], self.facts(stored, "att-att-9")[0]
        self.assertEqual(attachment["original_path"], "https://synthetic.example.test/browse/SYN-1#att-att-9")
        self.assertNotEqual(primary["node_id"], attachment["node_id"])
        node = self.client().get_node(attachment["node_id"])
        assert node is not None
        self.assertIn("/attachments/", node.path)

    def test_partial_receipt_is_skipped_and_the_window_is_still_acked(self) -> None:
        stored = self.doc("SYN-1", "1", b"half\n", completeness="partial")
        client = self.client()
        result = self.publish(client)
        self.assertEqual((result["skipped_partial"], result["created"]), (1, 0))
        self.assertEqual(client.writes, [])
        self.assertEqual(self.facts(stored), [])
        complete = self.doc("SYN-1", "1", b"half\n", handling=INTERNAL)  # same version later completed
        self.assertEqual(complete.receipt["scan_completeness"], "complete")
        self.assertEqual(self.publish()["created"], 1)

    def test_structured_record_json_is_never_published_as_prose(self) -> None:
        self.bucket.record(
            connector="servicenow",
            origin_kind="declared-remote",
            system="servicenow",
            instance="https://synthetic.service-now.example.test",
            upstream_id="incident/0001",
            upstream_version="1@2026-12-09T12:00:00Z",
            locator="https://synthetic.service-now.example.test/incident/0001",
            artifact_bytes=b'{"sys_id":"0001"}',
            artifact_filename="0001.json",
            artifact_mime="application/json",
            renditions=[
                RenditionInput(
                    role="structured-record",
                    data=b'{"sys_id":"0001"}',
                    filename="0001.record.json",
                    mime="application/json",
                )
            ],
            handling=INTERNAL,
        )
        client = self.client()
        result = self.publish(client)
        self.assertEqual((result["skipped_no_files"], result["created"]), (1, 0))
        self.assertEqual(client.writes, [])

    def test_handling_above_the_target_floor_refuses_the_whole_run(self) -> None:
        self.profiles["alpha"] = _profile("restricted", True, ("CUI//SP-SYN",))
        self._write_profiles()
        self.doc("SYN-1", "1", b"ok\n")
        self.doc("SYN-2", "1", b"controlled\n", handling=RESTRICTED_CUI)
        client = self.client()
        with self.assertRaisesRegex(PublishError, "target vault"):
            self.publish(client, target_floor=INTERNAL_FLOOR)
        self.assertEqual(client.writes, [])
        self.assertEqual(load_consumer_state(self.bucket, CONSUMER)["acked_seq"], 0)
        self.assertEqual(self.publish(client, target_floor=OPEN_FLOOR)["created"], 2)

    def test_handling_above_the_profile_floor_refuses_the_whole_run(self) -> None:
        self.doc("SYN-1", "1", b"controlled\n", handling=RESTRICTED_CUI)
        client = self.client()
        with self.assertRaisesRegex(PublishError, "profile"):
            self.publish(client, target_floor=OPEN_FLOOR)
        self.assertEqual(client.writes, [])

    def test_upstream_rename_renames_the_existing_node(self) -> None:
        first = self.doc("SYN-1", "1", b"body\n", filename="old-name.md")
        self.publish()
        node_id = self.facts(first)[0]["node_id"]
        second = self.doc("SYN-1", "2", b"body\n", filename="new-name.md")
        result = self.publish()
        self.assertEqual((result["created"], result["revised"], result["moved"]), (0, 1, 1))
        node = self.client().get_node(node_id)
        assert node is not None
        self.assertTrue(node.path.endswith("/new-name.md"))
        self.assertEqual(self.facts(second)[0]["node_id"], node_id)
        self.assertIsNone(self.client().node_at(f"{node.path.rsplit('/', 1)[0]}/old-name.md"))

    def test_changed_parent_path_moves_the_recorded_node_instead_of_creating_another(self) -> None:
        stored = self.doc("SYN-1", "1", b"body\n")
        self.publish()
        node_id = self.facts(stored)[0]["node_id"]
        client = self.client()
        result = self.publish(client, parent_path="/synthetic-moved", from_seq=1, to_seq=1)
        self.assertEqual((result["moved"], result["created"]), (1, 0))
        self.assertEqual([w[0] for w in client.writes], ["PATCH"])
        node = self.client().get_node(node_id)
        assert node is not None
        self.assertTrue(node.path.startswith("/synthetic-moved/jira/SYN-1--"))
        state = load_publish_state(self.bucket, CONSUMER)
        self.assertEqual(next(iter(state["items"].values()))["files"]["primary"]["path"], node.path)
        again = self.client()
        self.publish(again, parent_path="/synthetic-moved", from_seq=1, to_seq=1)
        self.assertEqual(again.writes, [])

    def test_new_receipt_with_a_changed_parent_path_moves_the_recorded_node(self) -> None:
        first = self.doc("SYN-1", "1", b"body one\n")
        self.publish()
        node_id = self.facts(first)[0]["node_id"]
        second = self.doc("SYN-1", "2", b"body two\n")
        result = self.publish(parent_path="/synthetic-moved")
        self.assertEqual((result["revised"], result["moved"], result["created"]), (1, 1, 0))
        node = self.client().get_node(node_id)
        assert node is not None
        self.assertTrue(node.path.startswith("/synthetic-moved/jira/SYN-1--"))
        self.assertEqual(self.facts(second)[0]["node_id"], node_id)
        state = load_publish_state(self.bucket, CONSUMER)
        self.assertEqual(next(iter(state["items"].values()))["files"]["primary"]["path"], node.path)

    def test_an_operator_relocated_node_is_revised_in_place_not_moved_back(self) -> None:
        first = self.doc("SYN-1", "1", b"body one\n")
        self.publish()
        node = self.client().get_node(self.facts(first)[0]["node_id"])
        assert node is not None
        self.client().ensure_dir("/operator-shelf")
        self.client().move(node.id, node.revision, "/operator-shelf/kept.md")
        self.doc("SYN-1", "2", b"body two\n")
        client = self.client()
        result = self.publish(client)
        self.assertEqual((result["revised"], result["moved"]), (1, 0))
        self.assertNotIn("PATCH", [w[0] for w in client.writes])
        moved = self.client().get_node(node.id)
        assert moved is not None
        self.assertEqual(moved.path, "/operator-shelf/kept.md")

    def test_attachment_ids_that_sanitize_alike_get_distinct_nodes(self) -> None:
        stored = self.doc(
            "SYN-1",
            "1",
            b"body\n",
            attachments=(("a/b", "notes.txt", b"first attachment\n"), ("a?b", "notes.txt", b"second attachment\n")),
        )
        result = self.publish()
        self.assertEqual((result["created"], result["blocked"]), (3, []))
        one, two = self.facts(stored, "att-a/b")[0], self.facts(stored, "att-a?b")[0]
        self.assertNotEqual(one["node_id"], two["node_id"])

    def test_lost_state_finds_a_predecessor_older_than_fifty_receipts(self) -> None:
        first = self.doc("SYN-1", "1", b"body one\n", filename="old-name.md")
        self.publish()
        for n in range(2, 53):
            self.doc("SYN-1", str(n), f"body {n}\n".encode(), filename="old-name.md")
        last = self.doc("SYN-1", "53", b"final body\n", filename="new-name.md")
        (self.bucket.root / "state" / "docbank-publish" / f"{CONSUMER}.json").unlink()
        result = self.publish()
        self.assertEqual((result["revised"], result["created"]), (1, 0))
        self.assertEqual(self.facts(last)[0]["node_id"], self.facts(first)[0]["node_id"])

    def test_revision_after_another_writer_revised_the_node_supersedes_its_fact(self) -> None:
        first = self.doc("SYN-1", "1", b"body one\n")
        self.publish()
        second = self.doc("SYN-1", "2", b"body two\n")
        self.publish(consumer="another-writer")  # a second publisher revises the same node meanwhile
        third = self.doc("SYN-1", "3", b"body three\n")
        result = self.publish()
        self.assertEqual((result["revised"], result["blocked"]), (1, []))
        self.assertEqual(
            {self.facts(r)[0]["node_id"] for r in (first, second, third)}, {self.facts(first)[0]["node_id"]}
        )
        self.assertEqual([self.facts(r)[0]["active"] for r in (first, second, third)], [False, False, True])

    def test_replaying_an_older_unpublished_receipt_never_rolls_back_the_vault(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        b = self.doc("SYN-1", "2", b"body B\n")
        self.publish(from_seq=2, to_seq=2)  # only B is published; A (seq 1) never was
        self.assertEqual(self.facts(a), [])
        node_id = self.facts(b)[0]["node_id"]
        for consumer in ("replayer-with-no-state", CONSUMER):
            client = self.client()
            if consumer == CONSUMER:  # lost local state is the same situation as a new consumer
                (self.bucket.root / "state" / "docbank-publish" / f"{CONSUMER}.json").unlink()
            replay = self.publish(client, consumer=consumer, from_seq=1, to_seq=1)
            self.assertEqual((replay["skipped_older"], replay["revised"], replay["created"]), (1, 0, 0))
            self.assertEqual(client.writes, [])
            self.assertNotIn("acked_seq", replay)
            node = self.client().get_node(node_id)
            assert node is not None
            self.assertEqual(node.blob_hash, b.receipt["artifact"]["sha256"])
            self.assertEqual(self.facts(a), [])
            self.assertTrue(self.facts(b)[0]["active"])

    def test_reobserved_earlier_content_publishes_a_new_version_and_acknowledges_it(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        self.publish()
        b = self.doc("SYN-1", "2", b"body B\n")
        self.publish()
        node_id = self.facts(a)[0]["node_id"]
        again = self.doc("SYN-1", "1", b"body A\n")  # upstream reverted: same receipt, a new change event
        self.assertEqual(again.receipt["receipt_id"], a.receipt["receipt_id"])
        self.assertFalse(again.created)
        client = self.client()
        result = self.publish(client)
        self.assertEqual((result["revised"], result["skipped_older"], result["blocked"]), (1, 0, []))
        self.assertEqual(result["acked_seq"], 3)
        node = self.client().get_node(node_id)
        assert node is not None
        self.assertEqual(node.blob_hash, a.receipt["artifact"]["sha256"])
        active = [v for v in self.facts(a) if v["active"]]
        self.assertEqual([v["node_id"] for v in active], [node_id])
        self.assertFalse(self.facts(b)[0]["active"])
        self.assertEqual(len(self.facts(a)), 2)  # the first A fact stays as history, now inactive
        state = load_publish_state(self.bucket, CONSUMER)
        recorded = next(iter(state["items"].values()))["files"]["primary"]
        self.assertEqual(recorded["fact_identity"], active[0]["provenance_identity"])
        # Re-running and replaying either earlier window writes nothing and never rolls the vault back.
        for window in ({}, {"from_seq": 1, "to_seq": 1}, {"from_seq": 2, "to_seq": 2}):
            quiet = self.client()
            self.publish(quiet, **window)
            self.assertEqual(quiet.writes, [], window)
        node = self.client().get_node(node_id)
        assert node is not None
        self.assertEqual(node.blob_hash, a.receipt["artifact"]["sha256"])

    def test_reobserved_earlier_content_after_lost_state_still_supersedes_the_active_fact(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        self.publish()
        self.doc("SYN-1", "2", b"body B\n")
        self.publish()
        self.doc("SYN-1", "1", b"body A\n")
        (self.bucket.root / "state" / "docbank-publish" / f"{CONSUMER}.json").unlink()
        result = self.publish()
        self.assertEqual((result["revised"], result["created"], result["skipped_older"]), (1, 0, 0))
        node = self.client().get_node(self.facts(a)[0]["node_id"])
        assert node is not None
        self.assertEqual(node.blob_hash, a.receipt["artifact"]["sha256"])

    def test_a_racing_writer_between_lookup_and_put_is_reconciled_not_blocked(self) -> None:
        first = self.doc("SYN-1", "1", b"body one\n")
        self.publish()
        second = self.doc("SYN-1", "2", b"body two\n")
        self.doc("SYN-1", "3", b"body three\n")
        racer = self.client()
        client = self.client()
        client.before_write = lambda: self.publish(racer, consumer="racing-writer", from_seq=2, to_seq=2)
        result = self.publish(client, from_seq=3, to_seq=3)
        self.assertEqual((result["blocked"], result["revised"]), ([], 1))
        node = self.client().get_node(self.facts(first)[0]["node_id"])
        assert node is not None
        self.assertEqual(node.blob_hash, hashlib.sha256(b"body three\n").hexdigest())
        self.assertEqual([f["active"] for f in (self.facts(first)[0], self.facts(second)[0])], [False, False])

    # -- Carbon review of a0f7b37, case 1: order and the vault's active fact ---------------------------------
    def test_stale_recorded_state_is_verified_against_the_vaults_active_fact(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        self.publish()  # state now records receipt A for the file
        b = self.doc("SYN-1", "2", b"body B\n")
        self.publish(consumer="external-writer", from_seq=2, to_seq=2)  # another writer moves the vault to B
        self.doc("SYN-1", "1", b"body A\n")  # upstream reverts: receipt A again, a new change event
        result = self.publish()
        self.assertEqual((result["revised"], result["unchanged"], result["blocked"]), (1, 0, []))
        node = self.client().get_node(self.facts(a)[0]["node_id"])
        assert node is not None
        self.assertEqual(node.blob_hash, a.receipt["artifact"]["sha256"])
        self.assertFalse(self.facts(b)[0]["active"])
        self.assertEqual(result["acked_seq"], 3)

    def test_coalesced_window_still_reconciles_with_an_external_writer(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        self.publish()
        self.doc("SYN-1", "2", b"body B\n")
        self.publish(consumer="external-writer", from_seq=2, to_seq=2)
        self.doc("SYN-1", "1", b"body A\n")
        result = self.publish()  # window [2,3] coalesces B and the reobserved A into one A event
        self.assertEqual(result["events"], 1)
        node = self.client().get_node(self.facts(a)[0]["node_id"])
        assert node is not None
        self.assertEqual(node.blob_hash, a.receipt["artifact"]["sha256"])

    def test_a_failed_write_never_acknowledges_the_inactive_historical_fact(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        self.publish()
        b = self.doc("SYN-1", "2", b"body B\n")
        self.publish()
        self.doc("SYN-1", "1", b"body A\n")
        client = self.client()
        client.fail_puts = 5
        with self.assertRaises(DocbankTransportError):
            self.publish(client)
        self.assertEqual(load_consumer_state(self.bucket, CONSUMER)["acked_seq"], 2)
        node = self.client().get_node(self.facts(a)[0]["node_id"])
        assert node is not None
        self.assertEqual(node.blob_hash, b.receipt["artifact"]["sha256"])
        state = load_publish_state(self.bucket, CONSUMER)
        recorded = next(iter(state["items"].values()))["files"]["primary"]
        self.assertEqual(recorded["receipt_id"], b.receipt["receipt_id"])
        self.assertEqual(self.publish()["revised"], 1)  # the retry completes and only then acknowledges

    # -- Carbon review of a0f7b37, case 2: old windows with empty consumer state -------------------------------
    def test_old_window_replay_after_a_rename_creates_no_duplicate_node(self) -> None:
        self.doc("SYN-1", "1", b"body A\n", filename="old-name.md")
        self.publish()
        b = self.doc("SYN-1", "2", b"body B\n", filename="new-name.md")
        self.publish()
        node_id = self.facts(b)[0]["node_id"]
        (self.bucket.root / "state" / "docbank-publish" / f"{CONSUMER}.json").unlink()
        client = self.client()
        replay = self.publish(client, from_seq=1, to_seq=1)
        self.assertEqual((replay["created"], replay["revised"], replay["moved"]), (0, 0, 0))
        self.assertEqual(client.writes, [])
        parent = self.client().get_node(node_id).path.rsplit("/", 1)[0]  # type: ignore[union-attr]
        self.assertIsNone(self.client().node_at(f"{parent}/old-name.md"))

    def test_old_window_replay_does_not_resurrect_a_removed_attachment(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n", attachments=(("att-9", "notes.txt", b"attachment bytes\n"),))
        b = self.doc("SYN-1", "2", b"body B\n")  # the attachment was removed upstream
        self.publish(from_seq=2, to_seq=2)
        client = self.client()
        replay = self.publish(client, from_seq=1, to_seq=1)
        self.assertEqual((replay["created"], replay["revised"], replay["skipped_older"]), (0, 0, 2))
        self.assertEqual(client.writes, [])
        self.assertEqual(self.facts(a, "att-att-9"), [])
        self.assertTrue(self.facts(b)[0]["active"])

    def test_old_window_replay_never_overwrites_a_reversion(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        self.publish()
        self.doc("SYN-1", "2", b"body B\n")
        self.publish()
        self.doc("SYN-1", "1", b"body A\n")
        self.publish()
        (self.bucket.root / "state" / "docbank-publish" / f"{CONSUMER}.json").unlink()
        node_id = self.facts(a)[0]["node_id"]
        for window in (2, 1):
            client = self.client()
            self.publish(client, from_seq=window, to_seq=window)
            self.assertEqual(client.writes, [], window)
            node = self.client().get_node(node_id)
            assert node is not None
            self.assertEqual(node.blob_hash, a.receipt["artifact"]["sha256"])

    # -- Carbon review of a0f7b37, case 3: attachment identity --------------------------------------------------
    def test_one_attachment_id_with_two_filenames_keeps_both_files_and_facts(self) -> None:
        stored = self.doc(
            "SYN-1",
            "1",
            b"body\n",
            attachments=(("att-1", "one.txt", b"first bytes\n"), ("att-1", "two.txt", b"second bytes\n")),
        )
        result = self.publish()
        self.assertEqual((result["created"], result["blocked"]), (3, []))
        state = load_publish_state(self.bucket, CONSUMER)
        files = next(iter(state["items"].values()))["files"]
        self.assertEqual(len(files), 3)
        hashes = {f["sha256"] for f in files.values()}
        self.assertEqual(
            hashes,
            {hashlib.sha256(x).hexdigest() for x in (b"body\n", b"first bytes\n", b"second bytes\n")},
        )
        self.assertEqual(len({f["node_id"] for f in files.values()}), 3)
        rid = stored.receipt["receipt_id"]
        for tag in files:
            self.assertEqual(len(self.client().find_versions("collector.receipt/v1", f"{rid}#{tag}")), 1)
        again = self.client()
        self.publish(again, from_seq=1, to_seq=1)
        self.assertEqual(again.writes, [])

    def test_attachment_ids_that_look_like_other_tags_never_match_unrelated_facts(self) -> None:
        atts = (("1", "f.txt", b"one\n"), ("x#att-1", "f.txt", b"two\n"), ("p#primary", "f.txt", b"three\n"))
        first = self.doc("SYN-1", "1", b"body\n", attachments=atts)
        self.publish()
        second = self.doc(
            "SYN-1",
            "2",
            b"body 2\n",
            attachments=tuple((i, n, d + b"v2\n") for i, n, d in atts),
        )
        result = self.publish()
        self.assertEqual((result["revised"], result["created"], result["blocked"]), (4, 0, []))
        for att_id, _, data in atts:
            tag = f"att-{att_id}"
            old, new = self.facts(first, tag)[0], self.facts(second, tag)[0]
            self.assertEqual(old["node_id"], new["node_id"])
            self.assertFalse(old["active"])
            self.assertTrue(new["active"])
            node = self.client().get_node(new["node_id"])
            assert node is not None
            self.assertEqual(node.blob_hash, hashlib.sha256(data + b"v2\n").hexdigest())

    # -- Carbon review of a0f7b37, case 4: lock scope, checkpoints, and move recovery --------------------------
    def test_the_run_lock_is_held_from_window_selection_through_acknowledgment(self) -> None:
        from unittest import mock

        import collector.docbank_publish as module

        self.doc("SYN-1", "1", b"body\n")
        seen: list[str] = []

        def contended(stage: str, real: Any) -> Any:
            def wrapper(*args: Any, **kwargs: Any) -> Any:
                try:
                    with module._run_lock(self.bucket, CONSUMER):
                        seen.append(f"{stage}: lock was free")
                except PublishError:
                    seen.append(f"{stage}: held")
                return real(*args, **kwargs)

            return wrapper

        with (
            mock.patch.object(module, "read_all_changes", contended("select", module.read_all_changes)),
            mock.patch.object(module, "ack_consumer", contended("ack", module.ack_consumer)),
            mock.patch.object(module, "save_publish_state", contended("checkpoint", module.save_publish_state)),
        ):
            self.publish()
        self.assertEqual(sorted(set(seen)), ["ack: held", "checkpoint: held", "select: held"])

    def test_a_move_whose_response_is_lost_is_reconciled_not_repeated(self) -> None:
        stored = self.doc("SYN-1", "1", b"body\n")
        self.publish()
        node_id = self.facts(stored)[0]["node_id"]
        client = self.client()
        client.lose_response = [("PATCH", "nodes")]
        result = self.publish(client, parent_path="/synthetic-moved", from_seq=1, to_seq=1)
        self.assertEqual(result["blocked"], [])
        self.assertEqual(len([w for w in client.writes if w[0] == "PATCH"]), 1)
        node = self.client().get_node(node_id)
        assert node is not None
        self.assertTrue(node.path.startswith("/synthetic-moved/jira/SYN-1--"))
        state = load_publish_state(self.bucket, CONSUMER)
        self.assertEqual(next(iter(state["items"].values()))["files"]["primary"]["path"], node.path)

    def test_a_read_failure_right_after_a_move_is_recovered(self) -> None:
        first = self.doc("SYN-1", "1", b"body one\n", filename="old-name.md")
        self.publish()
        node_id = self.facts(first)[0]["node_id"]
        second = self.doc("SYN-1", "2", b"body two\n", filename="new-name.md")
        client = self.client()
        client.fail_get_after_patch = 1
        try:
            self.publish(client)
        except DocbankTransportError:
            pass
        rerun = self.publish()  # whether or not the first run finished, the next run converges
        self.assertEqual(rerun["blocked"], [])
        node = self.client().get_node(node_id)
        assert node is not None
        self.assertTrue(node.path.endswith("/new-name.md"))
        self.assertEqual(node.blob_hash, second.receipt["artifact"]["sha256"])
        self.assertEqual(load_consumer_state(self.bucket, CONSUMER)["acked_seq"], 2)
        state = load_publish_state(self.bucket, CONSUMER)
        entry = next(iter(state["items"].values()))["files"]["primary"]
        self.assertEqual((entry["receipt_id"], entry["path"]), (second.receipt["receipt_id"], node.path))
        self.assertTrue(self.facts(second)[0]["active"])
        self.assertEqual(len(self.facts(second)), 1)
        self.assertIsNone(self.client().node_at(node.path.rsplit("/", 1)[0] + "/old-name.md"))

    def test_a_move_only_batch_checkpoints_at_the_threshold(self) -> None:
        from unittest import mock

        import collector.docbank_publish as module

        for n in range(1, 6):
            self.doc(f"SYN-{n}", "1", f"body {n}\n".encode())
        self.publish()
        moved_paths: list[int] = []

        def snapshot(method: str, path: str) -> None:
            if method == "PATCH":
                state = json.loads((self.bucket.root / "state" / "docbank-publish" / f"{CONSUMER}.json").read_text())
                moved_paths.append(
                    sum(
                        1
                        for item in state["items"].values()
                        for f in item["files"].values()
                        if f["path"].startswith("/synthetic-moved/")
                    )
                )

        client = self.client()
        client.on_write = snapshot
        with mock.patch.object(module, "DOCBANK_STATE_CHECKPOINT_WRITES", 2):
            result = self.publish(client, parent_path="/synthetic-moved", from_seq=1, to_seq=5)
        self.assertEqual(result["moved"], 5)
        # Before each later move, the earlier moves are already on disk once the threshold is crossed.
        self.assertEqual(moved_paths, [0, 0, 2, 2, 4])

    def test_an_interrupted_move_only_batch_resumes_without_duplicates(self) -> None:
        for n in range(1, 4):
            self.doc(f"SYN-{n}", "1", f"body {n}\n".encode())
        self.publish()
        client = self.client()
        calls = {"n": 0}

        def crash(method: str, _path: str) -> None:
            if method == "PATCH":
                calls["n"] += 1
                if calls["n"] == 3:
                    raise KeyboardInterrupt  # the process dies before the third move

        client.on_write = crash
        with self.assertRaises(KeyboardInterrupt):
            self.publish(client, parent_path="/synthetic-moved", from_seq=1, to_seq=3)
        resumed = self.client()
        result = self.publish(resumed, parent_path="/synthetic-moved", from_seq=1, to_seq=3)
        self.assertEqual((result["moved"], result["created"], result["blocked"]), (1, 0, []))
        self.assertEqual([w[0] for w in resumed.writes], ["PATCH"])

    def test_an_operator_move_is_preserved_across_revisions_and_parent_changes(self) -> None:
        first = self.doc("SYN-1", "1", b"body one\n")
        self.publish()
        node = self.client().get_node(self.facts(first)[0]["node_id"])
        assert node is not None
        self.client().ensure_dir("/operator-shelf")
        self.client().move(node.id, node.revision, "/operator-shelf/kept.md")
        self.doc("SYN-1", "2", b"body two\n")
        self.publish()  # revised in place and recorded
        self.doc("SYN-1", "3", b"body three\n")
        client = self.client()
        self.publish(client, parent_path="/synthetic-moved")  # layout changes later
        self.assertNotIn("PATCH", [w[0] for w in client.writes])
        kept = self.client().get_node(node.id)
        assert kept is not None
        self.assertEqual(kept.path, "/operator-shelf/kept.md")
        self.assertEqual(kept.blob_hash, hashlib.sha256(b"body three\n").hexdigest())

    def test_lost_response_on_create_reconciles_without_a_duplicate(self) -> None:
        stored = self.doc("SYN-1", "1", b"body\n")
        client = self.client()
        client.lose_response = [("POST", "uploads")]
        result = self.publish(client)
        self.assertEqual((result["created"], result["adopted"]), (0, 1))
        self.assertEqual(len(self.facts(stored)), 1)
        self.assertEqual(len([w for w in client.writes if w[1] == "/uploads"]), 1)

    def test_lost_response_on_revision_reconciles_without_a_second_version(self) -> None:
        first = self.doc("SYN-1", "1", b"body one\n")
        self.publish()
        second = self.doc("SYN-1", "2", b"body two\n")
        client = self.client()
        client.lose_response = [("PUT", "nodes")]
        result = self.publish(client)
        self.assertEqual((result["revised"], result["adopted"]), (0, 1))
        self.assertEqual(len([w for w in client.writes if w[0] == "PUT"]), 1)
        self.assertFalse(self.facts(first)[0]["active"])
        self.assertTrue(self.facts(second)[0]["active"])
        node = self.client().get_node(self.facts(second)[0]["node_id"])
        assert node is not None
        self.assertEqual(node.blob_hash, second.receipt["artifact"]["sha256"])

    def test_crash_before_state_is_saved_adopts_on_rerun(self) -> None:
        stored = self.doc("SYN-1", "1", b"body\n")
        self.publish()
        (self.bucket.root / "state" / "docbank-publish" / f"{CONSUMER}.json").unlink()
        (self.bucket.consumers_dir / f"{CONSUMER}.json").unlink()
        client = self.client()
        result = self.publish(client)
        self.assertEqual((result["created"], result["adopted"]), (0, 1))
        self.assertEqual(client.writes, [])
        self.assertEqual(len(self.facts(stored)), 1)

    def test_preexisting_provenance_from_another_writer_is_adopted_not_rewritten(self) -> None:
        stored = self.doc("SYN-1", "1", b"body\n")
        spec = plan_files(stored.receipt, PARENT)[0]
        data = b"body\n"
        preload = self.client()
        preload.ensure_dir(spec.path.rsplit("/", 1)[0])
        preload.upload(
            spec.path.rsplit("/", 1)[0],
            spec.path.rsplit("/", 1)[1],
            data,
            stored.receipt["artifact"]["sha256"],
            "text/markdown",
            {
                "source_kind": "collector.receipt/v1",
                "source_description": spec.description,
                "original_path": spec.original_path,
            },
        )
        client = self.client()
        result = self.publish(client)
        self.assertEqual((result["created"], result["adopted"]), (0, 1))
        self.assertEqual(client.writes, [])

    def test_preexisting_file_with_other_content_is_never_overwritten(self) -> None:
        stored = self.doc("SYN-1", "1", b"collector bytes\n")
        spec = plan_files(stored.receipt, PARENT)[0]
        parent, name = spec.path.rsplit("/", 1)
        other = b"someone else's document\n"
        import hashlib

        preload = self.client()
        preload.ensure_dir(parent)
        preload.upload(
            parent,
            name,
            other,
            hashlib.sha256(other).hexdigest(),
            "text/markdown",
            {"source_kind": "other.app/v1", "source_description": "x-1", "original_path": "origin://other/x-1"},
        )
        client = self.client()
        result = self.publish(client)
        self.assertEqual(result["created"], 0)
        self.assertEqual(len(result["blocked"]), 1)
        self.assertIn("not overwriting", result["blocked"][0]["reason"])
        self.assertEqual([w for w in client.writes if w[0] == "PUT"], [])
        node = self.client().node_at(spec.path)
        assert node is not None
        self.assertEqual(node.blob_hash, hashlib.sha256(other).hexdigest())
        self.assertNotIn("acked_seq", result)
        self.assertEqual(load_consumer_state(self.bucket, CONSUMER)["acked_seq"], 0)

    def test_trashed_node_is_not_resurrected(self) -> None:
        first = self.doc("SYN-1", "1", b"body one\n")
        self.publish()
        self.trash(self.facts(first)[0]["node_id"])
        self.doc("SYN-1", "2", b"body two\n")
        client = self.client()
        result = self.publish(client)
        self.assertEqual((result["skipped_trashed"], result["revised"]), (1, 0))
        self.assertEqual(client.writes, [])

    def test_state_for_another_vault_is_refused(self) -> None:
        self.doc("SYN-1", "1", b"body\n")
        self.publish()
        path = self.bucket.root / "state" / "docbank-publish" / f"{CONSUMER}.json"
        state = json.loads(path.read_text())
        state["vault_id"] = "11111111-1111-4111-8111-111111111111"
        path.write_text(json.dumps(state))
        path.chmod(0o600)
        self.doc("SYN-2", "1", b"more\n")
        with self.assertRaisesRegex(PublishError, "belongs to vault"):
            self.publish()

    def test_dry_run_reports_actions_and_changes_nothing(self) -> None:
        self.doc("SYN-1", "1", b"body\n")
        client = self.client()
        result = self.publish(client, dry_run=True)
        self.assertEqual([a["action"] for a in result["actions"]], ["create"])
        self.assertFalse(result["published"])
        self.assertEqual(client.writes, [])
        self.assertEqual(load_consumer_state(self.bucket, CONSUMER)["acked_seq"], 0)
        self.assertFalse((self.bucket.root / "state" / "docbank-publish" / f"{CONSUMER}.json").exists())

    def test_wrong_api_key_stops_the_run_before_any_write(self) -> None:
        self.doc("SYN-1", "1", b"body\n")
        bad = SpyClient(self.vault_url, "not-the-key")
        with self.assertRaises(DocbankError):
            self.publish(bad)
        self.assertEqual(bad.writes, [])
