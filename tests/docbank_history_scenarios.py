"""Backend-neutral scenarios for `export docbank --history all` (docs/docbank-history.md).

Run against the synthetic in-process vault (tests/test_docbank_history.py, every test run) and against a real docbank
daemon built from the pinned commit (tests/test_docbank_history_contract.py). Synthetic receipts only. The fixtures are
borrowed from `DocbankScenarios` so this mixin adds no base scenarios of its own to either runner.
"""

from __future__ import annotations

import json
from typing import Any

from docbank_scenarios import (
    CONSUMER,
    INTERNAL,
    INTERNAL_FLOOR,
    OPEN_FLOOR,
    RESTRICTED_CUI,
    DocbankScenarios,
    _profile,
)

from collector.bucket import StoredReceipt
from collector.changes import load_consumer_state
from collector.docbank_client import DocbankTransportError
from collector.docbank_publish import PublishError, load_publish_state

ALL = "all"


class HistoryScenarios:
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

    # -- helpers ---------------------------------------------------------------------------------------------
    def history(self, client: Any = None, **kwargs: Any) -> dict[str, Any]:
        kwargs.setdefault("history", ALL)
        return self.publish(client, **kwargs)

    def versions(self, stored: StoredReceipt, tag: str = "primary") -> list[dict[str, Any]]:
        """Every fact the vault holds for this receipt file, oldest binding first."""
        return self.facts(stored, tag)

    def node_chain(self, node_id: int, tag: str = "primary") -> list[str]:
        """Receipt IDs of the node's collector facts, oldest first."""
        facts = self.client().node_facts(node_id)
        return [f["source_description"].split("#")[0] for f in reversed(facts) if f["source_description"].endswith(tag)]

    def node_of(self, stored: StoredReceipt, tag: str = "primary") -> int:
        return self.facts(stored, tag)[0]["node_id"]

    def head_hash(self, node_id: int) -> str:
        node = self.client().get_node(node_id)
        assert node is not None and node.blob_hash is not None
        return node.blob_hash

    def sha(self, stored: StoredReceipt) -> str:
        return stored.receipt["artifact"]["sha256"]

    def acked(self, consumer: str = CONSUMER) -> int:
        return load_consumer_state(self.bucket, consumer)["acked_seq"]

    def content_writes(self, client: Any) -> list[tuple[str, str]]:
        return [w for w in client.writes if w[1] != "/path/mkdir"]

    @property
    def state_path(self) -> Any:
        return self.bucket.root / "state" / "docbank-publish" / f"{CONSUMER}.json"

    # -- defaults and ordering -------------------------------------------------------------------------------
    def test_default_still_publishes_only_the_latest_event_per_item(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        b = self.doc("SYN-1", "2", b"body B\n")
        result = self.publish()
        self.assertEqual((result["created"], result["revised"]), (1, 0))
        self.assertEqual(self.facts(a), [])
        self.assertEqual(len(self.facts(b)), 1)
        self.assertNotIn("history", result)
        self.assertNotIn("history_gaps", result)
        self.assertNotIn("history_mode", load_publish_state(self.bucket, CONSUMER))

    def test_two_revisions_in_one_window_become_two_versions_of_one_node(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        b = self.doc("SYN-1", "2", b"body B\n")
        result = self.history()
        self.assertEqual((result["created"], result["revised"], result["blocked"]), (1, 1, []))
        self.assertEqual((result["history"], result["acked_seq"]), ("all", 2))
        node = self.node_of(a)
        self.assertEqual(self.node_of(b), node)
        self.assertEqual(self.node_chain(node), [a.receipt["receipt_id"], b.receipt["receipt_id"]])
        self.assertEqual([f["active"] for f in (self.facts(a)[0], self.facts(b)[0])], [False, True])
        self.assertEqual(self.head_hash(node), self.sha(b))
        recorded = next(iter(load_publish_state(self.bucket, CONSUMER)["items"].values()))["files"]["primary"]
        self.assertEqual(recorded["receipt_id"], b.receipt["receipt_id"])
        self.assertEqual(recorded["fact_identity"], self.facts(b)[0]["provenance_identity"])

    def test_a_b_a_keeps_three_versions_and_ends_at_a(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        b = self.doc("SYN-1", "2", b"body B\n")
        again = self.doc("SYN-1", "1", b"body A\n")
        self.assertEqual(again.receipt["receipt_id"], a.receipt["receipt_id"])
        result = self.history()
        self.assertEqual((result["created"], result["revised"], result["blocked"]), (1, 2, []))
        node = self.node_of(a)
        ids = [a.receipt["receipt_id"], b.receipt["receipt_id"], a.receipt["receipt_id"]]
        self.assertEqual(self.node_chain(node), ids)
        self.assertEqual(self.head_hash(node), self.sha(a))
        self.assertEqual(len(self.facts(a)), 2)
        self.assertEqual([f["active"] for f in self.facts(a)], [False, True])

    def test_handling_only_change_with_identical_bytes_is_its_own_version(self) -> None:
        first = self.doc("SYN-1", "1", b"same bytes\n")
        second = self.doc("SYN-1", "1", b"same bytes\n", handling={**INTERNAL, "markings": ["SYN-MARK"]})
        self.assertNotEqual(first.receipt["receipt_id"], second.receipt["receipt_id"])
        self.profiles["alpha"] = _profile("internal", False, ("SYN-MARK",))
        self._write_profiles()
        floor = INTERNAL_FLOOR.__class__("internal", False, ("SYN-MARK",))
        result = self.history(target_floor=floor)
        self.assertEqual((result["created"], result["revised"]), (1, 1))
        self.assertEqual(
            self.node_chain(self.node_of(first)), [first.receipt["receipt_id"], second.receipt["receipt_id"]]
        )

    def test_repeated_files_across_items_keep_separate_nodes(self) -> None:
        one = self.doc("SYN-1", "1", b"shared bytes\n")
        two = self.doc("SYN-2", "1", b"shared bytes\n")
        one2 = self.doc("SYN-1", "2", b"changed\n")
        two2 = self.doc("SYN-2", "2", b"changed\n")
        result = self.history()
        self.assertEqual((result["created"], result["revised"], result["blocked"]), (2, 2, []))
        self.assertNotEqual(self.node_of(one), self.node_of(two))
        self.assertEqual(self.node_chain(self.node_of(one)), [one.receipt["receipt_id"], one2.receipt["receipt_id"]])
        self.assertEqual(self.node_chain(self.node_of(two)), [two.receipt["receipt_id"], two2.receipt["receipt_id"]])

    def test_non_material_events_are_not_published(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        trivial = self.bucket.record(
            connector="jira",
            origin_kind="declared-remote",
            system="jira",
            instance="https://synthetic.example.test",
            upstream_id="SYN-1",
            upstream_version="2",
            locator="https://synthetic.example.test/browse/SYN-1",
            artifact_bytes=b"body A trivially touched\n",
            artifact_filename="SYN-1.md",
            artifact_mime="text/markdown",
            handling=INTERNAL,
            metadata={"diff": {"classification": "trivial"}},
            observed_at="2026-12-09T10:00:00Z",
        )
        c = self.doc("SYN-1", "3", b"body C\n")
        result = self.history()
        self.assertEqual((result["created"], result["revised"], result["skipped_nonmaterial"]), (1, 1, 1))
        self.assertEqual(self.facts(trivial), [])
        self.assertEqual(self.node_chain(self.node_of(a)), [a.receipt["receipt_id"], c.receipt["receipt_id"]])

    def test_incremental_runs_extend_the_chain_in_event_order(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        self.history()
        b = self.doc("SYN-1", "2", b"body B\n")
        c = self.doc("SYN-1", "3", b"body C\n")
        result = self.history()
        self.assertEqual((result["created"], result["revised"], result["unchanged"]), (0, 2, 0))
        ids = [x.receipt["receipt_id"] for x in (a, b, c)]
        self.assertEqual(self.node_chain(self.node_of(a)), ids)
        self.assertEqual(self.acked(), 3)

    # -- replays ---------------------------------------------------------------------------------------------
    def test_replays_and_reruns_write_nothing_and_duplicate_nothing(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        self.doc("SYN-1", "2", b"body B\n")
        self.doc("SYN-1", "1", b"body A\n")
        self.history()
        node = self.node_of(a)
        before = self.node_chain(node)
        for window in ({}, {"from_seq": 1, "to_seq": 3}, {"from_seq": 1, "to_seq": 1}, {"from_seq": 2, "to_seq": 2}):
            client = self.client()
            result = self.history(client, **window)
            self.assertEqual(self.content_writes(client), [], window)
            self.assertEqual(
                (result.get("created", 0), result.get("revised", 0), result["blocked"]), (0, 0, []), window
            )
        self.assertEqual(self.node_chain(node), before)
        self.assertEqual(self.head_hash(node), self.sha(a))

    def test_replaying_an_old_window_never_rolls_back_a_newer_head(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        b = self.doc("SYN-1", "2", b"body B\n")
        self.history()
        client = self.client()
        self.history(client, from_seq=1, to_seq=1)
        self.assertEqual(self.content_writes(client), [])
        self.assertEqual(self.head_hash(self.node_of(a)), self.sha(b))

    def test_missing_state_is_rebuilt_from_the_vault_without_writes(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        b = self.doc("SYN-1", "2", b"body B\n")
        self.history()
        self.state_path.unlink()
        client = self.client()
        result = self.history(client, from_seq=1, to_seq=2)
        self.assertEqual(self.content_writes(client), [])
        self.assertEqual((result["created"], result["revised"], result["blocked"]), (0, 0, []))
        recorded = next(iter(load_publish_state(self.bucket, CONSUMER)["items"].values()))["files"]["primary"]
        self.assertEqual(recorded["receipt_id"], b.receipt["receipt_id"])
        self.assertEqual(recorded["node_id"], self.node_of(a))
        self.assertEqual(load_publish_state(self.bucket, CONSUMER)["history_mode"], "all")

    def test_a_new_consumer_on_the_same_vault_adopts_every_version(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        self.doc("SYN-1", "2", b"body B\n")
        self.history()
        before = self.node_chain(self.node_of(a))
        client = self.client()
        result = self.history(client, consumer="second-reader")
        self.assertEqual(self.content_writes(client), [])
        self.assertEqual((result["created"], result["revised"], result["blocked"]), (0, 0, []))
        self.assertEqual(self.node_chain(self.node_of(a)), before)

    # -- gaps ------------------------------------------------------------------------------------------------
    def test_a_vault_holding_only_the_head_is_reported_as_a_gap_not_overwritten(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        b = self.doc("SYN-1", "2", b"body B\n")
        self.publish(consumer="latest-only")  # the default publishes B alone, with no A before it
        node = self.node_of(b)
        client = self.client()
        result = self.history(client, consumer="full-history")
        self.assertEqual(self.content_writes(client), [])
        self.assertEqual(result["history_gaps"], 1)
        self.assertEqual(len(result["blocked"]), 1)
        self.assertIn("history gap", result["blocked"][0]["reason"])
        self.assertNotIn("acked_seq", result)
        self.assertEqual(self.acked("full-history"), 0)
        self.assertEqual(self.facts(a), [])
        self.assertEqual(self.head_hash(node), self.sha(b))
        self.assertEqual(len(self.facts(b)), 1)

    def test_a_foreign_revision_on_the_node_is_a_gap_and_later_revisions_do_not_overtake_it(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        self.history()
        node = self.node_of(a)
        fact = self.client().node_facts(node)[0]
        foreign = self.client().get_node(node)
        assert foreign is not None
        self.client().replace_content(
            node,
            foreign.revision,
            b"someone else's edit\n",
            __import__("hashlib").sha256(b"someone else's edit\n").hexdigest(),
            "text/markdown",
            {
                "source_kind": "collector.receipt/v1",
                "source_description": "rcpt-foreign#primary",
                "original_path": "origin://other",
                "supersedes": fact["identity"],
            },
        )
        b = self.doc("SYN-1", "2", b"body B\n")
        client = self.client()
        result = self.history(client)
        self.assertEqual(self.content_writes(client), [])
        self.assertEqual(result["history_gaps"], 1)
        self.assertNotIn("acked_seq", result)
        self.assertEqual(self.facts(b), [])
        self.assertEqual(self.head_hash(node), __import__("hashlib").sha256(b"someone else's edit\n").hexdigest())

    def test_an_operator_replacing_the_head_without_provenance_is_a_gap(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        self.history()
        node = self.node_of(a)
        current = self.client().get_node(node)
        assert current is not None
        edit = b"operator edit with no provenance\n"
        self.client().request(
            "PUT",
            f"/nodes/{node}/content",
            headers={
                "If-Match": f'"{current.revision}"',
                "Content-Type": "text/markdown",
                "X-Docbank-Blob-Hash": __import__("hashlib").sha256(edit).hexdigest(),
                "X-Docbank-Blob-Size": str(len(edit)),
            },
            body=edit,
        )
        edited = self.client().get_node(node)
        assert edited is not None
        b = self.doc("SYN-1", "2", b"body B\n")
        client = self.client()
        result = self.history(client)
        self.assertEqual(self.content_writes(client), [])
        self.assertEqual((result["history_gaps"], len(result["blocked"])), (1, 1))
        self.assertNotIn("acked_seq", result)
        self.assertEqual(self.facts(b), [])
        self.assertEqual(self.head_hash(node), edited.blob_hash)
        replay = self.history(self.client(), from_seq=1, to_seq=1)  # replaying A alone must not adopt a foreign head
        self.assertEqual(replay["history_gaps"], 1)

    def test_a_write_error_on_one_revision_stops_that_item_but_not_others(self) -> None:
        from collector.docbank_client import DocbankError

        a = self.doc("SYN-1", "1", b"body A\n")
        self.doc("SYN-1", "2", b"body B\n")
        c = self.doc("SYN-1", "3", b"body C\n")
        other = self.doc("SYN-2", "1", b"other A\n")
        other2 = self.doc("SYN-2", "2", b"other B\n")
        client = self.client()
        puts: list[str] = []

        def fail_first_put_of_item_one(method: str, path: str) -> None:
            if method == "PUT":
                puts.append(path)
                if len(puts) == 1:
                    raise DocbankError(422, "validation", "synthetic rejection")

        client.on_write = fail_first_put_of_item_one
        result = self.history(client)
        self.assertEqual(len(result["blocked"]), 1)
        self.assertNotIn("acked_seq", result)
        self.assertEqual(self.facts(c), [])
        self.assertEqual(self.node_chain(self.node_of(a)), [a.receipt["receipt_id"]])
        self.assertEqual(
            self.node_chain(self.node_of(other)), [other.receipt["receipt_id"], other2.receipt["receipt_id"]]
        )
        self.assertEqual(len(puts), 2)  # item one's second PUT was never attempted past its blocked revision

    def test_switching_history_mode_on_existing_state_is_refused_before_any_write(self) -> None:
        self.doc("SYN-1", "1", b"body A\n")
        self.publish()
        client = self.client()
        with self.assertRaisesRegex(PublishError, "--history"):
            self.history(client)
        self.assertEqual(client.writes, [])
        self.history(consumer="fresh")
        with self.assertRaisesRegex(PublishError, "--history"):
            self.publish(consumer="fresh")

    # -- renames, moves, attachments -------------------------------------------------------------------------
    def test_a_rename_between_revisions_moves_the_node_and_keeps_every_version(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n", filename="old-name.md")
        b = self.doc("SYN-1", "2", b"body B\n", filename="new-name.md")
        result = self.history()
        self.assertEqual((result["created"], result["revised"], result["moved"], result["blocked"]), (1, 1, 1, []))
        node = self.client().get_node(self.node_of(a))
        assert node is not None
        self.assertTrue(node.path.endswith("/new-name.md"))
        self.assertEqual(self.node_chain(node.id), [a.receipt["receipt_id"], b.receipt["receipt_id"]])
        client = self.client()
        self.history(client, from_seq=1, to_seq=2)
        self.assertEqual(self.content_writes(client), [])

    def test_a_changed_parent_path_moves_the_node_once_and_keeps_history(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        self.history()
        self.doc("SYN-1", "2", b"body B\n")
        result = self.history(parent_path="/synthetic-moved")
        self.assertEqual((result["revised"], result["moved"], result["created"]), (1, 1, 0))
        node = self.client().get_node(self.node_of(a))
        assert node is not None
        self.assertTrue(node.path.startswith("/synthetic-moved/jira/SYN-1--"))
        self.assertEqual(len(self.node_chain(node.id)), 2)

    def test_an_operator_relocated_node_keeps_its_place_across_history(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        self.history()
        node = self.client().get_node(self.node_of(a))
        assert node is not None
        self.client().ensure_dir("/operator-shelf")
        self.client().move(node.id, node.revision, "/operator-shelf/kept.md")
        self.doc("SYN-1", "2", b"body B\n")
        self.doc("SYN-1", "3", b"body C\n")
        client = self.client()
        result = self.history(client)
        self.assertEqual((result["revised"], result["moved"], result["blocked"]), (2, 0, []))
        self.assertNotIn("PATCH", [w[0] for w in client.writes])
        moved = self.client().get_node(node.id)
        assert moved is not None
        self.assertEqual(moved.path, "/operator-shelf/kept.md")

    def test_attachment_versions_follow_their_own_identity(self) -> None:
        one = self.doc("SYN-1", "1", b"body\n", attachments=(("att-1", "a.txt", b"first\n"),))
        two = self.doc("SYN-1", "2", b"body\n", attachments=(("att-1", "a.txt", b"second\n"),))
        result = self.history()
        self.assertEqual((result["created"], result["revised"], result["blocked"]), (2, 2, []))
        self.assertEqual(self.node_of(one, "att-att-1"), self.node_of(two, "att-att-1"))
        self.assertEqual(
            self.node_chain(self.node_of(one, "att-att-1"), "att-att-1"),
            [one.receipt["receipt_id"], two.receipt["receipt_id"]],
        )

    def test_a_removed_attachment_keeps_only_the_versions_it_was_observed_with(self) -> None:
        one = self.doc("SYN-1", "1", b"body\n", attachments=(("att-1", "a.txt", b"first\n"),))
        two = self.doc("SYN-1", "2", b"body\n")
        three = self.doc("SYN-1", "3", b"body three\n")
        self.history()
        att_node = self.node_of(one, "att-att-1")
        self.assertEqual(self.node_chain(att_node, "att-att-1"), [one.receipt["receipt_id"]])
        self.assertEqual(self.facts(two, "att-att-1"), [])
        self.assertEqual(self.facts(three, "att-att-1"), [])
        client = self.client()
        self.history(client, consumer="replayer")
        self.assertEqual(self.content_writes(client), [])
        self.assertEqual(self.node_chain(att_node, "att-att-1"), [one.receipt["receipt_id"]])

    def test_a_trashed_attachment_is_not_resurrected_by_a_replay(self) -> None:
        one = self.doc("SYN-1", "1", b"body\n", attachments=(("att-1", "a.txt", b"first\n"),))
        self.doc("SYN-1", "2", b"body two\n")
        self.history()
        self.trash(self.node_of(one, "att-att-1"))
        client = self.client()
        result = self.history(client, consumer="replayer")
        self.assertEqual(self.content_writes(client), [])
        self.assertEqual((result["created"], result["blocked"]), (0, []))
        self.assertGreaterEqual(result["skipped_trashed"], 1)

    def test_a_window_that_starts_after_the_first_revision_on_an_empty_vault_is_a_gap(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        self.doc("SYN-1", "2", b"body B\n")
        client = self.client()
        result = self.history(client, from_seq=2, to_seq=2)
        self.assertEqual(self.content_writes(client), [])
        self.assertEqual(result["history_gaps"], 1)
        self.assertEqual(self.facts(a), [])

    def test_a_replay_window_never_creates_a_removed_attachment_beside_a_newer_published_head(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n", attachments=(("att-1", "a.txt", b"first\n"),))
        b = self.doc("SYN-1", "2", b"body B\n")
        self.publish(consumer="latest-only")  # the vault holds B alone: the attachment was removed upstream
        client = self.client()
        result = self.history(client, consumer="late-backfill", from_seq=1, to_seq=1)
        self.assertEqual(self.content_writes(client), [])
        self.assertEqual(self.facts(a, "att-att-1"), [])
        self.assertEqual(self.head_hash(self.node_of(b)), self.sha(b))
        self.assertEqual(result["blocked"][0]["tag"], "primary")

    def test_original_primary_mode_replays_the_json_artifact_history(self) -> None:
        from collector.bucket import RenditionInput

        def revision(version: str, summary: str) -> StoredReceipt:
            data = json.dumps({"key": "SYN-1", "summary": summary}).encode()
            return self.bucket.record(
                connector="jira",
                origin_kind="declared-remote",
                system="jira",
                instance="https://synthetic.example.test",
                upstream_id="SYN-1",
                upstream_version=version,
                locator="https://synthetic.example.test/browse/SYN-1",
                artifact_bytes=data,
                artifact_filename="SYN-1.json",
                artifact_mime="application/json",
                renditions=[
                    RenditionInput(
                        role="markdown", data=f"# {summary}\n".encode(), filename="SYN-1.md", mime="text/markdown"
                    )
                ],
                handling=INTERNAL,
                metadata={"diff": {"classification": "material"}},
                observed_at="2026-12-09T10:00:00Z",
            )

        one, two = revision("1", "first"), revision("2", "second")
        result = self.history(primary_mode="original")
        self.assertEqual((result["created"], result["revised"], result["blocked"]), (1, 1, []))
        node = self.node_of(one)
        self.assertEqual(self.head_hash(node), self.sha(two))  # the JSON artifact, not the Markdown rendition
        self.assertEqual(self.node_chain(node), [one.receipt["receipt_id"], two.receipt["receipt_id"]])

    # -- policy modes ----------------------------------------------------------------------------------------
    def open_profile(self) -> None:
        self.profiles["alpha"] = _profile("restricted", True, ("CUI//SP-SYN",))
        self._write_profiles()

    def test_hold_mode_never_overtakes_an_earlier_held_revision_and_releases_in_order(self) -> None:
        self.open_profile()
        a = self.doc("SYN-1", "1", b"body A\n")
        b = self.doc("SYN-1", "2", b"body B\n", handling=RESTRICTED_CUI)
        c = self.doc("SYN-1", "3", b"body C\n")
        other = self.doc("SYN-2", "1", b"other\n")
        result = self.history(on_policy_violation="hold", target_floor=INTERNAL_FLOOR)
        self.assertEqual((result["created"], result["held"], result["held_behind"], result["blocked"]), (2, 1, 1, []))
        self.assertEqual(result["acked_seq"], 4)
        self.assertEqual(self.facts(b), [])
        self.assertEqual(self.facts(c), [])
        self.assertEqual(len(self.facts(other)), 1)
        self.assertEqual(self.node_chain(self.node_of(a)), [a.receipt["receipt_id"]])
        hold = json.loads((self.bucket.root / "state" / "docbank-holds" / f"{CONSUMER}.json").read_text())["items"]
        self.assertEqual([r["receipt_id"] for r in hold.values()], [b.receipt["receipt_id"]])
        quiet = self.client()
        self.history(quiet, on_policy_violation="hold", target_floor=INTERNAL_FLOOR)
        self.assertEqual(self.content_writes(quiet), [])
        released = self.history(on_policy_violation="hold", target_floor=OPEN_FLOOR)
        self.assertEqual((released["revised"], released["holds_released"], released["holds_outstanding"]), (2, 1, 0))
        ids = [x.receipt["receipt_id"] for x in (a, b, c)]
        self.assertEqual(self.node_chain(self.node_of(a)), ids)
        self.assertEqual(self.head_hash(self.node_of(a)), self.sha(c))

    def test_hold_on_the_first_revision_waits_for_the_floor_then_publishes_everything(self) -> None:
        self.open_profile()
        a = self.doc("SYN-1", "1", b"body A\n", handling=RESTRICTED_CUI)
        b = self.doc("SYN-1", "2", b"body B\n")
        first = self.history(on_policy_violation="hold", target_floor=INTERNAL_FLOOR)
        self.assertEqual((first["created"], first["held"], first["held_behind"]), (0, 1, 1))
        self.assertEqual((self.facts(a), self.facts(b)), ([], []))
        later = self.history(on_policy_violation="hold", target_floor=OPEN_FLOOR)
        self.assertEqual((later["created"], later["revised"], later["holds_released"]), (1, 1, 1))
        self.assertEqual(self.node_chain(self.node_of(a)), [a.receipt["receipt_id"], b.receipt["receipt_id"]])

    def test_refuse_mode_refuses_a_prohibited_revision_anywhere_in_the_history(self) -> None:
        self.open_profile()
        self.doc("SYN-1", "1", b"body A\n")
        self.doc("SYN-1", "2", b"body B\n", handling=RESTRICTED_CUI)
        client = self.client()
        with self.assertRaisesRegex(PublishError, "nothing written"):
            self.history(client, target_floor=INTERNAL_FLOOR)
        self.assertEqual(client.writes, [])
        self.assertEqual(self.acked(), 0)

    # -- interruption and dry run ----------------------------------------------------------------------------
    def test_a_lost_response_then_a_restart_publishes_each_version_once(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        b = self.doc("SYN-1", "2", b"body B\n")
        c = self.doc("SYN-1", "3", b"body C\n")
        flaky = self.client()
        flaky.lose_response = [("PUT", "nodes")]
        flaky.fail_puts = 0
        self.history(flaky)  # the first PUT commits and its response is lost; the run reconciles and continues
        node = self.node_of(a)
        self.assertEqual(self.node_chain(node), [x.receipt["receipt_id"] for x in (a, b, c)])
        again = self.client()
        self.history(again, from_seq=1, to_seq=3)
        self.assertEqual(self.content_writes(again), [])

    def test_a_crash_between_versions_resumes_with_only_the_missing_ones(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        b = self.doc("SYN-1", "2", b"body B\n")
        c = self.doc("SYN-1", "3", b"body C\n")
        dying = self.client()
        calls = {"n": 0}

        def die(method: str, path: str) -> None:
            calls["n"] += 1
            if method == "PUT":
                raise KeyboardInterrupt  # the process dies before the second version is written

        dying.on_write = die
        with self.assertRaises(KeyboardInterrupt):
            self.history(dying)
        self.assertEqual(self.acked(), 0)
        node = self.node_of(a)
        self.assertEqual(self.node_chain(node), [a.receipt["receipt_id"]])
        resumed = self.client()
        result = self.history(resumed)
        self.assertEqual((result["created"], result["revised"], result["blocked"]), (0, 2, []))
        self.assertEqual(self.node_chain(node), [x.receipt["receipt_id"] for x in (a, b, c)])
        self.assertEqual(result["acked_seq"], 3)

    def test_dropped_writes_leave_the_cursor_and_the_next_run_converges(self) -> None:
        a = self.doc("SYN-1", "1", b"body A\n")
        b = self.doc("SYN-1", "2", b"body B\n")
        flaky = self.client()
        flaky.fail_puts = 99
        with self.assertRaises(DocbankTransportError):
            self.history(flaky)
        self.assertEqual(self.acked(), 0)
        result = self.history()
        self.assertEqual((result["revised"], result["blocked"]), (1, []))
        self.assertEqual(self.node_chain(self.node_of(a)), [a.receipt["receipt_id"], b.receipt["receipt_id"]])

    def test_dry_run_plans_every_version_and_writes_nothing(self) -> None:
        self.doc("SYN-1", "1", b"body A\n")
        self.doc("SYN-1", "2", b"body B\n")
        self.doc("SYN-1", "3", b"body C\n")
        client = self.client()
        result = self.history(client, dry_run=True)
        self.assertEqual(client.writes, [])
        self.assertEqual([row["action"] for row in result["actions"]], ["create", "revise", "revise"])
        self.assertEqual([row["seq"] for row in result["actions"]], ["1", "2", "3"])
        self.assertEqual(self.acked(), 0)
        self.assertFalse(self.state_path.exists())
