"""Backend-neutral scenarios for `export docbank --on-policy-violation hold` (docs/docbank-policy-holds.md).

Run against the synthetic in-process vault (tests/test_docbank_holds.py, every CI run) and against a real docbank
daemon built from the pinned commit (tests/test_docbank_holds_contract.py). Synthetic receipts only. The fixtures are
borrowed from `DocbankScenarios` so this mixin adds no base scenarios of its own to either runner.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any
from unittest import mock

from docbank_scenarios import (
    CONSUMER,
    INTERNAL_FLOOR,
    OPEN_FLOOR,
    PARENT,
    RESTRICTED_CUI,
    DocbankScenarios,
    _profile,
)

from collector.bucket import BucketError, StoredReceipt
from collector.changes import load_consumer_state
from collector.docbank_client import DocbankTransportError
from collector.docbank_publish import PublishError, plan_files

HOLD = "hold"
ALL_TARGET_REASONS = {"target-cui": 1, "target-markings": 1, "target-source-scope": 1}


class HoldScenarios:
    vault_url: str
    vault_key: str

    # Fixtures only: DocbankScenarios also carries the base scenarios, which these runners must not repeat.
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
    def open_profile(self) -> None:
        """The profile admits restricted CUI, so only the declared target floor can refuse a receipt."""
        self.profiles["alpha"] = _profile("restricted", True, ("CUI//SP-SYN",))
        self._write_profiles()

    def hold(self, client: Any = None, **kwargs: Any) -> dict[str, Any]:
        kwargs.setdefault("on_policy_violation", HOLD)
        return self.publish(client, **kwargs)

    def prohibited(self, upstream_id: str, version: str, data: bytes, **kwargs: Any) -> StoredReceipt:
        return self.doc(upstream_id, version, data, handling=RESTRICTED_CUI, **kwargs)

    @property
    def holds_path(self) -> Any:
        return self.bucket.root / "state" / "docbank-holds" / f"{CONSUMER}.json"

    def holds(self) -> dict[str, Any]:
        if not self.holds_path.exists():
            return {}
        return json.loads(self.holds_path.read_text(encoding="utf-8"))["items"]

    def acked(self) -> int:
        return load_consumer_state(self.bucket, CONSUMER)["acked_seq"]

    def uploaded(self, stored: StoredReceipt) -> bool:
        return bool(self.facts(stored))

    # -- policy decisions ------------------------------------------------------------------------------------
    def test_refuse_stays_the_default_for_a_mixed_window(self) -> None:
        self.open_profile()
        allowed = self.doc("SYN-1", "1", b"ok\n")
        denied = self.prohibited("SYN-2", "1", b"controlled\n")
        for mode in ({}, {"on_policy_violation": "refuse"}):
            client = self.client()
            with self.assertRaisesRegex(PublishError, "nothing written"):
                self.publish(client, **mode)
            self.assertEqual(client.writes, [])
        self.assertEqual((self.acked(), self.holds(), self.holds_path.exists()), (0, {}, False))
        self.assertFalse(self.uploaded(allowed) or self.uploaded(denied))

    def test_hold_publishes_the_allowed_item_and_holds_the_denied_one(self) -> None:
        allowed = self.doc("SYN-1", "1", b"ok\n")
        denied = self.prohibited("SYN-2", "1", b"controlled\n", attachments=(("a1", "x.txt", b"att\n"),))
        result = self.hold(target_floor=INTERNAL_FLOOR)
        self.assertEqual((result["created"], result["held"], result["blocked"]), (1, 1, []))
        self.assertEqual(
            result["held_reasons"],
            ALL_TARGET_REASONS | {"profile-cui": 1, "profile-markings": 1, "profile-source-scope": 1},
        )
        self.assertEqual((result["holds_outstanding"], result["acked_seq"]), (1, 2))
        self.assertTrue(self.uploaded(allowed))
        self.assertFalse(self.uploaded(denied))  # no part of the prohibited receipt, attachment included
        self.assertEqual(self.facts(denied, "att-a1"), [])
        self.assertEqual(self.acked(), 2)

    def test_hold_record_is_private_minimal_and_free_of_handling_values(self) -> None:
        self.open_profile()
        denied = self.prohibited("SYN-2", "1", b"controlled\n")
        self.hold(target_floor=INTERNAL_FLOOR)
        self.assertEqual(self.holds_path.stat().st_mode & 0o777, 0o600)
        self.assertEqual(self.holds_path.parent.stat().st_mode & 0o777, 0o700)
        raw = self.holds_path.read_text(encoding="utf-8")
        for secret in ("SP-SYN", "SYN-2", "synthetic.example.test", "controlled", "restricted"):
            self.assertNotIn(secret, raw)
        (record,) = self.holds().values()
        self.assertEqual(
            set(record), {"seq", "receipt_id", "reasons", "held_at"}, "hold keeps the minimum per-item metadata"
        )
        self.assertEqual(
            (record["seq"], record["receipt_id"], record["reasons"]),
            (1, denied.receipt["receipt_id"], sorted(ALL_TARGET_REASONS)),
        )

    def test_the_profile_floor_alone_holds_an_item(self) -> None:
        denied = self.prohibited("SYN-1", "1", b"controlled\n")
        result = self.hold(target_floor=OPEN_FLOOR)
        self.assertEqual(result["held_reasons"], {"profile-cui": 1, "profile-markings": 1, "profile-source-scope": 1})
        self.assertFalse(self.uploaded(denied))
        self.assertEqual(self.acked(), 1)

    def test_both_floors_report_their_own_reasons(self) -> None:
        self.doc("SYN-1", "1", b"controlled\n", handling={**RESTRICTED_CUI, "markings": ["CUI//SP-SYN"]})
        result = self.hold(target_floor=INTERNAL_FLOOR)
        self.assertEqual(sum(1 for code in result["held_reasons"] if code.startswith("profile-")), 3)
        self.assertEqual(sum(1 for code in result["held_reasons"] if code.startswith("target-")), 3)

    def test_a_partial_prohibited_receipt_is_skipped_not_held(self) -> None:
        self.prohibited("SYN-1", "1", b"controlled\n", completeness="partial")
        result = self.hold(target_floor=OPEN_FLOOR)
        self.assertEqual((result["skipped_partial"], result["held"], self.holds()), (1, 0, {}))

    def test_a_replay_holds_without_persisting_or_acknowledging(self) -> None:
        self.open_profile()
        self.doc("SYN-1", "1", b"ok\n")
        self.prohibited("SYN-2", "1", b"controlled\n")
        result = self.hold(target_floor=INTERNAL_FLOOR, from_seq=1, to_seq=2)
        self.assertEqual((result["created"], result["held"]), (1, 1))
        self.assertNotIn("acked_seq", result)
        self.assertEqual((self.acked(), self.holds_path.exists()), (0, False))

    def test_a_replay_withholds_an_older_event_while_a_newer_one_of_the_item_is_held(self) -> None:
        self.open_profile()
        self.doc("SYN-1", "1", b"old body\n")
        self.prohibited("SYN-1", "2", b"controlled\n")
        self.hold(target_floor=INTERNAL_FLOOR, from_seq=2, to_seq=2)  # replays never persist, so hold for real:
        self.assertEqual(self.holds(), {})
        self.hold(target_floor=INTERNAL_FLOOR)
        self.assertEqual(len(self.holds()), 1)
        client = self.client()
        replay = self.hold(client, target_floor=INTERNAL_FLOOR, from_seq=1, to_seq=1)
        self.assertEqual((client.writes, replay["created"], replay["held"]), ([], 0, 1))

    # -- continuation and reconsideration --------------------------------------------------------------------
    def test_repeated_holds_write_nothing_and_keep_the_record(self) -> None:
        self.open_profile()
        self.prohibited("SYN-1", "1", b"controlled\n")
        self.hold(target_floor=INTERNAL_FLOOR)
        before = self.holds_path.read_bytes()
        client = self.client()
        again = self.hold(client, target_floor=INTERNAL_FLOOR)
        self.assertEqual((client.writes, again["held"], again["holds_outstanding"], again["events"]), ([], 1, 1, 1))
        self.assertEqual((again["created"], again["blocked"], again["published"]), (0, [], True))
        self.assertEqual(self.holds_path.read_bytes(), before)  # same record, same first-held time
        self.assertEqual(self.acked(), 1)

    def test_a_later_permitted_retry_publishes_with_no_new_events(self) -> None:
        self.open_profile()
        denied = self.prohibited("SYN-1", "1", b"controlled\n")
        self.hold(target_floor=INTERNAL_FLOOR)
        client = self.client()
        released = self.hold(client, target_floor=OPEN_FLOOR)
        self.assertEqual((released["created"], released["held"], released["holds_released"]), (1, 0, 1))
        self.assertEqual((released["holds_outstanding"], self.holds(), self.acked()), (0, {}, 1))
        self.assertTrue(self.uploaded(denied))
        writes = list(client.writes)
        self.hold(client, target_floor=OPEN_FLOOR)
        self.assertEqual(client.writes, writes)  # nothing duplicated once released

    def test_the_hold_survives_a_floor_that_still_does_not_cover_it(self) -> None:
        self.open_profile()
        self.prohibited("SYN-1", "1", b"controlled\n")
        self.hold(target_floor=INTERNAL_FLOOR)
        scope_only = INTERNAL_FLOOR.__class__("restricted", False, ())
        result = self.hold(target_floor=scope_only)
        self.assertEqual((result["held"], result["held_reasons"]), (1, {"target-cui": 1, "target-markings": 1}))
        self.assertEqual(sorted(next(iter(self.holds().values()))["reasons"]), ["target-cui", "target-markings"])

    def test_a_newer_allowed_revision_supersedes_the_held_one(self) -> None:
        self.open_profile()
        held = self.prohibited("SYN-1", "1", b"controlled\n")
        self.hold(target_floor=INTERNAL_FLOOR)
        newer = self.doc("SYN-1", "2", b"cleaned body\n")
        result = self.hold(target_floor=INTERNAL_FLOOR)
        self.assertEqual((result["created"], result["held"], result["holds_superseded"]), (1, 0, 1))
        self.assertEqual((self.holds(), self.acked()), ({}, 2))
        self.assertTrue(self.uploaded(newer))
        self.assertFalse(self.uploaded(held))  # the held revision never reaches the vault, even once permitted
        client = self.client()
        self.hold(client, target_floor=OPEN_FLOOR)
        self.assertEqual(client.writes, [])  # the superseded hold cannot publish its stale revision later

    def test_a_newer_skipped_revision_supersedes_the_hold_and_the_old_one_is_never_published(self) -> None:
        self.open_profile()
        held = self.prohibited("SYN-1", "1", b"controlled\n")
        self.hold(target_floor=INTERNAL_FLOOR)
        self.doc("SYN-1", "2", b"partial scan\n", completeness="partial")
        client = self.client()
        result = self.hold(client, target_floor=INTERNAL_FLOOR)
        self.assertEqual((result["skipped_partial"], result["holds_superseded"], result["acked_seq"]), (1, 1, 2))
        self.assertEqual(self.holds(), {})
        later = self.hold(client, target_floor=OPEN_FLOOR)  # widened floor, empty feed
        self.assertEqual((later.get("created", 0), later.get("held", 0), client.writes), (0, 0, []))
        self.assertFalse(self.uploaded(held))  # revision 1 is obsolete once revision 2 was observed

    def test_a_newer_prohibited_revision_moves_the_hold_forward(self) -> None:
        self.open_profile()
        self.prohibited("SYN-1", "1", b"controlled one\n")
        self.hold(target_floor=INTERNAL_FLOOR)
        second = self.prohibited("SYN-1", "2", b"controlled two\n")
        result = self.hold(target_floor=INTERNAL_FLOOR)
        self.assertEqual((result["held"], result["holds_superseded"], result["holds_outstanding"]), (1, 0, 1))
        (record,) = self.holds().values()
        self.assertEqual((record["seq"], record["receipt_id"]), (2, second.receipt["receipt_id"]))

    def test_a_held_revision_never_rolls_the_vault_back_or_forward_by_itself(self) -> None:
        self.open_profile()
        first = self.doc("SYN-1", "1", b"published body\n")
        self.hold(target_floor=INTERNAL_FLOOR)
        node_id = self.facts(first)[0]["node_id"]
        second = self.prohibited("SYN-1", "2", b"controlled\n")
        client = self.client()
        result = self.hold(client, target_floor=INTERNAL_FLOOR)
        self.assertEqual((result["held"], client.writes), (1, []))
        self.assertTrue(self.facts(first)[0]["active"])
        later = self.hold(client, target_floor=OPEN_FLOOR)
        self.assertEqual((later["revised"], later["created"], later["holds_released"]), (1, 0, 1))
        self.assertEqual(self.facts(second)[0]["node_id"], node_id)  # one node, revised in order

    def test_an_item_with_an_allowed_and_a_prohibited_event_in_one_window_publishes_neither(self) -> None:
        self.open_profile()
        first = self.doc("SYN-1", "1", b"old body\n")
        self.prohibited("SYN-1", "2", b"controlled\n")
        result = self.hold(target_floor=INTERNAL_FLOOR)
        self.assertEqual((result["created"], result["held"]), (0, 1))
        self.assertFalse(self.uploaded(first))  # the older revision would be stale publication

    # -- dry run ---------------------------------------------------------------------------------------------
    def test_dry_run_reports_holds_but_writes_and_persists_nothing(self) -> None:
        self.open_profile()
        self.doc("SYN-1", "1", b"ok\n")
        self.prohibited("SYN-2", "1", b"controlled\n")
        client = self.client()
        result = self.hold(client, target_floor=INTERNAL_FLOOR, dry_run=True)
        self.assertEqual((client.writes, result["held"], result["published"]), ([], 1, False))
        self.assertEqual((self.acked(), self.holds_path.exists()), (0, False))
        self.assertEqual([a["action"] for a in result["actions"]], ["create"])

    def test_dry_run_reconsideration_leaves_the_holds_untouched(self) -> None:
        self.open_profile()
        self.prohibited("SYN-1", "1", b"controlled\n")
        self.hold(target_floor=INTERNAL_FLOOR)
        before = self.holds_path.read_bytes()
        client = self.client()
        result = self.hold(client, target_floor=OPEN_FLOOR, dry_run=True)
        self.assertEqual((client.writes, [a["action"] for a in result["actions"]]), ([], ["create"]))
        self.assertEqual((self.holds_path.read_bytes(), self.acked()), (before, 1))

    # -- interruption ----------------------------------------------------------------------------------------
    def test_interruption_before_holds_are_saved_loses_nothing(self) -> None:
        self.open_profile()
        allowed = self.doc("SYN-1", "1", b"ok\n")
        denied = self.prohibited("SYN-2", "1", b"controlled\n")
        with mock.patch("collector.docbank_publish.save_holds", side_effect=OSError("interrupted")):
            with self.assertRaises(OSError):
                self.hold(target_floor=INTERNAL_FLOOR)
        self.assertEqual((self.acked(), self.holds_path.exists()), (0, False))  # not advanced past the held event
        client = self.client()
        result = self.hold(client, target_floor=INTERNAL_FLOOR)
        self.assertEqual((result["created"], result["held"], result["acked_seq"]), (1, 1, 2))
        self.assertEqual(len([w for w in client.writes if w[0] == "POST"]), 1)  # the allowed file, once
        self.assertTrue(self.uploaded(allowed))
        self.assertFalse(self.uploaded(denied))
        self.assertEqual(len(self.holds()), 1)

    def test_interruption_after_holds_are_saved_but_before_the_ack_keeps_the_hold(self) -> None:
        self.open_profile()
        self.doc("SYN-1", "1", b"ok\n")
        self.prohibited("SYN-2", "1", b"controlled\n")
        with mock.patch("collector.docbank_publish.ack_consumer", side_effect=OSError("interrupted")):
            with self.assertRaises(OSError):
                self.hold(target_floor=INTERNAL_FLOOR)
        self.assertEqual((self.acked(), len(self.holds())), (0, 1))
        client = self.client()
        result = self.hold(client, target_floor=INTERNAL_FLOOR)
        self.assertEqual((result["held"], result["acked_seq"], client.writes), (1, 2, []))
        self.assertEqual((self.acked(), len(self.holds())), (2, 1))

    def test_interruption_after_the_ack_keeps_the_hold_for_reconsideration(self) -> None:
        self.open_profile()
        denied = self.prohibited("SYN-1", "1", b"controlled\n")
        self.hold(target_floor=INTERNAL_FLOOR)
        self.assertEqual((self.acked(), len(self.holds())), (1, 1))
        # A fresh process finds the window already acknowledged yet still sees and reconsiders the hold.
        client = self.client()
        result = self.hold(client, target_floor=OPEN_FLOOR)
        self.assertEqual((result["created"], result["holds_released"]), (1, 1))
        self.assertTrue(self.uploaded(denied))

    def test_interruption_between_publish_and_release_converges_without_a_duplicate(self) -> None:
        self.open_profile()
        denied = self.prohibited("SYN-1", "1", b"controlled\n")
        self.hold(target_floor=INTERNAL_FLOOR)
        with mock.patch("collector.docbank_publish.save_holds", side_effect=OSError("interrupted")):
            with self.assertRaises(OSError):
                self.hold(target_floor=OPEN_FLOOR)
        self.assertTrue(self.uploaded(denied))  # published; the hold record is still there
        self.assertEqual(len(self.holds()), 1)
        client = self.client()
        result = self.hold(client, target_floor=OPEN_FLOOR)
        self.assertEqual(
            (result["unchanged"], result["created"], result["holds_released"], client.writes), (1, 0, 1, [])
        )
        self.assertEqual(self.holds(), {})

    # -- write failures --------------------------------------------------------------------------------------
    def test_a_blocked_write_is_reported_apart_from_holds_and_blocks_the_ack(self) -> None:
        self.open_profile()
        blocked = self.doc("SYN-1", "1", b"ok\n")
        self.prohibited("SYN-2", "1", b"controlled\n")
        parent, name = plan_files(blocked.receipt, PARENT)[0].path.rsplit("/", 1)
        other = b"someone else's document\n"
        foreign = self.client()
        foreign.ensure_dir(parent)
        foreign.upload(
            parent,
            name,
            other,
            hashlib.sha256(other).hexdigest(),
            "text/markdown",
            {"source_kind": "other.app/v1", "source_description": "x-1", "original_path": "origin://other/x-1"},
        )
        result = self.hold(target_floor=INTERNAL_FLOOR)
        self.assertEqual((len(result["blocked"]), result["held"], result["published"]), (1, 1, False))
        self.assertNotIn("acked_seq", result)
        self.assertEqual(self.acked(), 0)
        self.assertEqual(len(self.holds()), 1)  # the hold is recorded; the window stays unacknowledged

    def test_a_dropped_write_stops_the_run_without_ack_and_a_retry_completes(self) -> None:
        self.open_profile()
        first = self.doc("SYN-1", "1", b"v1\n")
        self.hold(target_floor=INTERNAL_FLOOR)
        self.doc("SYN-1", "2", b"v2\n")
        self.prohibited("SYN-2", "1", b"controlled\n")
        flaky = self.client()
        flaky.fail_puts = 99
        with self.assertRaises(DocbankTransportError):
            self.hold(flaky, target_floor=INTERNAL_FLOOR)
        self.assertEqual(self.acked(), 1)
        self.assertEqual(len(self.holds()), 1)  # recorded before the failed write: not lost
        result = self.hold(target_floor=INTERNAL_FLOOR)
        self.assertEqual((result["revised"], result["held"], result["acked_seq"]), (1, 1, 3))
        self.assertFalse(self.facts(first)[0]["active"])  # superseded exactly once, in order

    # -- invalid state ---------------------------------------------------------------------------------------
    def _plant(self, payload: Any) -> None:
        self.holds_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.holds_path.write_text(payload if isinstance(payload, str) else json.dumps(payload), encoding="utf-8")
        self.holds_path.chmod(0o600)

    def test_invalid_hold_state_fails_closed_before_any_write(self) -> None:
        self.doc("SYN-1", "1", b"ok\n")
        valid = {"schema": "collector.docbank-holds/v1", "consumer": CONSUMER}
        bad_payloads = [
            "{not json",
            {**valid, "items": []},
            {**valid, "schema": "other/v1", "items": {}},
            {**valid, "consumer": "someone-else", "items": {}},
            {
                **valid,
                "items": {"k" * 24: {"seq": 99, "receipt_id": "rcpt-" + "0" * 24, "reasons": [], "held_at": "x"}},
            },
            {
                **valid,
                "items": {"k" * 24: {"seq": 1, "receipt_id": "rcpt-" + "0" * 24, "reasons": ["bogus"], "held_at": "x"}},
            },
            {
                **valid,
                "items": {
                    "k" * 24: {"seq": 1, "receipt_id": "rcpt-" + "0" * 24, "reasons": ["target-cui"], "held_at": "x"}
                },
            },
        ]
        for payload in bad_payloads:
            self._plant(payload)
            client = self.client()
            with self.assertRaises(PublishError, msg=str(payload)):
                self.hold(client)
            self.assertEqual((client.writes, self.acked()), ([], 0))

    def test_a_symlinked_holds_file_is_refused(self) -> None:
        self.doc("SYN-1", "1", b"ok\n")
        real = self.root / "elsewhere.json"
        real.write_text("{}")
        self.holds_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.holds_path.symlink_to(real)
        with self.assertRaisesRegex(BucketError, "symlink"):
            self.hold()

    # -- modes -----------------------------------------------------------------------------------------------
    def test_refuse_mode_still_refuses_while_a_hold_is_unresolved_and_releases_it_once_permitted(self) -> None:
        self.open_profile()
        denied = self.prohibited("SYN-1", "1", b"controlled\n")
        self.hold(target_floor=INTERNAL_FLOOR)
        client = self.client()
        with self.assertRaisesRegex(PublishError, "nothing written"):
            self.publish(client, target_floor=INTERNAL_FLOOR)
        self.assertEqual((client.writes, len(self.holds())), ([], 1))
        released = self.publish(client, target_floor=OPEN_FLOOR)
        self.assertEqual((released["created"], released["holds_released"], self.holds()), (1, 1, {}))
        self.assertTrue(self.uploaded(denied))

    def test_refuse_runs_are_unchanged_when_no_hold_was_ever_recorded(self) -> None:
        self.doc("SYN-1", "1", b"ok\n")
        result = self.publish()
        self.assertEqual((result["created"], result["held"], result["holds_outstanding"]), (1, 0, 0))
        self.assertFalse(self.holds_path.exists())

    def test_an_unknown_mode_is_rejected(self) -> None:
        self.doc("SYN-1", "1", b"ok\n")
        with self.assertRaisesRegex(PublishError, "on-policy-violation"):
            self.publish(on_policy_violation="skip")
