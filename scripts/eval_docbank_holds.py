#!/usr/bin/env python3
"""Eval: before (`--on-policy-violation refuse`) and after (`hold`) for `collector export docbank`, scratch daemon only.

Usage: COLLECTOR_DOCBANK_BIN=$(python3 scripts/build_scratch_docbank.py) PYTHONPATH=src:tests \
       python3 scripts/eval_docbank_holds.py

Every scenario and mode runs in its own throwaway daemon (loopback, private HOME/vault/API key) with a synthetic bucket
holding one allowed and one prohibited receipt (plus the variation named by the scenario). It prints, per scenario and
mode: whether the run was refused, the vault files of allowed and prohibited receipts, HTTP content writes, the
acknowledged seq, and outstanding holds. `disallowed_uploads` must always be 0. It never contacts a live instance and
never reads or moves a real cursor. See docs/docbank-policy-holds.md.
"""

from __future__ import annotations

import json
import sys
from collections.abc import Callable
from typing import Any
from unittest import mock

from docbank_scenarios import INTERNAL_FLOOR, OPEN_FLOOR, RESTRICTED_CUI
from test_docbank_contract import BINARY
from test_docbank_holds_contract import PinnedDocbankHoldTests

from collector.docbank_client import DocbankTransportError
from collector.docbank_publish import PublishError


class Case(PinnedDocbankHoldTests):
    def runTest(self) -> None:  # unittest requires a method; scenarios are driven below
        raise NotImplementedError

    def mode_kwargs(self, mode: str) -> dict[str, Any]:
        return {"on_policy_violation": mode}

    def attempt(self, mode: str, client: Any = None, **kwargs: Any) -> dict[str, Any]:
        client = client or self.client()
        outcome: dict[str, Any] = {}
        try:
            report = self.publish(client, **self.mode_kwargs(mode), **kwargs)
            outcome = {
                "refused": False,
                "held": report["held"],
                "released": report["holds_released"],
                "blocked": len(report["blocked"]),
                "run_acked": "acked_seq" in report,
            }
        except PublishError:
            outcome = {"refused": True}
        except (OSError, DocbankTransportError) as exc:
            outcome = {"interrupted": type(exc).__name__}
        outcome["content_writes"] = len([w for w in client.writes if w[1] != "/path/mkdir"])
        return outcome

    def state(self, allowed: list[Any], prohibited: list[Any], *, final_floor_permits: bool) -> dict[str, Any]:
        uploaded_prohibited = sum(self.uploaded(r) for r in prohibited)
        return {
            "allowed_uploaded": sum(self.uploaded(r) for r in allowed),
            "prohibited_uploaded": uploaded_prohibited,
            # an upload is disallowed only when the floor in effect at the last run still prohibits the receipt
            "disallowed_uploads": 0 if final_floor_permits else uploaded_prohibited,
            "acked_seq": self.acked(),
            "holds_outstanding": len(self.holds()),
        }


def scenario(name: str, mode: str) -> dict[str, Any]:
    case = Case()
    case.setUp()
    try:
        case.open_profile()
        allowed = [case.doc("SYN-1", "1", b"allowed body\n")]
        prohibited = [case.prohibited("SYN-2", "1", b"controlled body\n")]
        runs: list[dict[str, Any]] = []
        permits_at_end = name in ("later_permitted_retry_empty_feed", "interruption_after_ack")
        step: Callable[..., dict[str, Any]] = case.attempt
        if name == "mixed_window":
            runs.append(step(mode, target_floor=INTERNAL_FLOOR))
        elif name == "both_floor_failures":
            prohibited.append(
                case.doc("SYN-3", "1", b"scope body\n", handling={**RESTRICTED_CUI, "markings": ["CUI//SP-SYN"]})
            )
            case.profiles["alpha"]["handling"] = {"source_scope": "internal", "cui": False, "markings": []}
            case._write_profiles()
            runs.append(step(mode, target_floor=OPEN_FLOOR))  # profile floor fails; target would allow
            case.open_profile()
            runs.append(step(mode, target_floor=INTERNAL_FLOOR))  # target floor fails; profile would allow
        elif name == "repeated_refusal":
            runs += [step(mode, target_floor=INTERNAL_FLOOR) for _ in range(3)]
        elif name == "later_permitted_retry_empty_feed":
            runs.append(step(mode, target_floor=INTERNAL_FLOOR))
            runs.append(step(mode, target_floor=OPEN_FLOOR))
        elif name == "newer_revision_during_hold":
            runs.append(step(mode, target_floor=INTERNAL_FLOOR))
            allowed.append(case.doc("SYN-2", "2", b"cleaned body\n"))
            runs.append(step(mode, target_floor=INTERNAL_FLOOR))
        elif name == "interruption_before_hold_saved":
            with mock.patch("collector.docbank_publish.save_holds", side_effect=OSError("interrupted")):
                runs.append(step(mode, target_floor=INTERNAL_FLOOR))
            runs.append(step(mode, target_floor=INTERNAL_FLOOR))
        elif name == "interruption_after_hold_saved_before_ack":
            with mock.patch("collector.docbank_publish.ack_consumer", side_effect=OSError("interrupted")):
                runs.append(step(mode, target_floor=INTERNAL_FLOOR))
            runs.append(step(mode, target_floor=INTERNAL_FLOOR))
        elif name == "interruption_after_ack":
            runs.append(step(mode, target_floor=INTERNAL_FLOOR))
            runs.append(step(mode, target_floor=OPEN_FLOOR))
        elif name == "write_failure":
            case.publish(from_seq=1, to_seq=1, target_floor=INTERNAL_FLOOR)  # SYN-1 v1 durable (replay: no ack)
            allowed.append(case.doc("SYN-1", "2", b"allowed body v2\n"))
            flaky = case.client()
            flaky.fail_puts = 99
            runs.append(step(mode, flaky, target_floor=INTERNAL_FLOOR))
            runs.append(step(mode, target_floor=INTERNAL_FLOOR))
        else:
            raise SystemExit(f"unknown scenario {name}")
        return {"runs": runs, **case.state(allowed, prohibited, final_floor_permits=permits_at_end)}
    finally:
        case.doCleanups()


SCENARIOS = (
    "mixed_window",
    "both_floor_failures",
    "repeated_refusal",
    "later_permitted_retry_empty_feed",
    "newer_revision_during_hold",
    "interruption_before_hold_saved",
    "interruption_after_hold_saved_before_ack",
    "interruption_after_ack",
    "write_failure",
)


def main() -> int:
    if not BINARY:
        print("set COLLECTOR_DOCBANK_BIN to a binary from scripts/build_scratch_docbank.py", file=sys.stderr)
        return 2
    results = {name: {mode: scenario(name, mode) for mode in ("refuse", "hold")} for name in SCENARIOS}
    print(json.dumps(results, indent=1, sort_keys=True))
    bad = [(n, m) for n, r in results.items() for m, v in r.items() if v["disallowed_uploads"]]
    if bad:
        print(f"DISALLOWED UPLOADS: {bad}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
