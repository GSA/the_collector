#!/usr/bin/env python3
"""Eval: baseline (no adoption) vs legacy-checkpoint adoption for `collector export docbank`, scratch daemon only.

Usage: COLLECTOR_DOCBANK_BIN=$(python3 scripts/build_scratch_docbank.py) PYTHONPATH=src:tests \
       python3 scripts/eval_docbank_legacy.py

Builds one synthetic bucket (a legacy primary with an attachment, a JSON original with a Markdown rendition,
a later revision of the legacy item, a policy-held item) and a synthetic legacy checkpoint, then runs each arm in its
own throwaway daemon (loopback, private HOME/vault/API key). `baseline` publishes natively with no adoption;
`adopted` verifies, adopts, then publishes. Prints aggregate counts only: nodes and versions per file, duplicates, the
node the next revision landed on, held and eligible counts, replay writes, refusals and an interrupted adoption. It
never contacts a live instance and never reads a real checkpoint or cursor.
See docs/docbank-legacy-adoption.md.
"""

from __future__ import annotations

import json
import sys
from typing import Any

from docbank_legacy_scenarios import JSON_BYTES, MD_BYTES
from docbank_scenarios import CONSUMER, INTERNAL, RESTRICTED_CUI
from test_docbank_contract import BINARY
from test_docbank_legacy_contract import PinnedDocbankLegacyTests

from collector.bucket import RenditionInput
from collector.docbank_publish import save_legacy_marker

SOURCE = "collector.receipt/v1"


class Case(PinnedDocbankLegacyTests):
    def runTest(self) -> None:  # unittest requires a method; scenarios are driven below
        raise NotImplementedError


def build(case: Case) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Legacy: SYN-1 (+attachment), SYN-2, SYN-5 JSON original. Native later: SYN-1 v2, SYN-3, SYN-4 (held)."""
    case.mode = "original"
    case.profiles["alpha"]["handling"] = {"source_scope": "restricted", "cui": True, "markings": ["CUI//SP-SYN"]}
    case._write_profiles()
    json_item = case.bucket.record(
        connector="jira", origin_kind="declared-remote", system="jira", instance="https://synthetic.example.test",
        upstream_id="SYN-5", upstream_version="1", locator="https://synthetic.example.test/browse/SYN-5",
        artifact_bytes=JSON_BYTES, artifact_filename="SYN-5.json", artifact_mime="application/json",
        renditions=[RenditionInput(role="markdown", data=MD_BYTES, filename="SYN-5.md", mime="text/markdown")],
        handling=INTERNAL, observed_at="2026-12-09T10:00:00Z",
    )  # fmt: skip
    item = {
        "syn1": case.doc("SYN-1", "1", b"body A\n", attachments=(("att-1", "a.txt", b"first\n"),)),
        "syn2": case.doc("SYN-2", "1", b"plain markdown\n"),
        "syn5": json_item,
    }
    rows = [
        case.legacy_put(item["syn1"]),
        case.legacy_put(item["syn1"], tag="att-att-1"),
        case.legacy_put(item["syn2"]),
        case.legacy_put(item["syn5"]),
    ]
    item["syn1_v2"] = case.doc("SYN-1", "2", b"body B\n", attachments=(("att-1", "a.txt", b"first\n"),))
    item["syn3"] = case.doc("SYN-3", "1", b"never published\n")
    item["syn4_held"] = case.doc("SYN-4", "1", b"restricted\n", handling=RESTRICTED_CUI)
    return item, rows


def inventory(case: Case, item: dict[str, Any]) -> dict[str, Any]:
    """Nodes and versions per upstream file across every receipt of it (bare legacy and tagged facts alike)."""
    client = case.client()
    files: dict[tuple[str, str], dict[str, set[Any]]] = {}
    per_receipt_file: dict[tuple[str, str], int] = {}  # facts per (receipt, file): more than one is a duplicate version
    for stored in item.values():
        upstream = stored.receipt["origin"]["upstream_id"]
        for tag in ("primary", *(f"att-{a['attachment_id']}" for a in stored.receipt["attachments"])):
            found = client.find_versions(SOURCE, f"{stored.receipt['receipt_id']}#{tag}")
            if tag == "primary":
                found += client.find_versions(SOURCE, stored.receipt["receipt_id"])
            per_receipt_file[(stored.receipt["receipt_id"], tag)] = len({f["provenance_identity"] for f in found})
            entry = files.setdefault((upstream, tag), {"nodes": set(), "versions": set()})
            entry["nodes"].update(f["node_id"] for f in found)
            entry["versions"].update(f["provenance_identity"] for f in found)
    return {
        "nodes": len({n for e in files.values() for n in e["nodes"]}),
        "versions": sum(len(e["versions"]) for e in files.values()),
        "published_files": sum(1 for e in files.values() if e["nodes"]),
        "files_on_more_than_one_node": sum(1 for e in files.values() if len(e["nodes"]) > 1),
        "duplicate_nodes": sum(max(len(e["nodes"]) - 1, 0) for e in files.values()),
        "nodes_per_file": {f"{u}/{t}": len(e["nodes"]) for (u, t), e in sorted(files.items())},
        "duplicate_versions": sum(max(n - 1, 0) for n in per_receipt_file.values()),
    }


def arm(name: str) -> dict[str, Any]:
    case = Case()
    case.setUp()
    try:
        item, rows = build(case)
        kwargs = {"on_policy_violation": "hold", "primary_mode": "original"}
        out: dict[str, Any] = {}
        if name == "adopted":
            case.write_checkpoint(rows)
            pre = case.adopt(case.client(), **kwargs)
            out["preflight"] = {
                "rows": pre["rows"], "adoptable": pre["adoptable"], "mismatches": len(pre["mismatches"]),
                "planned_creates": pre["native"]["created"], "planned_revisions": pre["native"]["revised"],
                "planned_holds": pre["native"]["held"],
            }  # fmt: skip
            # Safe interruption: the marker is durable but the state is not; applying twice converges.
            marker = {"schema": "collector.docbank-legacy/v1", "consumer": CONSUMER, "vault_id": pre["vault_id"]}
            save_legacy_marker(case.bucket, CONSUMER, marker)
            first = case.adopt(case.client(), apply=True, **kwargs)
            second = case.adopt(case.client(), apply=True, **kwargs)
            out["apply"] = {
                "adopted": first["adopted"], "reapply_adopted": second["adopted"],
                "reapply_already_adopted": second["already_adopted"],
            }  # fmt: skip
        run = case.publish(case.client(), **kwargs)
        replay = case.client()
        again = case.publish(replay, **kwargs)
        out["run"] = {k: run[k] for k in ("created", "revised", "adopted", "held", "holds_outstanding")}
        out["run"]["blocked"] = len(run["blocked"])
        out["replay_content_writes"] = len(case.content_writes(replay))
        out["replay_held"] = again["held"]
        out["acked_seq"] = case.acked()
        out.update(inventory(case, item))
        head = case.client().get_node(rows[0]["node_id"])
        out["next_revision_on_original_node"] = (
            head is not None and head.blob_hash == item["syn1_v2"].receipt["artifact"]["sha256"]
        )
        return out
    finally:
        case.doCleanups()


def refusals() -> dict[str, Any]:
    case = Case()
    case.setUp()
    try:
        stored = case.doc("SYN-1", "1", b"body A\n")
        row = case.legacy_put(stored)
        results = {}
        for label, bad in {
            "wrong_vault": {"target_uid": "00000000-0000-4000-8000-0000000000ff"},
            "different_bytes": {"sha256": "0" * 64},
            "wrong_locator": {"origin": "https://elsewhere.example.test/x"},
            "wrong_version": {"version_id": "00000000-0000-4000-8000-000000009999"},
        }.items():
            report = case.adopt(case.client(), rows=[{**row, **bad}], apply=True, primary_mode="original")
            results[label] = {"mismatches": len(report["mismatches"]), "adopted_state": report["adopted_state"]}
        results["duplicate_row"] = {
            "mismatches": len(case.adopt(case.client(), rows=[row, dict(row)], apply=True)["mismatches"])
        }
        return results
    finally:
        case.doCleanups()


def main() -> int:
    if not BINARY:
        print("set COLLECTOR_DOCBANK_BIN to a binary from scripts/build_scratch_docbank.py", file=sys.stderr)
        return 2
    print(
        json.dumps(
            {"baseline": arm("baseline"), "adopted": arm("adopted"), "refusals": refusals()}, indent=2, sort_keys=True
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
