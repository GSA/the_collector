#!/usr/bin/env python3
"""Eval: default (prose) vs `--primary-mode original` in `collector export docbank`, on an isolated scratch daemon.

Usage: COLLECTOR_DOCBANK_BIN=$(python3 scripts/build_scratch_docbank.py) PYTHONPATH=src:tests \
       python3 scripts/eval_docbank_primary_mode.py

Builds one synthetic bucket (JSON with a different Markdown rendition, structured-only JSON, binary, plain Markdown, an
item with attachments, a partial receipt, a non-retained reference) and publishes it twice, each time into its own
throwaway daemon (loopback, private HOME/vault/API key): once per mode. Prints, per mode and item, the hash, filename,
size and MIME the vault holds, node count, version count, the writes of a replay and the acknowledged cursor. Then runs
the refusal cases (a prohibited receipt, a mode switch on existing state, a new consumer on a target holding the other
mode's bytes). It never contacts a live instance and never reads or moves a real cursor.
"""

from __future__ import annotations

import json
import sys
from typing import Any

from docbank_scenarios import CONSUMER
from test_docbank_contract import BINARY
from test_docbank_primary_mode import PinnedDaemonPrimaryModeTests

from collector.bucket import AttachmentInput, receipt_upstream_key
from collector.changes import load_consumer_state
from collector.docbank_primary import select_primary
from collector.docbank_publish import PublishError, load_publish_state, plan_files


class Eval(PinnedDaemonPrimaryModeTests):
    def runTest(self) -> None:  # unittest requires a method; scenarios are driven below
        raise NotImplementedError


def build(case: Eval) -> dict[str, Any]:
    items = {
        "json+markdown": case.json_with_markdown("SYN-1"),
        "structured-only": case.structured_only("REC-1"),
        "binary": case.binary("BIN-1"),
        "plain-markdown": case.doc("SYN-2", "1", b"# plain\n"),
        "attachments": case.json_with_markdown(
            "SYN-3",
            attachments=[
                AttachmentInput("att-1", "one.txt", b"first\n", "text/plain"),
                AttachmentInput("att-1", "two.txt", b"second\n", "text/plain"),
            ],
        ),
    }
    case.json_with_markdown("SYN-4", completeness="partial")
    return items


def run_mode(mode: str) -> dict[str, Any]:
    case = Eval()
    case.setUp()
    try:
        items = build(case)
        first, replay = case.client(), case.client()
        report = case.publish(first, primary_mode=mode)
        again = case.publish(replay, primary_mode=mode)
        files = load_publish_state(case.bucket, CONSUMER)["items"]
        held: dict[str, Any] = {}
        for name, stored in items.items():
            state = files.get(receipt_upstream_key(stored.receipt), {}).get("files", {})
            primary = state.get("primary")
            row: dict[str, Any] = {"files": len(state)}
            if primary:
                spec = next(f for f in plan_files(stored.receipt, "/", 0, mode) if f.tag == "primary")
                row.update(
                    sha256=primary["sha256"][:12],
                    filename=primary["path"].rsplit("/", 1)[1],
                    mime=spec.ref["mime"],
                    size=spec.ref["byte_length"],
                    node=primary["node_id"],
                    versions=len(case.facts(stored)),
                )
            held[name] = row
        return {
            "published": {k: report[k] for k in ("created", "skipped_no_files", "skipped_partial", "blocked")},
            "replay_http_writes": len([w for w in replay.writes if w[1] != "/path/mkdir"]),
            "replay_published": again["published"],
            "first_run_writes": len([w for w in first.writes if w[1] != "/path/mkdir"]),
            "acked_seq": load_consumer_state(case.bucket, CONSUMER)["acked_seq"],
            "items": held,
        }
    finally:
        case.doCleanups()


def refusals() -> dict[str, Any]:
    out: dict[str, Any] = {}
    case = Eval()
    case.setUp()
    try:
        case.json_with_markdown("SYN-1")
        case.publish()
        client = case.client()
        try:
            case.publish(client, primary_mode="original")
            out["mode_switch_on_existing_state"] = "NOT REFUSED"
        except PublishError as exc:
            out["mode_switch_on_existing_state"] = {
                "refused": True,
                "writes": len(client.writes),
                "error": str(exc)[:60],
            }
        result = case.publish(client, consumer="original-vault", primary_mode="original")
        out["new_consumer_on_prose_target"] = {
            "blocked": len(result["blocked"]),
            "writes": len([w for w in client.writes if w[1] != "/path/mkdir"]),
            "acked": "acked_seq" in result,
        }
        receipt = json.loads(json.dumps(case.bucket.iter_receipts()[0]))
        receipt["artifact"]["retained"] = False
        out["non_retained_artifact"] = {
            "original": select_primary(receipt, "original"),
            "prose_selects_rendition": select_primary(receipt, "prose") is not None,
        }
    finally:
        case.doCleanups()
    return out


def main() -> int:
    if not BINARY:
        print("set COLLECTOR_DOCBANK_BIN to a binary from scripts/build_scratch_docbank.py", file=sys.stderr)
        return 2
    results = {"prose": run_mode("prose"), "original": run_mode("original"), "refusals": refusals()}
    print(json.dumps(results, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
