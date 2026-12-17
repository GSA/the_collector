#!/usr/bin/env python3
"""Eval: change-feed ordering in `collector export docbank`, against an isolated scratch docbank daemon only.

Usage: COLLECTOR_DOCBANK_BIN=$(python3 scripts/build_scratch_docbank.py) PYTHONPATH=src:tests \
       python3 scripts/eval_docbank_ordering.py

Each scenario runs in its own throwaway daemon (loopback, private HOME/vault/API key, `[intake] api_only = true`) with
a synthetic bucket, then prints what the vault holds and whether the window was acknowledged:

- replay: A and B recorded, only B published, then A's window replayed with no local state. Expected: the vault stays
  at B, nothing is written, nothing is acknowledged.
- reversion: A, B, then A reobserved (same receipt ID, a new change event) and published. Expected: the vault ends at
  A as a new version, and the window is acknowledged because A was published.
- stale_state: this consumer published A, another writer moved the vault to B, then A is reobserved. Expected: the
  recorded state is checked against the vault, so the vault ends at A (not "unchanged" at B).
- attachments: one attachment ID carrying two files with different names and bytes. Expected: both files, distinct
  nodes and facts, none blocked.

It never contacts a live instance and never reads or moves a real cursor.
"""

from __future__ import annotations

import json
import sys
from typing import Any

from docbank_scenarios import CONSUMER
from test_docbank_contract import BINARY, PinnedDocbankContractTests

from collector.changes import load_consumer_state
from collector.docbank_publish import load_publish_state

BODY_NAMES = {"body A\n": "A", "body B\n": "B"}


class Eval(PinnedDocbankContractTests):
    def runTest(self) -> None:  # unittest requires a method; scenarios are driven by `observe` below
        raise NotImplementedError

    def observe(self, node_id: int, report: dict[str, Any], writes: list[tuple[str, str]]) -> dict[str, Any]:
        node = self.client().get_node(node_id)
        return {
            "vault_holds": next((n for body, n in BODY_NAMES.items() if self._hash(body) == node.blob_hash), "?"),
            "http_writes": len([w for w in writes if w[1] != "/path/mkdir"]),
            "revised": report["revised"],
            "skipped_older": report["skipped_older"],
            "blocked": len(report["blocked"]),
            "run_acknowledged": "acked_seq" in report,
            "acked_seq_after": load_consumer_state(self.bucket, CONSUMER)["acked_seq"],
        }

    @staticmethod
    def _hash(text: str) -> str:
        import hashlib

        return hashlib.sha256(text.encode()).hexdigest()


def scenario(name: str) -> dict[str, Any]:
    case = Eval()
    case.setUp()
    try:
        if name == "replay":
            a = case.doc("SYN-1", "1", b"body A\n")
            b = case.doc("SYN-1", "2", b"body B\n")
            case.publish(from_seq=2, to_seq=2)
            assert a and case.facts(a) == []
            node_id = case.facts(b)[0]["node_id"]
            (case.bucket.root / "state" / "docbank-publish" / f"{CONSUMER}.json").unlink()
            client = case.client()
            report = case.publish(client, from_seq=1, to_seq=1)
        else:
            a = case.doc("SYN-1", "1", b"body A\n")
            case.publish()
            b = case.doc("SYN-1", "2", b"body B\n")
            case.publish()
            node_id = case.facts(b)[0]["node_id"]
            case.doc("SYN-1", "1", b"body A\n")
            client = case.client()
            report = case.publish(client)
            assert a
        return case.observe(node_id, report, client.writes)
    finally:
        case.doCleanups()


def scenario_more(name: str) -> dict[str, Any]:
    case = Eval()
    case.setUp()
    try:
        if name == "stale_state":
            a = case.doc("SYN-1", "1", b"body A\n")
            case.publish()
            b = case.doc("SYN-1", "2", b"body B\n")
            case.publish(consumer="external-writer", from_seq=2, to_seq=2)
            case.doc("SYN-1", "1", b"body A\n")
            client = case.client()
            report = case.publish(client)
            out = case.observe(case.facts(a)[0]["node_id"], report, client.writes)
            out["unchanged"] = report["unchanged"]
            assert b
            return out
        stored = case.doc(
            "SYN-1",
            "1",
            b"body A\n",
            attachments=(("att-1", "one.txt", b"first bytes\n"), ("att-1", "two.txt", b"second bytes\n")),
        )
        report = case.publish()
        files = (
            next(iter(load_publish_state(case.bucket, CONSUMER)["items"].values()))["files"]
            if report["created"]
            else {}
        )
        return {
            "created": report["created"],
            "blocked": len(report["blocked"]),
            "files_in_state": len(files),
            "distinct_nodes": len({f["node_id"] for f in files.values()}),
            "distinct_content": len({f["sha256"] for f in files.values()}),
            "receipt": bool(stored),
        }
    finally:
        case.doCleanups()


def main() -> int:
    if not BINARY:
        print("set COLLECTOR_DOCBANK_BIN to a binary from scripts/build_scratch_docbank.py", file=sys.stderr)
        return 2
    results = {name: scenario(name) for name in ("replay", "reversion")}
    results.update({name: scenario_more(name) for name in ("stale_state", "attachments")})
    print(json.dumps(results, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
