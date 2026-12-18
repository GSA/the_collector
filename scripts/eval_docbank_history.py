#!/usr/bin/env python3
"""Eval: default (latest per item) vs `--history all` for `collector export docbank`, scratch daemon only.

Usage: COLLECTOR_DOCBANK_BIN=$(python3 scripts/build_scratch_docbank.py) PYTHONPATH=src:tests \
       python3 scripts/eval_docbank_history.py

Builds one synthetic bucket per scenario (A-B, A-B-A, repeated files, a hold with a later release, a rename, an
attachment that is later removed, an interruption between versions) and publishes it twice, each time into its own
throwaway daemon (loopback, private HOME/vault/API key): once per history mode. Prints, per scenario and mode, the
vault's versions (facts), nodes, stored bytes, provenance links (supersedes chain length), the current head, the writes
of a replay and the acknowledged cursor. `replay_content_writes` and `duplicate_versions` must be 0 for `all`.
It never contacts a live instance and never reads or moves a real cursor. See docs/docbank-history.md.
"""

from __future__ import annotations

import json
import sys
from collections import Counter
from collections.abc import Callable
from typing import Any

from docbank_scenarios import CONSUMER, INTERNAL_FLOOR, OPEN_FLOOR, RESTRICTED_CUI, _profile
from test_docbank_contract import BINARY
from test_docbank_history_contract import PinnedDocbankHistoryTests

from collector.bucket import receipt_upstream_key
from collector.docbank_publish import load_publish_state

SCENARIOS = (
    "a_b",
    "a_b_a",
    "repeated_files",
    "hold_then_release",
    "rename",
    "attachment",
    "interruption",
)


class Case(PinnedDocbankHistoryTests):
    def runTest(self) -> None:  # unittest requires a method; scenarios are driven below
        raise NotImplementedError


def build(case: Case, name: str) -> tuple[list[Any], dict[str, Any]]:
    """Synthetic receipts for one scenario; returns (receipts, publish kwargs)."""
    kwargs: dict[str, Any] = {}
    if name == "a_b":
        stored = [case.doc("SYN-1", "1", b"body A\n"), case.doc("SYN-1", "2", b"body B\n")]
    elif name == "a_b_a":
        stored = [case.doc("SYN-1", v, d) for v, d in (("1", b"body A\n"), ("2", b"body B\n"), ("1", b"body A\n"))]
    elif name == "repeated_files":
        stored = [
            case.doc(i, v, d)
            for i in ("SYN-1", "SYN-2")
            for v, d in (("1", b"shared bytes\n"), ("2", b"shared bytes changed\n"))
        ]
    elif name == "hold_then_release":
        case.profiles["alpha"] = _profile("restricted", True, ("CUI//SP-SYN",))
        case._write_profiles()
        stored = [
            case.doc("SYN-1", "1", b"body A\n"),
            case.doc("SYN-1", "2", b"body B\n", handling=RESTRICTED_CUI),
            case.doc("SYN-1", "3", b"body C\n"),
        ]
        kwargs = {"on_policy_violation": "hold", "target_floor": INTERNAL_FLOOR}
    elif name == "rename":
        stored = [
            case.doc("SYN-1", "1", b"body A\n", filename="old-name.md"),
            case.doc("SYN-1", "2", b"body B\n", filename="new-name.md"),
        ]
    elif name == "attachment":
        stored = [
            case.doc("SYN-1", "1", b"body\n", attachments=(("att-1", "a.txt", b"first\n"),)),
            case.doc("SYN-1", "2", b"body\n", attachments=(("att-1", "a.txt", b"second\n"),)),
            case.doc("SYN-1", "3", b"body three\n"),
        ]
    elif name == "interruption":
        stored = [case.doc("SYN-1", v, d) for v, d in (("1", b"body A\n"), ("2", b"body B\n"), ("3", b"body C\n"))]
    else:
        raise SystemExit(f"unknown scenario {name}")
    return stored, kwargs


def writes(client: Any) -> int:
    return len([w for w in client.writes if w[1] != "/path/mkdir"])


def vault_view(case: Case, stored: list[Any]) -> dict[str, Any]:
    """What the vault holds for every file of every receipt: versions, bytes, links, heads."""
    client = case.client()
    seen: dict[str, dict[str, Any]] = {}
    for item in stored:
        for tag in ["primary", *(f"att-{a['attachment_id']}" for a in item.receipt["attachments"])]:
            for fact in client.find_versions("collector.receipt/v1", f"{item.receipt['receipt_id']}#{tag}"):
                seen[fact["provenance_identity"]] = {**fact, "tag": tag}
    nodes: dict[int, list[dict[str, Any]]] = {}
    for fact in seen.values():
        nodes.setdefault(fact["node_id"], []).append(fact)
    linked = 0
    heads: dict[str, str] = {}
    size = 0
    live = 0
    for node_id in nodes:
        node_facts = client.node_facts(node_id)
        linked += sum(1 for f in node_facts if f.get("supersedes"))
        node = client.get_node(node_id)
        if node is not None:
            live += 1
            heads[str(node_id)] = (node.blob_hash or "")[:12]
    # bytes stored: every distinct version's blob is retained by the vault; count each version's bytes once
    blobs: dict[str, int] = {}
    for item in stored:
        for ref in [item.receipt["artifact"], *item.receipt["attachments"]]:
            blobs[ref["sha256"]] = ref["byte_length"]
    for fact in seen.values():
        size += blobs.get(fact["blob_hash"], 0)
    ids = Counter((f["tag"], f["content_version_id"]) for f in seen.values())
    return {
        "versions": len(seen),
        "nodes": len(nodes),
        "live_nodes": live,
        "version_bytes": size,
        "supersedes_links": linked,
        "active_heads": sum(1 for f in seen.values() if f["active"]),
        "head_hashes": sorted(heads.values()),
        "duplicate_versions": sum(n - 1 for n in ids.values() if n > 1),
    }


def scenario(name: str, mode: str) -> dict[str, Any]:
    case = Case()
    case.setUp()
    try:
        stored, kwargs = build(case, name)
        kwargs["history"] = mode
        first = case.client()
        report: dict[str, Any]
        step: Callable[..., dict[str, Any]] = case.publish
        if name == "interruption":
            dying = case.client()

            def die(method: str, _path: str) -> None:
                if method == "PUT":
                    raise KeyboardInterrupt

            dying.on_write = die
            try:
                step(dying, **kwargs)
                interrupted = False
            except KeyboardInterrupt:
                interrupted = True
            except Exception as exc:  # latest mode writes one version and never hits the second PUT
                interrupted = type(exc).__name__
            mid = {"interrupted": interrupted, "acked_seq": case.acked()}
            report = step(first, **kwargs)
        else:
            mid = {}
            report = step(first, **kwargs)
        if name == "hold_then_release":
            mid = {"held": report["held"], "versions_before_release": vault_view(case, stored)["versions"]}
            kwargs = {**kwargs, "target_floor": OPEN_FLOOR}
            first = case.client()
            report = step(first, **kwargs)
        replay = case.client()
        again = step(replay, **kwargs)
        replay_window = case.client()
        again_window = step(replay_window, from_seq=1, to_seq=len(stored), **kwargs)
        view = vault_view(case, stored)
        if name == "rename":
            node = case.client().get_node(
                next(iter(load_publish_state(case.bucket, CONSUMER)["items"].values()))["files"]["primary"]["node_id"]
            )
            view["head_path"] = node.path.rsplit("/", 1)[1] if node else None
        state = load_publish_state(case.bucket, CONSUMER)["items"]
        view["recorded_heads"] = len({k: v for k, v in state.items() if receipt_upstream_key(stored[0].receipt) == k})
        return {
            **view,
            **mid,
            "run_writes": writes(first),
            "replay_content_writes": writes(replay) + writes(replay_window),
            "replay_published": again["published"],
            "replay_window_blocked": len(again_window["blocked"]),
            "history_gaps": report.get("history_gaps", 0),
            "blocked": len(report["blocked"]),
            "acked_seq": case.acked(),
        }
    finally:
        case.doCleanups()


def main() -> int:
    if not BINARY:
        print("set COLLECTOR_DOCBANK_BIN to a binary from scripts/build_scratch_docbank.py", file=sys.stderr)
        return 2
    results = {name: {mode: scenario(name, mode) for mode in ("latest", "all")} for name in SCENARIOS}
    print(json.dumps(results, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
