#!/usr/bin/env python3
"""Eval: can a consumer recover the receipt ID and upstream key from Librarian drop descriptors?

Usage: PYTHONPATH=src python3 scripts/eval_drop_identity.py

Reports the default export (plain v1) and the opt-in `receipt_identity` export.

Builds a synthetic bucket (Jira, Confluence, Gmail, EML, dropbox, plus one operator-supplied receipt),
exports a Librarian drop, and reports the share of descriptors from non-operator origins that carry
the true receipt ID and upstream key. Operator-supplied descriptors are excluded from the score.
"""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from typing import Any

from collector.bucket import CollectorBucket, compute_upstream_key
from collector.export import export_librarian_drop
from collector.handling import detect_handling

# (connector, origin_kind, system, instance, upstream_id, locator, filename)
SYNTHETIC_ORIGINS: tuple[tuple[str, str, str, str | None, str, str, str], ...] = (
    ("jira", "declared-remote", "jira", "https://example.atlassian.net", "PROJ-1",
     "https://example.atlassian.net/browse/PROJ-1", "PROJ-1.md"),
    ("jira", "declared-remote", "jira", "https://example.atlassian.net", "PROJ-2",
     "https://example.atlassian.net/browse/PROJ-2", "PROJ-2.md"),
    ("confluence", "declared-remote", "confluence", "https://example.atlassian.net/wiki", "12345",
     "https://example.atlassian.net/wiki/spaces/DOC/pages/12345", "page-12345.md"),
    ("gmail", "declared-remote", "gmail", "mailbox@example.test", "msg-0001",
     "gmail://mailbox@example.test/msg-0001", "msg-0001.md"),
    ("eml", "local-path", "eml", None, "inbox/note.eml", "inbox/note.eml", "note.md"),
    ("human-dropbox", "local-path", "human-dropbox", None, "team/memo.md", "team/memo.md", "memo.md"),
    ("human-dropbox", "operator-supplied", "human-dropbox", None, "loose/note.md", "loose/note.md", "note.md"),
)


def build_bucket(bucket: CollectorBucket) -> dict[str, dict[str, Any]]:
    """Record the synthetic receipts; return `{receipt_id: origin}`."""
    origins: dict[str, dict[str, Any]] = {}
    for connector, kind, system, instance, upstream_id, locator, filename in SYNTHETIC_ORIGINS:
        payload = f"# Synthetic {upstream_id}\n".encode()
        stored = bucket.record(
            connector=connector,
            origin_kind=kind,
            system=system,
            instance=instance,
            upstream_id=upstream_id,
            upstream_version=None if kind != "declared-remote" else "1",
            locator=locator,
            artifact_bytes=payload,
            artifact_filename=filename,
            artifact_mime="text/markdown",
            handling=detect_handling(payload, mime="text/markdown"),
        )
        origins[stored.receipt["receipt_id"]] = stored.receipt["origin"]
    return origins


def measure(root: Path, *, receipt_identity: bool = True) -> dict[str, Any]:
    bucket = CollectorBucket(root / "bucket")
    origins = build_bucket(bucket)
    drop = root / "drop"
    export_librarian_drop(bucket, drop, actor="eval", reason="Synthetic eval", receipt_identity=receipt_identity)
    scored = recoverable = 0
    expected_keys = {compute_upstream_key(o) for o in origins.values() if o["kind"] != "operator-supplied"}
    receipt_ids = {rid for rid, o in origins.items() if o["kind"] != "operator-supplied"}
    for path in sorted(drop.glob("*.submission.json")):
        desc = json.loads(path.read_text(encoding="utf-8"))
        if desc["origin"]["kind"] == "operator-supplied":
            continue
        scored += 1
        if desc.get("collector_receipt_id") in receipt_ids and desc.get("upstream_key") in expected_keys:
            recoverable += 1
    return {
        "non_operator_descriptors": scored,
        "recoverable": recoverable,
        "percent": round(100.0 * recoverable / scored, 1) if scored else 0.0,
    }


def main() -> int:
    results = {}
    for label, enabled in (("default", False), ("receipt_identity", True)):
        with tempfile.TemporaryDirectory() as tmp:
            results[label] = measure(Path(tmp), receipt_identity=enabled)
    print(json.dumps(results, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
