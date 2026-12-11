#!/usr/bin/env python3
"""Benchmark flat-file receipt scans against the SQLite lookup catalog on a synthetic bucket.

Usage: PYTHONPATH=src python3 scripts/bench_catalog.py [--receipts N] [--repeat K]

The bucket lives in a temporary directory and holds only synthetic receipts.
"""

from __future__ import annotations

import argparse
import tempfile
import time
from pathlib import Path

from collector.bucket import CollectorBucket
from collector.catalog import Catalog

CONNECTORS = (("jira", "declared-remote"), ("confluence", "declared-remote"), ("human-dropbox", "local-path"))


def populate(bucket: CollectorBucket, count: int) -> None:
    for i in range(count):
        connector, kind = CONNECTORS[i % len(CONNECTORS)]
        remote = kind == "declared-remote"
        cui = i % 10 == 0
        bucket.record(
            connector=connector,
            origin_kind=kind,
            system=connector,
            instance="https://example.invalid" if remote else None,
            upstream_id=f"ITEM-{i // 2}",
            upstream_version=f"v{i % 2}" if remote else None,
            locator=f"synthetic/{i}",
            artifact_bytes=f"synthetic payload {i}\n".encode(),
            artifact_filename=f"item-{i}.txt",
            handling={
                "cui": cui,
                "markings": ["CUI//SP-PRVCY"] if cui else [],
                "detected_banner": None,
                "source_scope": "restricted",
            },
            observed_at=f"2026-{1 + i % 12:02d}-{1 + i % 28:02d}T00:00:00Z",
        )


def best_of(repeat: int, func) -> tuple[float, object]:
    best = float("inf")
    result: object = None
    for _ in range(repeat):
        start = time.perf_counter()
        result = func()
        best = min(best, time.perf_counter() - start)
    return best, result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--receipts", type=int, default=2000)
    parser.add_argument("--repeat", type=int, default=3)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        bucket = CollectorBucket(Path(tmp) / "bucket")
        start = time.perf_counter()
        populate(bucket, args.receipts)
        print(f"recorded {args.receipts} receipts in {time.perf_counter() - start:.2f}s")
        catalog = Catalog(bucket)
        build_time, summary = best_of(1, catalog.reindex)
        print(f"reindex: {build_time:.3f}s ({summary['receipts_indexed']} receipts)")
        cases = {
            "cui receipts": ({"cui": True}, lambda r: r["handling"]["cui"]),
            "one connector, latest only": (
                {"connector": "jira", "latest_only": True},
                None,
            ),
            "upstream id": ({"upstream_id": "ITEM-7"}, lambda r: r["origin"]["upstream_id"] == "ITEM-7"),
        }
        for label, (filters, predicate) in cases.items():
            if predicate is None:
                scan = lambda f=filters: bucket.iter_receipts(connector=f["connector"], latest_only=True)  # noqa: E731
            else:
                scan = lambda p=predicate: [r for r in bucket.iter_receipts() if p(r)]  # noqa: E731
            scan_time, scanned = best_of(args.repeat, scan)
            sql_time, rows = best_of(args.repeat, lambda f=filters: catalog.query(**f))
            scanned_ids = [r["receipt_id"] for r in scanned]  # type: ignore[attr-defined]
            if scanned_ids != [r["receipt_id"] for r in rows]:  # type: ignore[attr-defined]
                raise SystemExit(f"catalog and scan disagree for {label!r}")
            print(
                f"{label}: scan {scan_time * 1000:.1f} ms, catalog {sql_time * 1000:.1f} ms, "
                f"speedup {scan_time / sql_time:.0f}x, {len(scanned_ids)} rows"
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
