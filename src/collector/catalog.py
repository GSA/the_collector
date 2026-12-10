"""Disposable SQLite lookup catalog (index/catalog.sqlite) derived from retained receipts.

The catalog is a cache. `blobs/sha256/`, `receipts/` and `index/by-upstream/` stay the
only source of truth, and `CollectorBucket.verify()` never reads this file. Deleting the
catalog loses nothing: `Catalog.reindex()` rebuilds it from the receipts on disk.

The catalog records the `seq` of the last `index/changes.jsonl` event it covers. A
mismatch with the feed marks the catalog stale, and `query()` rebuilds or refuses it.
"""

from __future__ import annotations

import contextlib
import json
import os
import sqlite3
from pathlib import Path
from typing import TYPE_CHECKING, Any

from collector.bucket import BucketError, assert_safe_storage_path, utc_now_iso
from collector.constants import CATALOG_RELATIVE, CATALOG_SCHEMA, UTC_ISO_RE

if TYPE_CHECKING:
    from collector.bucket import CollectorBucket

_DDL = """
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE receipts (
    receipt_id TEXT PRIMARY KEY,
    observed_at TEXT NOT NULL,
    connector TEXT NOT NULL,
    system TEXT NOT NULL,
    instance TEXT,
    upstream_id TEXT NOT NULL,
    upstream_version TEXT,
    upstream_key TEXT NOT NULL,
    scan_completeness TEXT NOT NULL,
    cui INTEGER NOT NULL,
    source_scope TEXT NOT NULL,
    artifact_sha256 TEXT NOT NULL,
    is_latest INTEGER NOT NULL
);
CREATE TABLE markings (
    receipt_id TEXT NOT NULL,
    marking TEXT NOT NULL,
    PRIMARY KEY (receipt_id, marking)
) WITHOUT ROWID;
CREATE INDEX receipts_observed ON receipts (observed_at, receipt_id);
CREATE INDEX receipts_upstream_key ON receipts (upstream_key);
CREATE INDEX receipts_upstream_id ON receipts (upstream_id);
CREATE INDEX receipts_connector ON receipts (connector, system);
"""

_ROW_COLUMNS = (
    "receipt_id",
    "observed_at",
    "connector",
    "system",
    "instance",
    "upstream_id",
    "upstream_version",
    "upstream_key",
    "scan_completeness",
    "cui",
    "source_scope",
    "artifact_sha256",
)


class CatalogError(BucketError):
    """Raised when the lookup catalog is missing, stale, or unusable."""


def _upstream_key(origin: dict[str, Any]) -> str:
    from collector.bucket import compute_upstream_key

    return compute_upstream_key(origin)


def _row_for(receipt: dict[str, Any]) -> tuple[Any, ...]:
    origin = receipt["origin"]
    handling = receipt["handling"]
    return (
        receipt["receipt_id"],
        receipt["observed_at"],
        origin["connector"],
        origin["system"],
        origin["instance"],
        origin["upstream_id"],
        origin["upstream_version"],
        _upstream_key(origin),
        receipt["scan_completeness"],
        1 if handling["cui"] else 0,
        handling["source_scope"],
        receipt["artifact"]["sha256"],
    )


def _markings_for(receipt: dict[str, Any]) -> set[str]:
    return set(receipt["handling"]["markings"])


def _result_row(row: sqlite3.Row) -> dict[str, Any]:
    """Match the row shape printed by `collector bucket list`."""
    return {
        "receipt_id": row["receipt_id"],
        "observed_at": row["observed_at"],
        "connector": row["connector"],
        "system": row["system"],
        "upstream_id": row["upstream_id"],
        "upstream_version": row["upstream_version"],
        "sha256": row["artifact_sha256"],
        "scan_completeness": row["scan_completeness"],
        "cui": bool(row["cui"]),
    }


class Catalog:
    """Derived, non-authoritative SQLite lookup index over a bucket's receipts."""

    def __init__(self, bucket: CollectorBucket) -> None:
        self.bucket = bucket

    @property
    def path(self) -> Path:
        return self.bucket.root / CATALOG_RELATIVE

    # -- change feed boundary -------------------------------------------------

    def feed_seq(self) -> int:
        """Return the seq of the last change event, reading only the tail of the feed."""
        feed = assert_safe_storage_path(self.bucket.changes_path)
        if not feed.exists():
            return 0
        if feed.is_symlink() or not feed.is_file():
            raise CatalogError(f"Refusing non-regular changes feed path: {feed}")
        with feed.open("rb") as handle:
            size = handle.seek(0, os.SEEK_END)
            tail = b""
            pos = size
            while pos > 0:
                step = min(65536, pos)
                pos -= step
                handle.seek(pos)
                tail = handle.read(step) + tail
                lines = tail.rstrip(b"\n").split(b"\n")
                if len(lines) > 1 or pos == 0:
                    break
        last = tail.rstrip(b"\n").split(b"\n")[-1].strip()
        if not last:
            return 0
        try:
            seq = json.loads(last)["seq"]
        except (ValueError, KeyError, TypeError) as exc:
            raise CatalogError(f"Cannot read last change event in {feed}: {exc}") from exc
        if type(seq) is not int or seq < 1:
            raise CatalogError(f"Invalid seq in last change event of {feed}: {seq!r}")
        return seq

    def _latest_ids(self) -> set[str]:
        """Read latest receipt ids from `index/by-upstream/` without loading receipts."""
        index_dir = assert_safe_storage_path(self.bucket.upstream_index_dir)
        latest: set[str] = set()
        if index_dir.is_dir():
            for idx_file in index_dir.glob("*.json"):
                assert_safe_storage_path(idx_file)
                latest_id = json.loads(idx_file.read_text(encoding="utf-8")).get("latest_receipt_id")
                if latest_id:
                    latest.add(latest_id)
        return latest

    # -- connection helpers ---------------------------------------------------

    def _open_readonly(self) -> sqlite3.Connection:
        path = assert_safe_storage_path(self.path)
        conn = sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True)
        conn.row_factory = sqlite3.Row
        return conn

    def _catalog_seq(self, conn: sqlite3.Connection) -> int:
        meta = dict(conn.execute("SELECT key, value FROM meta").fetchall())
        if meta.get("schema") != CATALOG_SCHEMA:
            raise CatalogError(f"Unsupported catalog schema: {meta.get('schema')!r}")
        return int(meta["change_seq"])

    def status(self) -> dict[str, Any]:
        """Report `missing`, `invalid`, `stale`, or `current` without modifying anything."""
        feed_seq = self.feed_seq()
        report: dict[str, Any] = {"catalog": str(self.path), "feed_seq": feed_seq, "catalog_seq": None}
        path = assert_safe_storage_path(self.path)
        if not path.exists():
            return {**report, "state": "missing"}
        try:
            with contextlib.closing(self._open_readonly()) as conn:
                report["catalog_seq"] = self._catalog_seq(conn)
                for table in ("receipts", "markings"):
                    conn.execute(f"SELECT 1 FROM {table} LIMIT 1").fetchall()  # noqa: S608 - fixed names
        except (sqlite3.Error, CatalogError, KeyError, ValueError):
            return {**report, "state": "invalid"}
        report["state"] = "current" if report["catalog_seq"] == feed_seq else "stale"
        return report

    # -- building -------------------------------------------------------------

    def reindex(self) -> dict[str, Any]:
        """Rebuild the catalog from `receipts/` and replace any existing file atomically."""
        with self.bucket.lock():
            target = assert_safe_storage_path(self.path)
            seq = self.feed_seq()
            receipts = self.bucket.iter_receipts()
            latest_ids = self._latest_ids()
            target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            os.chmod(target.parent, 0o700)
            tmp = target.with_name(f".{target.name}.tmp.{os.getpid()}")
            tmp.unlink(missing_ok=True)
            os.close(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600))
            try:
                with contextlib.closing(sqlite3.connect(tmp)) as conn:
                    conn.executescript(_DDL)
                    marks = [(r["receipt_id"], m) for r in receipts for m in sorted(_markings_for(r))]
                    with conn:
                        conn.executemany(
                            f"INSERT INTO receipts ({', '.join(_ROW_COLUMNS)}, is_latest) "
                            f"VALUES ({', '.join('?' * (len(_ROW_COLUMNS) + 1))})",
                            [(*_row_for(r), 1 if r["receipt_id"] in latest_ids else 0) for r in receipts],
                        )
                        conn.executemany("INSERT INTO markings (receipt_id, marking) VALUES (?, ?)", marks)
                        conn.executemany(
                            "INSERT INTO meta (key, value) VALUES (?, ?)",
                            [("schema", CATALOG_SCHEMA), ("change_seq", str(seq)), ("built_at", utc_now_iso())],
                        )
                os.chmod(tmp, 0o600)
                if target.is_symlink():
                    raise BucketError(f"Refusing to overwrite symlinked catalog path: {target}")
                os.replace(tmp, target)
            finally:
                tmp.unlink(missing_ok=True)
            return {"catalog": str(target), "receipts_indexed": len(receipts), "change_seq": seq}

    def note_receipt(self, receipt: dict[str, Any]) -> None:
        """Fold one freshly recorded receipt into an existing catalog (no-op without one).

        The catalog's seq advances only when this receipt's change event is the single
        event the catalog had not yet seen; otherwise the catalog stays stale and is
        rebuilt on the next query.
        """
        path = assert_safe_storage_path(self.path)
        if not path.exists():
            return
        with self.bucket.lock():
            origin = receipt["origin"]
            key = _upstream_key(origin)
            index_entry = self.bucket.get_upstream_index(key) or {}
            latest_id = index_entry.get("latest_receipt_id")
            event_seq = index_entry.get("last_change_seq")
            feed_seq = self.feed_seq()
            try:
                with contextlib.closing(sqlite3.connect(path)) as conn, conn:
                    catalog_seq = self._catalog_seq(conn)
                    conn.execute("UPDATE receipts SET is_latest = 0 WHERE upstream_key = ? AND is_latest = 1", (key,))
                    conn.execute(
                        f"INSERT OR REPLACE INTO receipts ({', '.join(_ROW_COLUMNS)}, is_latest) "
                        f"VALUES ({', '.join('?' * (len(_ROW_COLUMNS) + 1))})",
                        (*_row_for(receipt), 1 if receipt["receipt_id"] == latest_id else 0),
                    )
                    if latest_id and latest_id != receipt["receipt_id"]:
                        conn.execute("UPDATE receipts SET is_latest = 1 WHERE receipt_id = ?", (latest_id,))
                    conn.execute("DELETE FROM markings WHERE receipt_id = ?", (receipt["receipt_id"],))
                    conn.executemany(
                        "INSERT INTO markings (receipt_id, marking) VALUES (?, ?)",
                        [(receipt["receipt_id"], m) for m in sorted(_markings_for(receipt))],
                    )
                    if catalog_seq == feed_seq - 1 and event_seq == feed_seq:
                        conn.execute("UPDATE meta SET value = ? WHERE key = 'change_seq'", (str(feed_seq),))
            except (sqlite3.Error, CatalogError, KeyError, ValueError):
                # A damaged cache must not fail a durable receipt write; status() reports it.
                return

    # -- querying -------------------------------------------------------------

    def query(
        self,
        *,
        connector: str | None = None,
        system: str | None = None,
        upstream_key: str | None = None,
        upstream_id: str | None = None,
        cui: bool | None = None,
        marking: str | None = None,
        source_scope: str | None = None,
        scan_completeness: str | None = None,
        since: str | None = None,
        until: str | None = None,
        latest_only: bool = False,
        rebuild: bool = True,
    ) -> list[dict[str, Any]]:
        """Return receipt rows (ordered like `iter_receipts`), rebuilding a missing or stale catalog."""
        for label, value in (("since", since), ("until", until)):
            if value is not None and not UTC_ISO_RE.fullmatch(value):
                raise CatalogError(f"--{label} must be UTC ISO-8601 (YYYY-MM-DDTHH:MM:SSZ): {value!r}")
        state = self.status()["state"]
        rebuilt = False
        if state != "current":
            if not rebuild:
                raise CatalogError(f"Catalog is {state}; run `collector bucket reindex` or allow rebuild")
            self.reindex()
            rebuilt = True

        clauses: list[str] = []
        params: list[Any] = []
        for column, value in (
            ("connector", connector),
            ("system", system),
            ("upstream_key", upstream_key),
            ("upstream_id", upstream_id),
            ("source_scope", source_scope),
            ("scan_completeness", scan_completeness),
        ):
            if value is not None:
                clauses.append(f"{column} = ?")
                params.append(value)
        if cui is not None:
            clauses.append("cui = ?")
            params.append(1 if cui else 0)
        if marking is not None:
            clauses.append("receipt_id IN (SELECT receipt_id FROM markings WHERE marking = ?)")
            params.append(marking)
        if since is not None:
            clauses.append("observed_at >= ?")
            params.append(since)
        if until is not None:
            clauses.append("observed_at <= ?")
            params.append(until)
        if latest_only:
            clauses.append("is_latest = 1")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"SELECT * FROM receipts {where} ORDER BY observed_at, receipt_id"  # noqa: S608 - fixed column names
        try:
            return self._select(sql, params)
        except sqlite3.Error as exc:
            if not rebuild or rebuilt:
                raise CatalogError(f"Catalog is invalid: {exc}") from exc
        # Data tables can be damaged while meta is intact; rebuild once and retry.
        self.reindex()
        try:
            return self._select(sql, params)
        except sqlite3.Error as exc:
            raise CatalogError(f"Catalog is invalid after rebuild: {exc}") from exc

    def _select(self, sql: str, params: list[Any]) -> list[dict[str, Any]]:
        with contextlib.closing(self._open_readonly()) as conn:
            return [_result_row(row) for row in conn.execute(sql, params)]

    # -- parity ---------------------------------------------------------------

    def check(self) -> dict[str, Any]:
        """Compare the catalog with `receipts/` without modifying either."""
        report = self.status()
        disk = {r["receipt_id"]: r for r in self.bucket.iter_receipts()}
        latest_ids = self._latest_ids()
        report["receipts_on_disk"] = len(disk)
        report["missing_from_catalog"] = []
        report["extra_in_catalog"] = []
        report["changed"] = []
        if report["state"] in {"missing", "invalid"}:
            report["status"] = "mismatch"
            return report
        with contextlib.closing(self._open_readonly()) as conn:
            rows = {row["receipt_id"]: row for row in conn.execute("SELECT * FROM receipts")}
            marks: dict[str, set[str]] = {}
            for rid, mark in conn.execute("SELECT receipt_id, marking FROM markings"):
                marks.setdefault(rid, set()).add(mark)
        report["receipts_in_catalog"] = len(rows)
        for rid, receipt in sorted(disk.items()):
            row = rows.get(rid)
            if row is None:
                report["missing_from_catalog"].append(rid)
                continue
            expected = (*_row_for(receipt), 1 if rid in latest_ids else 0)
            actual = (*(row[c] for c in _ROW_COLUMNS), row["is_latest"])
            if expected != actual or _markings_for(receipt) != marks.get(rid, set()):
                report["changed"].append(rid)
        report["extra_in_catalog"] = sorted(set(rows) - set(disk))
        clean = (
            report["state"] == "current"
            and not report["missing_from_catalog"]
            and not report["extra_in_catalog"]
            and not report["changed"]
        )
        report["status"] = "ok" if clean else "mismatch"
        return report

