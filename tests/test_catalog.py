"""Tests for the disposable SQLite lookup catalog (index/catalog.sqlite)."""

from __future__ import annotations

import contextlib
import io
import json
import sqlite3
import stat
import tempfile
import unittest
import unittest.mock
from pathlib import Path
from typing import Any

from collector.bucket import BucketError, CollectorBucket, StoredReceipt, compute_upstream_key
from collector.catalog import Catalog, CatalogError
from collector.cli import run
from collector.handling import guess_mime

CUI_BANNER = b"CUI//SP-PRVCY\nbody\n"


class CatalogTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.bucket = CollectorBucket(self.root / "bucket")
        self.catalog = Catalog(self.bucket)

    def _record(self, upstream_id: str = "", payload: bytes = b"x\n", **overrides: Any) -> StoredReceipt:
        overrides.setdefault("artifact_bytes", payload)
        upstream_id = overrides.pop("upstream_id", upstream_id)
        params: dict[str, Any] = {
            "connector": "human-dropbox",
            "origin_kind": "local-path",
            "system": "human-dropbox",
            "instance": None,
            "upstream_id": upstream_id,
            "upstream_version": None,
            "locator": upstream_id,
            "artifact_filename": Path(upstream_id).name,
            "artifact_mime": guess_mime(Path(upstream_id).name),
            "handling": {"cui": False, "markings": [], "detected_banner": None, "source_scope": "restricted"},
        }
        params.update(overrides)
        return self.bucket.record(**params)

    def _record_jira(self, key: str, version: str, **overrides: Any) -> StoredReceipt:
        params: dict[str, Any] = {
            "connector": "jira",
            "origin_kind": "declared-remote",
            "system": "jira",
            "instance": "https://example.atlassian.net",
            "upstream_id": key,
            "upstream_version": version,
            "locator": f"https://example.atlassian.net/browse/{key}",
            "artifact_bytes": f"{key}@{version}".encode(),
            "artifact_filename": f"{key}.json",
            "artifact_mime": "application/json",
        }
        params.update(overrides)
        return self._record(**params)

    def _populate(self) -> None:
        self._record("a.md", b"a")
        self._record("b.md", b"b", handling={
            "cui": True, "markings": ["CUI//SP-PRVCY"], "detected_banner": "CUI//SP-PRVCY", "source_scope": "internal",
        })
        self._record_jira("PROJ-1", "v1", observed_at="2026-01-01T00:00:00Z")
        self._record_jira("PROJ-1", "v2", observed_at="2026-02-01T00:00:00Z")
        self._record_jira("PROJ-2", "v1", observed_at="2026-03-01T00:00:00Z", scan_completeness="partial")

    def _ids(self, rows: list[dict[str, Any]]) -> list[str]:
        return [r["receipt_id"] for r in rows]

    def test_reindex_reports_counts_and_creates_private_catalog(self) -> None:
        self._populate()
        summary = self.catalog.reindex()
        self.assertEqual(summary["receipts_indexed"], 5)
        self.assertEqual(summary["change_seq"], 5)
        self.assertEqual(stat.S_IMODE(self.catalog.path.stat().st_mode), 0o600)
        self.assertEqual(self.catalog.path, self.bucket.root / "index" / "catalog.sqlite")

    def test_unfiltered_query_matches_flat_file_scan(self) -> None:
        self._populate()
        self.catalog.reindex()
        scan = self.bucket.iter_receipts()
        self.assertEqual(self._ids(self.catalog.query()), [r["receipt_id"] for r in scan])

    def test_query_filters_by_connector_system_and_latest_only(self) -> None:
        self._populate()
        self.catalog.reindex()
        for kwargs in (
            {"connector": "jira"},
            {"system": "human-dropbox"},
            {"connector": "jira", "latest_only": True},
            {"latest_only": True},
        ):
            expected = self.bucket.iter_receipts(**kwargs)
            self.assertEqual(self._ids(self.catalog.query(**kwargs)), [r["receipt_id"] for r in expected], kwargs)
        self.assertEqual(len(self.catalog.query(connector="jira", latest_only=True)), 2)

    def test_query_filters_by_upstream_identity(self) -> None:
        self._populate()
        self.catalog.reindex()
        origin = {
            "connector": "jira",
            "system": "jira",
            "instance": "https://example.atlassian.net",
            "upstream_id": "PROJ-1",
        }
        by_key = self.catalog.query(upstream_key=compute_upstream_key(origin))
        self.assertEqual(sorted(r["upstream_version"] for r in by_key), ["v1", "v2"])
        by_id = self.catalog.query(upstream_id="PROJ-2")
        self.assertEqual([r["upstream_id"] for r in by_id], ["PROJ-2"])

    def test_query_filters_by_handling_and_completeness(self) -> None:
        self._populate()
        self.catalog.reindex()
        self.assertEqual([r["upstream_id"] for r in self.catalog.query(cui=True)], ["b.md"])
        self.assertEqual(len(self.catalog.query(cui=False)), 4)
        self.assertEqual([r["upstream_id"] for r in self.catalog.query(marking="CUI//SP-PRVCY")], ["b.md"])
        self.assertEqual([r["upstream_id"] for r in self.catalog.query(source_scope="internal")], ["b.md"])
        self.assertEqual([r["upstream_id"] for r in self.catalog.query(scan_completeness="partial")], ["PROJ-2"])

    def test_query_filters_by_observed_time_window(self) -> None:
        self._populate()
        self.catalog.reindex()
        window = self.catalog.query(since="2026-01-15T00:00:00Z", until="2026-03-01T00:00:00Z")
        self.assertEqual(sorted(r["upstream_id"] for r in window), ["PROJ-1", "PROJ-2"])
        self.assertEqual({r["observed_at"] for r in window}, {"2026-02-01T00:00:00Z", "2026-03-01T00:00:00Z"})
        with self.assertRaises(CatalogError):
            self.catalog.query(since="yesterday")

    def test_delete_and_reindex_reproduces_identical_results(self) -> None:
        self._populate()
        self.catalog.reindex()
        filters: list[dict[str, Any]] = [{}, {"connector": "jira"}, {"cui": True}, {"latest_only": True}]
        before = [self.catalog.query(**f) for f in filters]
        self.catalog.path.unlink()
        self.assertEqual(self.catalog.status()["state"], "missing")
        self.catalog.reindex()
        self.assertEqual([self.catalog.query(**f) for f in filters], before)

    def test_record_updates_existing_catalog_incrementally(self) -> None:
        self._populate()
        self.catalog.reindex()
        stored = self._record_jira("PROJ-1", "v3", observed_at="2026-04-01T00:00:00Z")
        status = self.catalog.status()
        self.assertEqual(status["state"], "current")
        self.assertEqual(status["catalog_seq"], 6)
        latest = self.catalog.query(upstream_id="PROJ-1", latest_only=True)
        self.assertEqual(self._ids(latest), [stored.receipt["receipt_id"]])
        self.assertEqual(self.catalog.check()["status"], "ok")

    def test_record_without_catalog_does_not_create_one(self) -> None:
        self._record("a.md")
        self.assertFalse(self.catalog.path.exists())

    def test_stale_catalog_is_detected_and_auto_rebuilt_on_query(self) -> None:
        self._populate()
        self.catalog.reindex()
        # A writer that bypasses the hook (for example an older release) leaves the catalog behind.
        with unittest.mock.patch.object(Catalog, "note_receipt"):
            self._record("c.md", b"c")
        status = self.catalog.status()
        self.assertEqual((status["state"], status["catalog_seq"], status["feed_seq"]), ("stale", 5, 6))
        self.assertEqual(len(self.catalog.query()), 6)
        self.assertEqual(self.catalog.status()["state"], "current")

    def test_stale_catalog_is_refused_when_rebuild_disabled(self) -> None:
        self._populate()
        self.catalog.reindex()
        with unittest.mock.patch.object(Catalog, "note_receipt"):
            self._record("c.md", b"c")
        with self.assertRaisesRegex(CatalogError, "stale"):
            self.catalog.query(rebuild=False)

    def test_query_builds_missing_catalog_or_refuses(self) -> None:
        self._populate()
        with self.assertRaisesRegex(CatalogError, "missing"):
            self.catalog.query(rebuild=False)
        self.assertEqual(len(self.catalog.query()), 5)
        self.assertTrue(self.catalog.path.exists())

    def test_corrupt_catalog_file_is_rebuilt(self) -> None:
        self._populate()
        self.catalog.reindex()
        self.catalog.path.write_bytes(b"not a sqlite database" * 100)
        self.assertEqual(self.catalog.status()["state"], "invalid")
        self.assertEqual(len(self.catalog.query()), 5)

    def test_bucket_path_with_uri_delimiters_is_queryable(self) -> None:
        bucket = CollectorBucket(self.root / "odd#name?x" / "bucket")
        catalog = Catalog(bucket)
        stored = bucket.record(
            connector="human-dropbox",
            origin_kind="local-path",
            system="human-dropbox",
            instance=None,
            upstream_id="a.md",
            upstream_version=None,
            locator="a.md",
            artifact_bytes=b"a",
            artifact_filename="a.md",
            handling={"cui": False, "markings": [], "detected_banner": None, "source_scope": "restricted"},
        )
        catalog.reindex()
        self.assertEqual(self._ids(catalog.query()), [stored.receipt["receipt_id"]])
        self.assertEqual(catalog.status()["state"], "current")
        self.assertEqual(catalog.check()["status"], "ok")

    def _damage_data_table(self) -> None:
        with contextlib.closing(sqlite3.connect(self.catalog.path)) as conn, conn:
            conn.execute("DROP TABLE markings")

    def test_damaged_data_table_is_rebuilt_on_query(self) -> None:
        self._populate()
        self.catalog.reindex()
        self._damage_data_table()
        self.assertEqual(len(self.catalog.query(marking="CUI//SP-PRVCY")), 1)
        self.assertEqual(self.catalog.check()["status"], "ok")

    def test_damaged_data_table_is_refused_when_rebuild_disabled(self) -> None:
        self._populate()
        self.catalog.reindex()
        self._damage_data_table()
        with self.assertRaisesRegex(CatalogError, "invalid"):
            self.catalog.query(rebuild=False)

    def test_check_reports_damaged_data_table_without_modifying_it(self) -> None:
        self._populate()
        self.catalog.reindex()
        self._damage_data_table()
        before = self.catalog.path.read_bytes()
        report = self.catalog.check()
        self.assertEqual((report["status"], report["state"]), ("mismatch", "invalid"))
        self.assertEqual(self.catalog.path.read_bytes(), before)

    def test_check_reports_missing_extra_and_changed_rows(self) -> None:
        self._populate()
        self.catalog.reindex()
        victim = self.bucket.iter_receipts()[0]["receipt_id"]
        other = self.bucket.iter_receipts()[1]["receipt_id"]
        with contextlib.closing(sqlite3.connect(self.catalog.path)) as conn, conn:
            conn.execute("DELETE FROM receipts WHERE receipt_id = ?", (victim,))
            conn.execute("DELETE FROM markings WHERE receipt_id = ?", (victim,))
            conn.execute("UPDATE receipts SET cui = 1 WHERE receipt_id = ?", (other,))
            conn.execute(
                "INSERT INTO receipts (receipt_id, observed_at, connector, system, upstream_id, upstream_key,"
                " scan_completeness, cui, source_scope, artifact_sha256, is_latest)"
                " VALUES ('rcpt-000000000000000000000000', '2026-01-01T00:00:00Z', 'jira', 'jira', 'X', 'k',"
                " 'complete', 0, 'public', ?, 1)",
                ("0" * 64,),
            )
        report = self.catalog.check()
        self.assertEqual(report["status"], "mismatch")
        self.assertEqual(report["missing_from_catalog"], [victim])
        self.assertEqual(report["extra_in_catalog"], ["rcpt-000000000000000000000000"])
        self.assertEqual(report["changed"], [other])

    def test_check_does_not_modify_a_stale_or_missing_catalog(self) -> None:
        self._populate()
        report = self.catalog.check()
        self.assertEqual(report["status"], "mismatch")
        self.assertEqual(report["state"], "missing")
        self.assertFalse(self.catalog.path.exists())

    def test_verify_still_hashes_blobs_and_ignores_catalog(self) -> None:
        stored = self._record("doc.txt", b"immutable payload")
        self.catalog.reindex()
        with contextlib.closing(sqlite3.connect(self.catalog.path)) as conn:
            columns = {row[1] for table in ("receipts", "markings", "meta")
                       for row in conn.execute(f"PRAGMA table_info({table})")}
        self.assertFalse({c for c in columns if "verif" in c.lower()})
        (self.bucket.root / stored.receipt["artifact"]["blob_path"]).write_bytes(b"tampered payload")
        self.assertEqual(self.catalog.status()["state"], "current")
        self.assertEqual(self.catalog.check()["status"], "ok")
        with self.assertRaises(BucketError):
            self.bucket.verify()

    def test_refuses_symlinked_catalog_path(self) -> None:
        self._populate()
        target = self.root / "elsewhere.sqlite"
        target.write_bytes(b"")
        (self.bucket.root / "index").mkdir(parents=True, exist_ok=True)
        self.catalog.path.symlink_to(target)
        with self.assertRaises(BucketError):
            self.catalog.reindex()
        self.assertEqual(target.read_bytes(), b"")


class CatalogCliTests(unittest.TestCase):
    def _run_json(self, argv: list[str], *, expect: int = 0) -> Any:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = run(argv)
        self.assertEqual(rc, expect)
        return json.loads(out.getvalue())

    def test_reindex_query_and_check_index_commands(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            inbox = root / "inbox"
            inbox.mkdir()
            (inbox / "guide.md").write_text("# Guide\n", encoding="utf-8")
            (inbox / "secret.md").write_bytes(CUI_BANNER)
            bucket = str(root / "bucket")
            self._run_json(["dropbox", "scan", str(inbox), "--bucket", bucket])

            reindex = self._run_json(["bucket", "reindex", "--bucket", bucket])
            self.assertEqual(reindex["receipts_indexed"], 2)

            rows = self._run_json(["bucket", "query", "--bucket", bucket, "--cui"])
            self.assertEqual([r["upstream_id"] for r in rows], ["secret.md"])
            rows = self._run_json(["bucket", "query", "--bucket", bucket, "--no-cui", "--latest-only"])
            self.assertEqual([r["upstream_id"] for r in rows], ["guide.md"])
            listed = self._run_json(["bucket", "list", "--bucket", bucket])
            self.assertEqual(
                self._run_json(["bucket", "query", "--bucket", bucket]),
                listed,
            )

            self.assertEqual(self._run_json(["bucket", "check-index", "--bucket", bucket])["status"], "ok")

            Path(bucket, "index", "catalog.sqlite").unlink()
            bad = self._run_json(["bucket", "check-index", "--bucket", bucket], expect=1)
            self.assertEqual(bad["state"], "missing")

            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                rc = run(["bucket", "query", "--bucket", bucket, "--no-rebuild"])
            self.assertEqual(rc, 1)
            self.assertIn("missing", err.getvalue())


if __name__ == "__main__":
    unittest.main()
