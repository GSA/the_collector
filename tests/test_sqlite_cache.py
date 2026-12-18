"""Tests for the shared derived-cache lifecycle (private temp file, schema check, atomic swap)."""

from __future__ import annotations

import sqlite3
import stat
import tempfile
import unittest
from pathlib import Path

from collector.bucket import BucketError
from collector.sqlite_cache import build_private_cache, schema_usable

DDL = "CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL); CREATE TABLE rows (v TEXT);"


class SqliteCacheTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.target = Path(self._tmp.name) / "index" / "cache.sqlite"

    def _build(self, **kwargs: object) -> None:
        build_private_cache(self.target, DDL, [("schema", "demo/v1")], label="demo", **kwargs)  # type: ignore[arg-type]

    def test_build_is_private_and_usable_and_leaves_no_temp_file(self) -> None:
        self._build()
        self.assertEqual(stat.S_IMODE(self.target.stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(self.target.parent.stat().st_mode), 0o700)
        self.assertEqual([p.name for p in self.target.parent.iterdir()], ["cache.sqlite"])
        self.assertTrue(schema_usable(self.target, "demo/v1", ("rows",)))

    def test_schema_mismatch_or_missing_table_is_unusable(self) -> None:
        self._build()
        self.assertFalse(schema_usable(self.target, "other/v1", ("rows",)))
        self.assertFalse(schema_usable(self.target, "demo/v1", ("absent",)))

    def test_failed_populate_keeps_existing_cache_and_cleans_temp(self) -> None:
        self._build()

        def boom(conn: sqlite3.Connection) -> None:
            raise sqlite3.OperationalError("boom")

        with self.assertRaises(sqlite3.OperationalError):
            self._build(populate=boom)
        self.assertTrue(schema_usable(self.target, "demo/v1", ("rows",)))
        self.assertEqual([p.name for p in self.target.parent.iterdir()], ["cache.sqlite"])

    def test_symlinked_target_is_refused_and_not_followed(self) -> None:
        self.target.parent.mkdir(parents=True)
        elsewhere = Path(self._tmp.name) / "elsewhere.sqlite"
        elsewhere.write_bytes(b"")
        self.target.symlink_to(elsewhere)
        with self.assertRaisesRegex(BucketError, "symlinked demo path"):
            self._build()
        self.assertEqual(elsewhere.read_bytes(), b"")


if __name__ == "__main__":
    unittest.main()
