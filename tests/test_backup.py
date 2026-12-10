"""Tests for non-destructive off-host backup and the isolated restore-verify drill."""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import os
import stat
import subprocess
import tempfile
import unittest
from collections.abc import Sequence
from pathlib import Path
from unittest import mock

from collector.backup import (
    BackupError,
    LocalRemote,
    S3Remote,
    backup_bucket,
    iter_snapshot_ids,
    parse_remote,
    restore_verify,
)
from collector.bucket import CollectorBucket
from collector.catalog import Catalog
from collector.changes import ack_consumer, list_changes
from collector.cli import run
from collector.cursors import CursorStore, ScopeCursor


def _record(bucket: CollectorBucket, name: str, payload: bytes, version: str | None = None) -> None:
    bucket.record(
        connector="human-dropbox",
        origin_kind="local-path",
        system="human-dropbox",
        instance=None,
        upstream_id=name,
        upstream_version=version,
        locator=name,
        artifact_bytes=payload,
        artifact_filename=name,
        handling={"cui": False, "markings": [], "detected_banner": None, "source_scope": "internal"},
    )


class BackupRestoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.bucket = CollectorBucket(self.root / "bucket")
        self.bucket.initialize()
        _record(self.bucket, "a.txt", b"alpha v1\n")
        _record(self.bucket, "a.txt", b"alpha v2\n")  # same upstream id: receipt history
        _record(self.bucket, "b.txt", b"beta\n")
        CursorStore(self.bucket).save_cursor(
            ScopeCursor(profile="alpha", connector="jira", scope_key="k", watermark_updated_at="2026-01-01T00:00:00Z")
        )
        ack_consumer(self.bucket, "librarian", 2)
        self.remote_dir = self.root / "remote"
        self.remote = LocalRemote(self.remote_dir)

    def _blob_files(self, base: Path) -> list[Path]:
        return sorted((base / "blobs" / "sha256").glob("*/*"))

    def test_backup_then_isolated_restore_preserves_bytes_history_cursors_and_modes(self) -> None:
        result = backup_bucket(self.bucket, self.remote)
        self.assertEqual(result["blobs"], 3)
        self.assertEqual(result["receipts"], 3)
        restored = self.root / "restore"
        report = restore_verify(self.remote, restored, expected_manifest_sha256=result["manifest_sha256"])
        self.assertEqual(report["status"], "verified")
        self.assertEqual(report["snapshot_id"], result["snapshot_id"])
        self.assertEqual(report["receipts_verified"], 3)
        self.assertEqual(report["blob_refs_verified"], 3)
        self.assertEqual(report["cursor_scopes"], 1)

        copy = CollectorBucket(restored)
        self.assertEqual(
            [r["receipt_id"] for r in copy.iter_receipts()],
            [r["receipt_id"] for r in self.bucket.iter_receipts()],
        )
        self.assertEqual(
            [(p.name, p.read_bytes()) for p in self._blob_files(restored)],
            [(p.name, p.read_bytes()) for p in self._blob_files(self.bucket.root)],
        )
        self.assertEqual(list_changes(copy), list_changes(self.bucket))
        self.assertEqual(
            CursorStore(copy).get_cursor("jira", "k", profile="alpha").watermark_updated_at,  # type: ignore[union-attr]
            "2026-01-01T00:00:00Z",
        )
        self.assertEqual(
            (restored / "state" / "consumers" / "librarian.json").read_bytes(),
            (self.bucket.root / "state" / "consumers" / "librarian.json").read_bytes(),
        )
        history = json.loads(next((restored / "index" / "by-upstream").glob("*.json")).read_text())
        self.assertIn(len(history["history"]), {1, 2})
        self.assertEqual(stat.S_IMODE(restored.stat().st_mode), 0o700)
        for path in restored.rglob("*"):
            want = 0o700 if path.is_dir() else 0o600
            self.assertEqual(stat.S_IMODE(path.lstat().st_mode), want, path)
        # The lock file is machine-local and never backed up.
        self.assertNotIn(".bucket.lock", {p.name for p in (self.remote_dir / "snapshot-files").rglob("*")})

    def test_backup_excludes_disposable_lookup_catalog(self) -> None:
        Catalog(self.bucket).reindex()
        result = backup_bucket(self.bucket, self.remote)
        manifest = json.loads(self.remote.get(f"snapshots/{result['snapshot_id']}/manifest.json"))
        self.assertNotIn("catalog.sqlite", json.dumps(manifest))
        restored = self.root / "restore"
        report = restore_verify(self.remote, restored, expected_manifest_sha256=result["manifest_sha256"])
        self.assertEqual(report["status"], "verified")
        self.assertFalse((restored / "index" / "catalog.sqlite").exists())

    def test_local_loss_never_propagates_and_old_snapshot_still_restores(self) -> None:
        first = backup_bucket(self.bucket, self.remote)
        before = {k: self.remote.get(k) for k in self.remote.list_keys("")}
        self._blob_files(self.bucket.root)[0].unlink()
        with self.assertRaisesRegex(BackupError, "missing local blob"):
            backup_bucket(self.bucket, self.remote)
        after = {k: self.remote.get(k) for k in self.remote.list_keys("")}
        self.assertEqual(after, before)
        report = restore_verify(self.remote, self.root / "recovered", snapshot_id=first["snapshot_id"])
        self.assertEqual(report["blob_refs_verified"], 3)

    def test_repeat_backup_of_unchanged_bucket_is_idempotent(self) -> None:
        first = backup_bucket(self.bucket, self.remote)
        before = {k: self.remote.get(k) for k in self.remote.list_keys("")}
        second = backup_bucket(self.bucket, self.remote)
        self.assertEqual(second["objects_stored"], 0)
        after = {k: self.remote.get(k) for k in self.remote.list_keys("")}
        for key, data in before.items():
            self.assertEqual(after[key], data)
        self.assertTrue(set(after) >= set(before))
        self.assertTrue(first["snapshot_id"])

    def test_backup_refuses_when_existing_remote_object_differs(self) -> None:
        backup_bucket(self.bucket, self.remote)
        blob = next((self.remote_dir / "blobs").rglob("*/*/*"))
        blob.write_bytes(b"bit rot")
        _record(self.bucket, "c.txt", b"gamma\n")
        snapshots = iter_snapshot_ids(self.remote)
        with self.assertRaisesRegex(BackupError, "differs from the local bytes"):
            backup_bucket(self.bucket, self.remote)
        self.assertEqual(iter_snapshot_ids(self.remote), snapshots)
        # Same receipt id with different bytes (for example from another bucket) is refused too.
        receipt = next((self.remote_dir / "receipts").glob("*.json"))
        receipt.write_bytes(b"{}")
        with self.assertRaisesRegex(BackupError, "differs from the local bytes"):
            backup_bucket(self.bucket, self.remote)

    def test_backup_refuses_missing_receipt_still_referenced_by_index(self) -> None:
        backup_bucket(self.bucket, self.remote)
        next(self.bucket.receipts_dir.glob("rcpt-*.json")).unlink()
        snapshots = iter_snapshot_ids(self.remote)
        with self.assertRaisesRegex(BackupError, "references missing receipt"):
            backup_bucket(self.bucket, self.remote)
        self.assertEqual(iter_snapshot_ids(self.remote), snapshots)

    def test_default_restore_picks_latest_published_snapshot_within_one_second(self) -> None:
        with mock.patch("collector.backup.utc_now_iso", return_value="2026-01-01T00:00:00Z"):
            backup_bucket(self.bucket, self.remote)
            for n in range(5):
                _record(self.bucket, f"extra{n}.txt", f"x{n}\n".encode())
                last = backup_bucket(self.bucket, self.remote)
        ids = iter_snapshot_ids(self.remote)
        self.assertEqual(ids[-1], last["snapshot_id"])
        report = restore_verify(self.remote, self.root / "latest")
        self.assertEqual(report["snapshot_id"], last["snapshot_id"])
        self.assertEqual(report["receipts_verified"], 8)

    def test_second_backup_skips_present_objects(self) -> None:
        first = backup_bucket(self.bucket, self.remote)
        _record(self.bucket, "c.txt", b"gamma\n")
        second = backup_bucket(self.bucket, self.remote)
        self.assertGreater(second["objects_already_present"], 0)
        self.assertEqual(len(iter_snapshot_ids(self.remote)), 2)
        # Restoring the older snapshot still works.
        report = restore_verify(self.remote, self.root / "old", snapshot_id=first["snapshot_id"])
        self.assertEqual(report["receipts_verified"], 3)

    def test_restore_refuses_tampered_remote_blob(self) -> None:
        backup_bucket(self.bucket, self.remote)
        blob = next((self.remote_dir / "blobs").rglob("*/*/*"))
        os.chmod(blob, 0o600)
        blob.write_bytes(b"tampered")
        dest = self.root / "restore"
        with self.assertRaisesRegex(BackupError, "Tampered"):
            restore_verify(self.remote, dest)
        self.assertFalse(dest.exists())

    def test_restore_refuses_tampered_receipt_and_snapshot_file(self) -> None:
        backup_bucket(self.bucket, self.remote)
        for sub in ("receipts", "snapshot-files"):
            target = next(p for p in (self.remote_dir / sub).rglob("*") if p.is_file())
            original = target.read_bytes()
            target.write_bytes(original + b" ")
            with self.assertRaisesRegex(BackupError, "Tampered"):
                restore_verify(self.remote, self.root / f"r-{sub}")
            target.write_bytes(original)

    def test_restore_refuses_tampered_manifest_and_pin_mismatch(self) -> None:
        result = backup_bucket(self.bucket, self.remote)
        manifest = self.remote_dir / "snapshots" / result["snapshot_id"] / "manifest.json"
        with self.assertRaisesRegex(BackupError, "expected"):
            restore_verify(self.remote, self.root / "pin", expected_manifest_sha256="0" * 64)
        manifest.write_bytes(manifest.read_bytes().replace(b"bucket_schema", b"bucket_schemX", 1))
        with self.assertRaisesRegex(BackupError, "does not match"):
            restore_verify(self.remote, self.root / "man")

    def test_restore_refuses_missing_remote_blob(self) -> None:
        backup_bucket(self.bucket, self.remote)
        next((self.remote_dir / "blobs").rglob("*/*/*")).unlink()
        with self.assertRaisesRegex(BackupError, "not found"):
            restore_verify(self.remote, self.root / "restore")

    def test_incomplete_snapshot_without_manifest_is_invisible(self) -> None:
        result = backup_bucket(self.bucket, self.remote)
        (self.remote_dir / "snapshots" / result["snapshot_id"] / "manifest.json").unlink()
        with self.assertRaisesRegex(BackupError, "No complete snapshots"):
            restore_verify(self.remote, self.root / "restore")

    def test_restore_destination_must_be_isolated_and_empty(self) -> None:
        backup_bucket(self.bucket, self.remote)
        with self.assertRaisesRegex(BackupError, "isolated"):
            restore_verify(self.remote, self.bucket.root / "sub", live_bucket_root=self.bucket.root)
        with self.assertRaisesRegex(BackupError, "overlap"):
            restore_verify(self.remote, self.remote_dir / "inside")
        busy = self.root / "busy"
        busy.mkdir()
        (busy / "x").write_text("x")
        with self.assertRaisesRegex(BackupError, "empty"):
            restore_verify(self.remote, busy)

    def test_backup_rejects_overlapping_remote_and_tampered_local_blob(self) -> None:
        with self.assertRaisesRegex(BackupError, "overlap"):
            backup_bucket(self.bucket, LocalRemote(self.bucket.root / "backup"))
        blob = self._blob_files(self.bucket.root)[0]
        blob.write_bytes(b"corrupt")
        with self.assertRaisesRegex(BackupError, "Integrity failure"):
            backup_bucket(self.bucket, self.remote)
        self.assertEqual(self.remote.list_keys(""), set())

    def test_remote_is_bound_to_one_profile(self) -> None:
        backup_bucket(self.bucket, self.remote, profile="alpha")
        with self.assertRaisesRegex(BackupError, "bound to profile"):
            backup_bucket(self.bucket, self.remote, profile="beta")
        with self.assertRaisesRegex(BackupError, "belongs to profile"):
            restore_verify(self.remote, self.root / "restore", profile="beta")
        self.assertEqual(restore_verify(self.remote, self.root / "ok", profile="alpha")["profile"], "alpha")

    def test_backup_rejects_foreign_profile_cursor(self) -> None:
        CursorStore(self.bucket).save_cursor(ScopeCursor(profile="beta", connector="jira", scope_key="z"))
        with self.assertRaisesRegex(BackupError, "other profiles"):
            backup_bucket(self.bucket, self.remote, profile="alpha")
        self.assertEqual(iter_snapshot_ids(self.remote), [])

    def test_restore_rejects_foreign_profile_cursor_in_snapshot(self) -> None:
        CursorStore(self.bucket).save_cursor(ScopeCursor(profile="beta", connector="jira", scope_key="z"))
        result = backup_bucket(self.bucket, self.remote)  # unbound backup (profile=None) still records cursors
        manifest = self.remote_dir / "snapshots" / result["snapshot_id"] / "manifest.json"
        doc = json.loads(manifest.read_text())
        doc["profile"] = "alpha"
        raw = json.dumps(doc, indent=2, sort_keys=True).encode() + b"\n"
        manifest.write_bytes(raw)
        (manifest.parent / "manifest.sha256").write_text(f"{hashlib.sha256(raw).hexdigest()}  manifest.json\n")
        with self.assertRaisesRegex(BackupError, "other profiles"):
            restore_verify(self.remote, self.root / "restore")
        self.assertFalse((self.root / "restore").exists())

    def test_local_remote_is_private(self) -> None:
        backup_bucket(self.bucket, self.remote)
        self.assertEqual(stat.S_IMODE(self.remote_dir.stat().st_mode), 0o700)
        for path in self.remote_dir.rglob("*"):
            want = 0o700 if path.is_dir() else 0o600
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), want, path)

    def test_cli_backup_and_restore_verify(self) -> None:
        def call(argv: list[str]) -> dict:
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                self.assertEqual(run(argv), 0)
            return json.loads(out.getvalue())

        res = call(["bucket", "backup", "--bucket", str(self.bucket.root), "--remote", str(self.remote_dir)])
        rep = call(
            [
                "bucket",
                "restore-verify",
                "--bucket",
                str(self.bucket.root),
                "--remote",
                str(self.remote_dir),
                "--dest",
                str(self.root / "cli-restore"),
                "--expect-manifest-sha256",
                res["manifest_sha256"],
            ]  # fmt: skip
        )
        self.assertEqual(rep["status"], "verified")
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            rc = run(
                [
                    "bucket",
                    "restore-verify",
                    "--bucket",
                    str(self.bucket.root),
                    "--remote",
                    str(self.remote_dir),
                    "--dest",
                    str(self.bucket.root / "inner"),
                ]  # fmt: skip
            )
        self.assertEqual(rc, 1)


class FakeAws:
    """In-memory stand-in for `aws s3api` honouring --if-none-match."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.calls: list[list[str]] = []

    def __call__(self, argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
        args = list(argv)
        self.calls.append(args)
        opt = {args[i]: args[i + 1] for i in range(3, len(args) - 1) if args[i].startswith("--")}
        cmd = args[2]
        if cmd == "put-object":
            if opt["--key"] in self.objects:
                return subprocess.CompletedProcess(args, 254, "", "An error occurred (PreconditionFailed)")
            self.objects[opt["--key"]] = Path(opt["--body"]).read_bytes()
            return subprocess.CompletedProcess(args, 0, "{}", "")
        if cmd == "get-object":
            if opt["--key"] not in self.objects:
                return subprocess.CompletedProcess(args, 254, "", "NoSuchKey")
            Path(args[-1]).write_bytes(self.objects[opt["--key"]])
            return subprocess.CompletedProcess(args, 0, "{}", "")
        if cmd == "list-objects-v2":
            keys = sorted(k for k in self.objects if k.startswith(opt["--prefix"]))
            return subprocess.CompletedProcess(args, 0, json.dumps(keys or None), "")
        return subprocess.CompletedProcess(args, 2, "", "unsupported")


class S3RemoteTests(unittest.TestCase):
    def test_s3_roundtrip_uses_conditional_kms_writes_and_never_deletes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bucket = CollectorBucket(root / "bucket")
            bucket.initialize()
            _record(bucket, "a.txt", b"alpha\n")
            fake = FakeAws()
            remote = S3Remote("evidence", "team/alpha", kms_key_id="alias/key", runner=fake)
            result = backup_bucket(bucket, remote, profile="alpha")
            _record(bucket, "b.txt", b"beta\n")
            again = backup_bucket(bucket, remote, profile="alpha")
            self.assertGreater(again["objects_already_present"], 0)
            again = backup_bucket(bucket, remote, profile="alpha")
            self.assertEqual(again["objects_stored"], 0)
            self.assertTrue(all(k.startswith("team/alpha/") for k in fake.objects))
            puts = [c for c in fake.calls if c[2] == "put-object"]
            self.assertTrue(puts)
            for call in puts:
                self.assertIn("--if-none-match", call)
                self.assertEqual(call[call.index("--server-side-encryption") + 1], "aws:kms")
                self.assertEqual(call[call.index("--ssekms-key-id") + 1], "alias/key")
            self.assertFalse(any("delete" in c[2] or c[2] in {"copy-object"} for c in fake.calls))
            report = restore_verify(remote, root / "restore", snapshot_id=result["snapshot_id"])
            self.assertEqual(report["receipts_verified"], 1)
            blob_key = next(k for k in fake.objects if "/blobs/" in k)
            fake.objects[blob_key] = b"tampered"
            with self.assertRaisesRegex(BackupError, "Tampered"):
                restore_verify(remote, root / "restore2")

    def test_parse_remote(self) -> None:
        remote = parse_remote("s3://evidence/team/alpha", kms_key_id="k")
        self.assertIsInstance(remote, S3Remote)
        self.assertEqual(remote.describe(), "s3://evidence/team/alpha")
        with self.assertRaises(BackupError):
            parse_remote("/tmp/x", kms_key_id="k")
        with self.assertRaises(BackupError):
            parse_remote("")


if __name__ == "__main__":
    unittest.main()
