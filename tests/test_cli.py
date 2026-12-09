"""End-to-end CLI smoke tests for collector subcommands."""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path

from collector.cli import run
from collector.cursors import CursorStore, ScopeCursor


class CliTests(unittest.TestCase):
    def _run_json(self, argv: list[str]) -> object:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = run(argv)
        self.assertEqual(rc, 0)
        return json.loads(out.getvalue())

    def test_cli_bucket_dropbox_export_and_verify_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bucket_dir = root / "bucket"
            inbox_dir = root / "inbox"
            drop_dir = root / "librarian-drop"
            inbox_dir.mkdir()
            (inbox_dir / "guide.md").write_text("# Operator Guide\nSteps.\n", encoding="utf-8")

            self._run_json(["bucket", "init", "--bucket", str(bucket_dir)])

            scan_data = self._run_json(["dropbox", "scan", str(inbox_dir), "--bucket", str(bucket_dir)])
            assert isinstance(scan_data, dict)
            self.assertEqual(len(scan_data["created_receipts"]), 1)

            exp_data = self._run_json(["export", "librarian-drop", "--bucket", str(bucket_dir), "--out", str(drop_dir)])
            assert isinstance(exp_data, dict)
            self.assertEqual(exp_data["exported_submissions"], 1)

            verify_data = self._run_json(["bucket", "verify", "--bucket", str(bucket_dir)])
            assert isinstance(verify_data, dict)
            self.assertEqual(verify_data["receipts_verified"], 1)

            # Documented `collector email setup URL --rclone-remote ...` ordering works cleanly.
            mail_cfg = root / "mail.env"
            self._run_json(
                [
                    "email",
                    "--config",
                    str(mail_cfg),
                    "setup",
                    "https://script.google.com/macros/s/synth/exec",
                    "--rclone-remote",
                    "my-google-remote",
                ]
            )
            self.assertIn("COLLECTOR_MAIL_RCLONE_REMOTE=my-google-remote", mail_cfg.read_text(encoding="utf-8"))

            # `email eml-get` refuses symlinks cleanly via the shared regular-file guard.
            real_eml = root / "real.eml"
            real_eml.write_text("Subject: Hello\n\nBody\n", encoding="utf-8")
            sym_eml = root / "link.eml"
            sym_eml.symlink_to(real_eml)
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                rc = run(["email", "eml-get", str(sym_eml)])
            self.assertEqual(rc, 1)
            self.assertIn("symlink", err.getvalue().lower())

    def test_cli_incremental_flags_and_status_reporting(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bucket_dir = root / "bucket"
            self._run_json(["bucket", "init", "--bucket", str(bucket_dir)])

            store = CursorStore(bucket_dir)
            store.save_cursor(
                ScopeCursor(
                    profile="default",
                    connector="jira",
                    scope_key="jql:project = PROJ",
                    watermark_updated_at="2026-12-09T12:00:00Z",
                    last_run_at="2026-12-09T12:05:00Z",
                    overlap_seconds=300,
                    last_batch_size=2,
                    last_created_count=2,
                    last_skipped_count=0,
                )
            )
            store.save_cursor(
                ScopeCursor(
                    profile="ops",
                    connector="confluence",
                    scope_key="space:ENG",
                    watermark_updated_at="2026-12-09T14:00:00Z",
                    last_run_at="2026-12-09T14:01:00Z",
                    overlap_seconds=300,
                    last_batch_size=1,
                    last_created_count=0,
                    last_skipped_count=1,
                )
            )

            status_all = self._run_json(["status", "--bucket", str(bucket_dir)])
            assert isinstance(status_all, dict)
            self.assertEqual(status_all["total_scopes"], 2)
            self.assertIsNotNone(status_all["scopes"][0]["lag_seconds"])

            status_filtered = self._run_json(
                ["status", "--bucket", str(bucket_dir), "--profile", "ops", "--connector", "confluence"]
            )
            assert isinstance(status_filtered, dict)
            self.assertEqual(status_filtered["total_scopes"], 1)
            self.assertEqual(status_filtered["scopes"][0]["scope_key"], "space:ENG")

            bucket_status = self._run_json(["bucket", "status", "--bucket", str(bucket_dir), "--connector", "jira"])
            assert isinstance(bucket_status, dict)
            self.assertEqual(bucket_status["total_scopes"], 1)
            self.assertEqual(bucket_status["scopes"][0]["connector"], "jira")

            # Verify parser accepts --incremental, --full-rescan, --overlap-seconds, --profile, --cursor-state
            from collector.cli import build_parser

            parser = build_parser()
            jira_args = parser.parse_args(
                [
                    "jira",
                    "collect",
                    "--jql",
                    "project = PROJ",
                    "--bucket",
                    str(bucket_dir),
                    "--incremental",
                    "--overlap-seconds",
                    "180",
                    "--profile",
                    "ops",
                ]
            )
            self.assertTrue(jira_args.incremental)
            self.assertFalse(jira_args.full_rescan)
            self.assertEqual(jira_args.overlap_seconds, 180)
            self.assertEqual(jira_args.profile, "ops")

            conf_args = parser.parse_args(
                [
                    "confluence",
                    "collect",
                    "--space",
                    "ENG",
                    "--bucket",
                    str(bucket_dir),
                    "--full-rescan",
                ]
            )
            self.assertTrue(conf_args.full_rescan)


if __name__ == "__main__":
    unittest.main()
