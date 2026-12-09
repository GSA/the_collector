"""End-to-end CLI smoke tests for collector subcommands."""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path

from collector.cli import run


class CliTests(unittest.TestCase):
    def test_cli_bucket_dropbox_export_and_verify_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bucket_dir = root / "bucket"
            inbox_dir = root / "inbox"
            drop_dir = root / "librarian-drop"
            inbox_dir.mkdir()
            (inbox_dir / "guide.md").write_text("# Operator Guide\nSteps.\n", encoding="utf-8")

            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = run(["bucket", "init", "--bucket", str(bucket_dir)])
            self.assertEqual(rc, 0)

            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = run(["dropbox", "scan", str(inbox_dir), "--bucket", str(bucket_dir)])
            self.assertEqual(rc, 0)
            scan_data = json.loads(out.getvalue())
            self.assertEqual(len(scan_data["created_receipts"]), 1)

            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = run(["export", "librarian-drop", "--bucket", str(bucket_dir), "--out", str(drop_dir)])
            self.assertEqual(rc, 0)
            exp_data = json.loads(out.getvalue())
            self.assertEqual(exp_data["exported_submissions"], 1)

            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = run(["bucket", "verify", "--bucket", str(bucket_dir)])
            self.assertEqual(rc, 0)
            self.assertEqual(json.loads(out.getvalue())["receipts_verified"], 1)

            # Documented `collector email setup URL --rclone-remote ...` ordering works cleanly.
            mail_cfg = root / "mail.env"
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = run(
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
            self.assertEqual(rc, 0)
            self.assertIn("COLLECTOR_MAIL_RCLONE_REMOTE=my-google-remote", mail_cfg.read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
