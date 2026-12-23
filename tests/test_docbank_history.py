"""`collector export docbank --history all` against the synthetic in-process vault (runs in every test run)."""

from __future__ import annotations

import contextlib
import io
import json
import unittest

from docbank_fake_backend import FakeVaultBackend
from docbank_history_scenarios import HistoryScenarios

from collector.cli import run


class FakeVaultHistoryTests(FakeVaultBackend, HistoryScenarios, unittest.TestCase):
    def test_cli_plumbs_history_and_rejects_unknown_values(self) -> None:
        self.doc("SYN-1", "1", b"body A\n")
        self.doc("SYN-1", "2", b"body B\n")
        key = self.root / "docbank.key"
        key.write_text(self.vault_key + "\n")
        key.chmod(0o600)
        argv = [
            "export", "docbank", "--root", str(self.root), "--profile", "alpha", "--consumer", "cli-vault",
            "--url", self.vault_url, "--api-key-file", str(key), "--target-source-scope", "internal",
        ]  # fmt: skip
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(run([*argv, "--history", "all"]), 0)
        report = json.loads(out.getvalue())
        self.assertEqual((report["created"], report["revised"], report["history"]), (1, 1, "all"))
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            run([*argv, "--history", "everything"])


if __name__ == "__main__":
    unittest.main()
