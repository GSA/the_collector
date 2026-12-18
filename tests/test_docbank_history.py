"""`collector export docbank --history all` against the synthetic in-process vault (runs in every test run)."""

from __future__ import annotations

import contextlib
import io
import json
import unittest

from docbank_history_scenarios import HistoryScenarios
from fake_docbank import FakeDocbank

from collector.cli import run


class FakeVaultHistoryTests(HistoryScenarios, unittest.TestCase):
    def fresh_vault(self) -> None:
        self.vault = FakeDocbank().start()
        self.addCleanup(self.vault.stop)
        self.vault_url, self.vault_key = self.vault.url, self.vault.api_key

    def trash(self, node_id: int) -> None:
        self.vault.trash(node_id)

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
