"""Legacy checkpoint adoption against the synthetic in-process vault (runs in every test run)."""

from __future__ import annotations

import contextlib
import io
import json
import unittest

from docbank_legacy_scenarios import LegacyScenarios
from fake_docbank import FakeDocbank

from collector.cli import run


class FakeVaultLegacyTests(LegacyScenarios, unittest.TestCase):
    def fresh_vault(self) -> None:
        self.vault = FakeDocbank().start()
        self.addCleanup(self.vault.stop)
        self.vault_url, self.vault_key = self.vault.url, self.vault.api_key

    def trash(self, node_id: int) -> None:
        self.vault.trash(node_id)

    def test_cli_preflight_then_apply_and_exit_codes(self) -> None:
        stored = self.doc("SYN-1", "1", b"body A\n")
        row = self.legacy_put(stored)
        self.write_checkpoint([row])
        key = self.root / "docbank.key"
        key.write_text(self.vault_key + "\n")
        key.chmod(0o600)
        argv = [
            "export", "docbank-adopt", "--root", str(self.root), "--profile", "alpha", "--consumer", "cli-vault",
            "--url", self.vault_url, "--api-key-file", str(key), "--target-source-scope", "internal",
            "--checkpoint", str(self.checkpoint), "--parent-path", "/synthetic-intake",
        ]  # fmt: skip
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(run(argv), 0)
            self.assertEqual(run([*argv, "--apply"]), 0)
        reports = out.getvalue()
        self.assertIn('"mode": "preflight"', reports)
        self.assertIn('"mode": "apply"', reports)
        self.write_checkpoint([{**row, "sha256": "0" * 64}])
        with contextlib.redirect_stdout(io.StringIO()) as bad:
            self.assertEqual(run([*argv, "--apply"]), 1)
        self.assertEqual(json.loads(bad.getvalue())["adopted_state"], False)


if __name__ == "__main__":
    unittest.main()
