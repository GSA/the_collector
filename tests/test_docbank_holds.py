"""Policy holds for `collector export docbank` against the synthetic in-process vault (runs in every test run)."""

from __future__ import annotations

import contextlib
import io
import json
import unittest

from docbank_hold_scenarios import HoldScenarios
from fake_docbank import FakeDocbank

from collector.cli import run


class FakeVaultHoldTests(HoldScenarios, unittest.TestCase):
    def fresh_vault(self) -> None:
        self.vault = FakeDocbank().start()
        self.addCleanup(self.vault.stop)
        self.vault_url = self.vault.url
        self.vault_key = self.vault.api_key


class HoldCliTests(unittest.TestCase):
    """The flag reaches the publisher and the JSON report carries safe counts (no handling values)."""

    def setUp(self) -> None:
        import tempfile
        from pathlib import Path

        from docbank_scenarios import INTERNAL, RESTRICTED_CUI, _profile

        from collector.bucket import CollectorBucket

        self.vault = FakeDocbank().start()
        self.addCleanup(self.vault.stop)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        cfg = self.root / "config" / "profiles.local.json"
        cfg.parent.mkdir()
        profile = _profile("restricted", True, ("CUI//SP-SYN",))
        cfg.write_text(json.dumps({"schema": "collector.profiles/v1", "profiles": {"alpha": profile}}))
        cfg.chmod(0o600)
        self.key_file = self.root / "docbank.key"
        self.key_file.write_text(self.vault.api_key + "\n")
        self.key_file.chmod(0o600)
        bucket = CollectorBucket(self.root / ".local" / "bucket" / "alpha")
        for upstream_id, handling in (("notes/a.md", INTERNAL), ("notes/b.md", RESTRICTED_CUI)):
            bucket.record(
                connector="human-dropbox",
                origin_kind="local-path",
                system="alpha-dropbox",
                instance=None,
                upstream_id=upstream_id,
                upstream_version=None,
                locator=upstream_id,
                artifact_bytes=f"synthetic {upstream_id}\n".encode(),
                artifact_filename=upstream_id.rsplit("/", 1)[1],
                handling=handling,
            )

    def _run(self, *extra: str) -> tuple[int, str, str]:
        argv = [
            "export", "docbank", "--root", str(self.root), "--profile", "alpha", "--consumer", "vault-a",
            "--url", self.vault.url, "--api-key-file", str(self.key_file), "--parent-path", "/intake",
            "--target-source-scope", "internal", *extra,
        ]  # fmt: skip
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            return run(argv), out.getvalue(), err.getvalue()

    def test_default_refuses_the_whole_window(self) -> None:
        code, out, err = self._run()
        self.assertEqual((code, out, self.vault.writes()), (1, "", []))
        self.assertIn("nothing written", err)

    def test_hold_mode_publishes_the_rest_and_reports_safe_counts(self) -> None:
        code, out, _ = self._run("--on-policy-violation", "hold")
        self.assertEqual(code, 0)
        report = json.loads(out)
        self.assertEqual((report["created"], report["held"], report["acked_seq"]), (1, 1, 2))
        self.assertEqual(report["held_reasons"], {"target-cui": 1, "target-markings": 1, "target-source-scope": 1})
        self.assertNotIn("SP-SYN", out)
        writes = len(self.vault.writes())
        code, out, _ = self._run("--on-policy-violation", "hold")
        again = json.loads(out)
        self.assertEqual((code, again["held"], again["holds_outstanding"], len(self.vault.writes())), (0, 1, 1, writes))

    def test_an_unknown_mode_is_a_usage_error(self) -> None:
        with self.assertRaises(SystemExit):
            self._run("--on-policy-violation", "skip")
