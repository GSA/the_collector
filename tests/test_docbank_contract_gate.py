"""The real-docbank CI lane fails closed: a missing build, wrong pin, empty selection or skipped suite never passes.

Audience: collector maintainers. Synthetic only; no docbank binary or Go toolchain is needed here.
"""

from __future__ import annotations

import stat
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))

import run_docbank_contract as gate  # noqa: E402

PIN = {"commit": "827cb938dee8776cbfcf49799d9e14bb0c339fef"}
CLASSES = [name for _module, name in gate.REQUIRED_SUITES]


def counts(**override: tuple[int, int]) -> dict[str, tuple[int, int]]:
    """Per-class (executed, skipped), every required class healthy unless overridden."""
    return {**{name: (5, 0) for name in CLASSES}, **override}


class EvaluateTests(unittest.TestCase):
    def test_every_required_class_executed_without_skips_passes(self) -> None:
        self.assertEqual(gate.evaluate(counts(), successful=True), [])

    def test_a_skipped_contract_suite_fails(self) -> None:
        problems = gate.evaluate(counts(**{CLASSES[0]: (5, 5)}), successful=True)
        self.assertTrue(any(CLASSES[0] in p and "skipped" in p for p in problems), problems)

    def test_a_class_that_selected_no_tests_fails(self) -> None:
        problems = gate.evaluate(counts(**{CLASSES[1]: (0, 0)}), successful=True)
        self.assertTrue(any(CLASSES[1] in p for p in problems), problems)

    def test_a_class_missing_from_the_run_fails(self) -> None:
        partial = counts()
        del partial[CLASSES[2]]
        self.assertTrue(any(CLASSES[2] in p for p in gate.evaluate(partial, successful=True)))

    def test_a_failing_test_fails(self) -> None:
        self.assertTrue(gate.evaluate(counts(), successful=False))

    def test_the_embedded_primary_mode_daemon_class_is_required(self) -> None:
        self.assertIn("PinnedDaemonPrimaryModeTests", CLASSES)


class BinaryCheckTests(unittest.TestCase):
    def script(self, body: str) -> Path:
        tmp = tempfile.TemporaryDirectory(prefix="gate-")
        self.addCleanup(tmp.cleanup)
        path = Path(tmp.name) / "docbank"
        path.write_text(f"#!/bin/sh\n{body}\n", encoding="utf-8")
        path.chmod(path.stat().st_mode | stat.S_IXUSR)
        return path

    def test_missing_binary_is_a_problem(self) -> None:
        self.assertIsNotNone(gate.check_binary("", PIN))
        self.assertIsNotNone(gate.check_binary("/nonexistent/docbank", PIN))

    def test_binary_built_from_another_commit_is_a_problem(self) -> None:
        other = self.script("echo 'docbank 0123456789abcdef'")
        self.assertIn("pin", gate.check_binary(str(other), PIN) or "")

    def test_binary_reporting_the_pinned_commit_passes(self) -> None:
        good = self.script(f"echo 'docbank {PIN['commit'][:12]}'")
        self.assertIsNone(gate.check_binary(str(good), PIN))


if __name__ == "__main__":
    unittest.main()
