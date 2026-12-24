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
    def test_a_skipped_contract_suite_fails(self) -> None:
        problems = gate.evaluate(counts(**{CLASSES[0]: (5, 5)}), successful=True)
        self.assertTrue(any(CLASSES[0] in p and "skipped" in p for p in problems), problems)


class BinaryCheckTests(unittest.TestCase):
    def test_binary_built_from_another_commit_is_a_problem(self) -> None:
        tmp = tempfile.TemporaryDirectory(prefix="gate-")
        self.addCleanup(tmp.cleanup)
        path = Path(tmp.name) / "docbank"
        path.write_text("#!/bin/sh\necho 'docbank 0123456789abcdef'\n", encoding="utf-8")
        path.chmod(path.stat().st_mode | stat.S_IXUSR)
        self.assertIn("pin", gate.check_binary(str(path), PIN) or "")


if __name__ == "__main__":
    unittest.main()
