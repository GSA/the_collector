#!/usr/bin/env python3
"""Run the real pinned-docbank contract suites and fail closed (the CI lane in .github/workflows/docbank-contract.yml).

Usage: COLLECTOR_DOCBANK_BIN=$(python3 scripts/build_scratch_docbank.py) python3 scripts/run_docbank_contract.py

Runs only the pinned-daemon classes (publish, history, legacy, holds, embedded primary mode), never the in-process fake
vault suites. Each test starts its own scratch daemon on loopback with a throwaway vault, HOME and API key. The run
fails when the binary is missing or not the pinned build, a required class is absent, selected no tests or skipped any,
or any test fails. It prints executed/skipped totals per class and the duration.
"""

from __future__ import annotations

import importlib
import json
import os
import subprocess
import sys
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PIN = json.loads((ROOT / "tests" / "docbank_pin.json").read_text(encoding="utf-8"))
REQUIRED_SUITES = [
    ("test_docbank_contract", "PinnedDocbankContractTests"),
    ("test_docbank_history_contract", "PinnedDocbankHistoryTests"),
    ("test_docbank_legacy_contract", "PinnedDocbankLegacyTests"),
    ("test_docbank_holds_contract", "PinnedDocbankHoldTests"),
    ("test_docbank_primary_mode", "PinnedDaemonPrimaryModeTests"),
]


def check_binary(path: str, pin: dict[str, str]) -> str | None:
    """Return a problem when `path` is not a runnable docbank built from the pinned commit."""
    if not path or not os.access(path, os.X_OK) or not Path(path).is_file():
        return "COLLECTOR_DOCBANK_BIN is unset or not an executable file; run scripts/build_scratch_docbank.py"
    try:
        out = subprocess.run([path, "version"], capture_output=True, text=True, timeout=30, check=True).stdout
    except (OSError, subprocess.SubprocessError) as exc:
        return f"docbank binary does not run: {exc}"
    if pin["commit"][:12] not in out:
        return f"binary does not report the pin {pin['commit'][:12]}; rebuild with scripts/build_scratch_docbank.py"
    return None


def evaluate(counts: dict[str, tuple[int, int]], successful: bool) -> list[str]:
    """Problems with a finished run; `counts` maps class name to (executed, skipped)."""
    problems = [] if successful else ["a contract test failed or errored"]
    for _module, name in REQUIRED_SUITES:
        if name not in counts:
            problems.append(f"{name}: not part of the run")
            continue
        executed, skipped = counts[name]
        if skipped:
            problems.append(f"{name}: {skipped} test(s) skipped")
        if executed == 0:
            problems.append(f"{name}: no tests executed")
    return problems


class _CountingResult(unittest.TextTestResult):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.seen: dict[str, int] = {}
        self.skipped_by: dict[str, int] = {}

    def startTest(self, test: unittest.TestCase) -> None:
        name = type(test).__name__
        self.seen[name] = self.seen.get(name, 0) + 1
        super().startTest(test)

    def addSkip(self, test: unittest.TestCase, reason: str) -> None:
        name = type(test).__name__
        self.skipped_by[name] = self.skipped_by.get(name, 0) + 1
        super().addSkip(test, reason)


def main() -> int:
    binary = os.environ.get("COLLECTOR_DOCBANK_BIN", "").strip()
    problem = check_binary(binary, PIN)
    if problem:
        print(f"FAIL: {problem}", file=sys.stderr)
        return 1
    os.environ["COLLECTOR_DOCBANK_BIN"] = binary
    for extra in (ROOT / "tests", ROOT / "src"):
        sys.path.insert(0, str(extra))
    suite = unittest.TestSuite()
    missing: list[str] = []
    for module_name, class_name in REQUIRED_SUITES:
        cls = getattr(importlib.import_module(module_name), class_name, None)
        if cls is None:
            missing.append(f"{class_name}: not found in {module_name}")
            continue
        suite.addTests(unittest.defaultTestLoader.loadTestsFromTestCase(cls))
    if missing:
        print("FAIL: " + "; ".join(missing), file=sys.stderr)
        return 1
    started = time.monotonic()
    runner = unittest.TextTestRunner(verbosity=2, resultclass=_CountingResult)
    result = runner.run(suite)
    duration = time.monotonic() - started
    counts = {n: (total - result.skipped_by.get(n, 0), result.skipped_by.get(n, 0)) for n, total in result.seen.items()}
    executed = sum(e for e, _ in counts.values())
    skipped = sum(s for _, s in counts.values())
    print(f"\ndocbank contract lane: pin {PIN['commit'][:12]}, executed {executed}, skipped {skipped}, {duration:.1f}s")
    for name in sorted(counts):
        print(f"  {name}: executed {counts[name][0]}, skipped {counts[name][1]}")
    problems = evaluate(counts, result.wasSuccessful())
    for item in problems:
        print(f"FAIL: {item}", file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
