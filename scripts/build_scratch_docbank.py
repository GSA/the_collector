#!/usr/bin/env python3
"""Build the pinned docbank commit into a scratch directory for tests/test_docbank_contract.py.

Usage: scripts/build_scratch_docbank.py [--dest DIR]   (default: a new private temp directory)

Prints the path of the built binary. Needs git and a Go toolchain that satisfies the docbank go.mod. The build is
local and the binary is only ever run by the contract test against its own scratch vault, never a live instance.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

PIN = Path(__file__).resolve().parent.parent / "tests" / "docbank_pin.json"


def build(dest: Path) -> Path:
    pin = json.loads(PIN.read_text(encoding="utf-8"))
    src = dest / "src"
    subprocess.run(["git", "init", "-q", str(src)], check=True)
    subprocess.run(["git", "-C", str(src), "fetch", "-q", "--depth", "1", pin["repo"], pin["commit"]], check=True)
    subprocess.run(["git", "-C", str(src), "checkout", "-q", "FETCH_HEAD"], check=True)
    head = subprocess.run(
        ["git", "-C", str(src), "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()
    if head != pin["commit"]:
        raise SystemExit(f"fetched {head}, expected pinned {pin['commit']}")
    binary = dest / "docbank"
    ldflags = f"-X go.kenn.io/docbank/internal/version.Commit={pin['commit']}"
    subprocess.run(
        ["go", "build", "-trimpath", "-tags", "fts5", "-ldflags", ldflags, "-o", str(binary), "./cmd/docbank"],
        cwd=src,
        check=True,
        env={**os.environ, "GOFLAGS": "-trimpath"},
    )
    return binary


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dest", help="Empty directory to build in (default: a new temp directory)")
    args = parser.parse_args()
    dest = Path(args.dest) if args.dest else Path(tempfile.mkdtemp(prefix="docbank-pin-"))
    dest.mkdir(parents=True, exist_ok=True, mode=0o700)
    print(build(dest))
    return 0


if __name__ == "__main__":
    sys.exit(main())
