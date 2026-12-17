"""Contract test: `collector export docbank` against a real docbank daemon built from the pinned commit.

Runs only when COLLECTOR_DOCBANK_BIN names a binary built by scripts/build_scratch_docbank.py (otherwise skipped).
Every test starts its own scratch daemon: loopback only, a throwaway vault, its own HOME and API key, and
`[intake] api_only = true`. It never contacts a live instance and changes no timer or real cursor. The same
scenarios run against an in-process synthetic vault in tests/test_docbank_publish.py.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

from docbank_scenarios import DocbankScenarios

from collector.docbank_client import DocbankClient

PIN = json.loads((Path(__file__).resolve().parent / "docbank_pin.json").read_text(encoding="utf-8"))
BINARY = os.environ.get("COLLECTOR_DOCBANK_BIN", "").strip()
API_KEY = "scratch-contract-key-0123456789abcdef0123456789"
CONFIG = """[server]
bind_addr = "127.0.0.1"
api_port = 0
api_key = "{key}"
idle_timeout = "0"

[web]
enabled = false

[intake]
api_only = true
"""


@unittest.skipUnless(BINARY, "set COLLECTOR_DOCBANK_BIN to a binary from scripts/build_scratch_docbank.py")
class PinnedDocbankContractTests(DocbankScenarios, unittest.TestCase):
    def fresh_vault(self) -> None:
        tmp = tempfile.TemporaryDirectory(prefix="dbc-")
        self.addCleanup(tmp.cleanup)
        home = Path(tmp.name) / "h"
        vault = Path(tmp.name) / "v"
        home.mkdir(mode=0o700)
        vault.mkdir(mode=0o700)
        config = vault / "config.toml"
        config.write_text(CONFIG.format(key=API_KEY), encoding="utf-8")
        config.chmod(0o600)
        env = {
            "PATH": os.environ.get("PATH", ""),
            "HOME": str(home),
            "DOCBANK_HOME": str(vault),
            "XDG_STATE_HOME": str(home / "state"),
        }
        version = subprocess.run([BINARY, "version"], env=env, capture_output=True, text=True, check=True).stdout
        self.assertIn(
            PIN["commit"][:12], version, "binary is not the pinned build; run scripts/build_scratch_docbank.py"
        )
        proc = subprocess.Popen(
            [BINARY, "daemon", "run"],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        self.addCleanup(self._stop, proc)
        self.vault_url = self._wait_for_address(vault, proc)
        self.vault_key = API_KEY
        probe = DocbankClient(self.vault_url, API_KEY)
        status, _, restrictions = probe.request("GET", "/restrictions")
        self.assertEqual((status, restrictions["intake_api_only"]), (200, True))

    @staticmethod
    def _wait_for_address(vault: Path, proc: subprocess.Popen[bytes]) -> str:
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise AssertionError(f"scratch docbank exited early with {proc.returncode}")
            for record in vault.glob("daemon.*.json"):
                try:
                    addr = json.loads(record.read_text(encoding="utf-8"))["address"]
                except ValueError, KeyError:
                    continue
                host, _, port = addr.rpartition(":")
                if host in ("127.0.0.1", "localhost"):
                    return f"http://{addr}"
            time.sleep(0.05)
        raise AssertionError("scratch docbank did not publish its address")

    @staticmethod
    def _stop(proc: subprocess.Popen[bytes]) -> None:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGTERM)
            try:
                proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait(timeout=10)

    def trash(self, node_id: int) -> None:
        client = DocbankClient(self.vault_url, API_KEY)
        node = client.get_node(node_id)
        assert node is not None
        client.request("POST", f"/nodes/{node_id}/trash", headers={"If-Match": f'"{node.revision}"'})


if __name__ == "__main__":
    unittest.main()
