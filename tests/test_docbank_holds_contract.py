"""Policy-hold scenarios against a real docbank daemon built from the pinned commit (skipped without a binary).

Same scratch-daemon setup and safety rules as tests/test_docbank_contract.py; the hold scenarios themselves live in
tests/docbank_hold_scenarios.py and also run against the synthetic vault in tests/test_docbank_holds.py.
"""

from __future__ import annotations

import unittest

import test_docbank_contract as contract
from docbank_hold_scenarios import HoldScenarios


@unittest.skipUnless(contract.BINARY, "set COLLECTOR_DOCBANK_BIN to a binary from scripts/build_scratch_docbank.py")
class PinnedDocbankHoldTests(HoldScenarios, unittest.TestCase):
    fresh_vault = contract.PinnedDocbankContractTests.fresh_vault
    _wait_for_address = staticmethod(contract.PinnedDocbankContractTests._wait_for_address)
    _stop = staticmethod(contract.PinnedDocbankContractTests._stop)


if __name__ == "__main__":
    unittest.main()
