"""Legacy adoption scenarios against a real docbank daemon built from the pinned commit (skipped without a binary)."""

from __future__ import annotations

import unittest

import test_docbank_contract as contract
from docbank_legacy_scenarios import LegacyScenarios


@unittest.skipUnless(contract.BINARY, "set COLLECTOR_DOCBANK_BIN to a binary from scripts/build_scratch_docbank.py")
class PinnedDocbankLegacyTests(LegacyScenarios, unittest.TestCase):
    fresh_vault = contract.PinnedDocbankContractTests.fresh_vault
    _wait_for_address = staticmethod(contract.PinnedDocbankContractTests._wait_for_address)
    _stop = staticmethod(contract.PinnedDocbankContractTests._stop)
    trash = contract.PinnedDocbankContractTests.trash


if __name__ == "__main__":
    unittest.main()
