"""The shared synthetic-vault backend gives every case its own vault and stops it even when the case fails."""

from __future__ import annotations

import unittest

from docbank_fake_backend import FakeVaultBackend


class FakeVaultBackendTests(unittest.TestCase):
    def test_each_case_gets_its_own_vault_and_it_is_stopped_after_a_failure(self) -> None:
        seen = []

        class Probe(FakeVaultBackend, unittest.TestCase):
            def runTest(self) -> None:
                self.fresh_vault()
                seen.append(self.vault)
                self.trash(1)
                self.assertTrue(self.vault.nodes[1]["trashed"])
                self.fail("synthetic failure")

        for _ in range(2):
            result = unittest.TestResult()
            Probe().run(result)
            self.assertEqual(len(result.failures), 1)
        first, second = seen
        self.assertIsNot(first, second)
        for vault in seen:
            self.assertFalse(vault.thread.is_alive())


if __name__ == "__main__":
    unittest.main()
