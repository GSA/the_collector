"""Test-only mixin: the synthetic in-process vault lifecycle shared by the fake-backed Docbank test classes."""

from __future__ import annotations

import unittest

from fake_docbank import FakeDocbank


class FakeVaultBackend:
    """Give each case its own started FakeDocbank, stopped by the case's cleanup. Derive with unittest.TestCase."""

    vault: FakeDocbank
    vault_url: str
    vault_key: str

    def fresh_vault(self) -> None:
        assert isinstance(self, unittest.TestCase)
        self.vault = FakeDocbank().start()
        self.addCleanup(self.vault.stop)
        self.vault_url, self.vault_key = self.vault.url, self.vault.api_key

    def trash(self, node_id: int) -> None:
        self.vault.trash(node_id)
