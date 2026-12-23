"""FakeDocbank lifecycle: stop() releases the loopback server and its thread (synthetic data only)."""

from __future__ import annotations

import socket
import unittest
import urllib.request

from fake_docbank import FakeDocbank


class FakeDocbankLifecycleTests(unittest.TestCase):
    def test_stop_joins_thread_and_closes_port(self) -> None:
        fake = FakeDocbank().start()
        request = urllib.request.Request(fake.url + "/api/v1/vault", headers={"X-Api-Key": fake.api_key})
        with urllib.request.urlopen(request, timeout=5) as response:
            self.assertEqual(response.status, 200)
        port = fake.server.server_address[1]

        fake.stop()

        self.assertFalse(fake.thread.is_alive())
        with socket.socket() as probe, self.assertRaises(OSError):
            probe.settimeout(1)
            probe.connect(("127.0.0.1", port))


if __name__ == "__main__":
    unittest.main()
