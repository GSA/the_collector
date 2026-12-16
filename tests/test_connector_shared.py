"""Shared connector plumbing: one HTTP error status and one token-provider builder."""

from __future__ import annotations

import io
import subprocess
import unittest
import urllib.error
import urllib.request
from email.message import Message

from collector.config import ConfigError, token_provider
from collector.connectors import ConnectorError, default_http_response_opener, http_get_bytes
from collector.connectors.atlassian import AtlassianError
from collector.connectors.email import EmailConnectorError
from collector.connectors.gdrive import DriveError
from collector.connectors.servicenow import ServiceNowError


class ConnectorErrorStatusTests(unittest.TestCase):
    def test_every_connector_error_is_a_connector_error_with_status(self) -> None:
        for cls in (DriveError, ServiceNowError, AtlassianError, EmailConnectorError):
            self.assertTrue(issubclass(cls, ConnectorError), cls)
            self.assertIsNone(cls("boom").status)
            self.assertEqual(cls("boom", status=418).status, 418)

    def test_http_error_status_is_carried_and_message_unchanged(self) -> None:
        def failing(req: urllib.request.Request, timeout: int) -> bytes:
            raise urllib.error.HTTPError(req.full_url, 404, "Not Found", Message(), io.BytesIO(b"gone"))

        with self.assertRaises(DriveError) as ctx:
            http_get_bytes("https://example.org/api/x", headers={}, opener=failing, error_cls=DriveError)
        self.assertEqual(ctx.exception.status, 404)
        self.assertEqual(str(ctx.exception), "HTTP 404 GET /api/x: gone")

    def test_network_and_scheme_errors_have_no_status(self) -> None:
        def unreachable(req: urllib.request.Request, timeout: int) -> bytes:
            raise urllib.error.URLError("down")

        with self.assertRaises(DriveError) as ctx:
            http_get_bytes("https://example.org/a", headers={}, opener=unreachable, error_cls=DriveError)
        self.assertIsNone(ctx.exception.status)
        with self.assertRaises(DriveError) as ctx:
            http_get_bytes("ftp://example.org/a", headers={}, error_cls=DriveError)
        self.assertIsNone(ctx.exception.status)

    def test_single_default_opener_refuses_non_get(self) -> None:
        with self.assertRaises(ValueError):
            default_http_response_opener(urllib.request.Request("https://example.org/a", method="POST"), 5)


class TokenProviderTests(unittest.TestCase):
    def test_direct_token_wins_over_rclone(self) -> None:
        provider = token_provider(bearer_token="direct", rclone_remote="synth", error_cls=ConfigError, missing="x")
        self.assertEqual(provider(), "direct")

    def test_rclone_remote_resolves_lazily_with_caller_error_class(self) -> None:
        def failing(cmd: list[str]) -> subprocess.CompletedProcess[str]:
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="boom")

        provider = token_provider(
            bearer_token=None, rclone_remote="synth", error_cls=EmailConnectorError, missing="x", runner=failing
        )
        with self.assertRaises(EmailConnectorError):
            provider()

    def test_missing_source_raises_caller_error_with_message(self) -> None:
        with self.assertRaisesRegex(EmailConnectorError, "no source here"):
            token_provider(
                bearer_token=None, rclone_remote=None, error_cls=EmailConnectorError, missing="no source here"
            )


if __name__ == "__main__":
    unittest.main()
