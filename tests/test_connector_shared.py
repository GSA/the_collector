"""Shared connector plumbing: HTTP error status, token-provider builder, incremental page selector."""

from __future__ import annotations

import io
import subprocess
import unittest
import urllib.error
import urllib.request
from email.message import Message

from collector.config import ConfigError, token_provider
from collector.connectors import ConnectorError, default_http_response_opener, http_get_bytes, select_unretained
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


class SelectUnretainedTests(unittest.TestCase):
    def _run(self, pages: list[list[str]], *, limit: int, hits: set[str], seen: set[str] | None = None):
        fetched: list[int | None] = []

        def fetch_page(cursor: int | None) -> tuple[list[str], int | None]:
            n = cursor or 0
            fetched.append(cursor)
            return pages[n], (n + 1 if n + 1 < len(pages) else None)

        seen_ids = set(seen or ())
        out = select_unretained(
            fetch_page,
            limit=limit,
            item_id=str,
            seen_ids=seen_ids,
            preflight=lambda item: f"hit-{item}" if item in hits else None,
        )
        return out, fetched, seen_ids

    def test_stops_on_nth_miss_without_fetching_next_page(self) -> None:
        (items, found), fetched, seen = self._run([["a", "b", "c"], ["d"]], limit=2, hits={"a"})
        self.assertEqual(items, ["a", "b", "c"])
        self.assertEqual(found, {"a": "hit-a"})
        self.assertEqual(fetched, [None])
        self.assertEqual(seen, {"a", "b", "c"})

    def test_hits_do_not_count_and_seen_ids_are_skipped(self) -> None:
        (items, found), fetched, _ = self._run([["a", "b"], ["c", "d"]], limit=1, hits={"a", "b"}, seen={"c"})
        self.assertEqual(items, ["a", "b", "d"])
        self.assertEqual(found, {"a": "hit-a", "b": "hit-b"})
        self.assertEqual(fetched, [None, 1])

    def test_exhausted_pages_and_non_positive_limit(self) -> None:
        (items, found), fetched, _ = self._run([["a"], ["b"]], limit=5, hits=set())
        self.assertEqual((items, found, fetched), (["a", "b"], {}, [None, 1]))
        (items, found), fetched, _ = self._run([["a"]], limit=0, hits=set())
        self.assertEqual((items, found, fetched), ([], {}, []))

    def test_empty_page_and_repeated_cursor_end_paging(self) -> None:
        calls: list[str | None] = []

        def empty(cursor: str | None) -> tuple[list[str], str | None]:
            calls.append(cursor)
            return [], "next"

        self.assertEqual(
            select_unretained(empty, limit=3, item_id=str, seen_ids=set(), preflight=lambda i: None), ([], {})
        )
        self.assertEqual(calls, [None])
        calls.clear()

        def looping(cursor: str | None) -> tuple[list[str], str | None]:
            calls.append(cursor)
            return [f"p{len(calls)}"], "same"

        items, _ = select_unretained(looping, limit=9, item_id=str, seen_ids=set(), preflight=lambda i: None)
        self.assertEqual(items, ["p1", "p2"])
        self.assertEqual(calls, [None, "same"])

    def test_verify_runs_on_every_item_including_seen(self) -> None:
        verified: list[str] = []
        select_unretained(
            lambda cursor: (["a", "b"], None),
            limit=5,
            item_id=str,
            seen_ids={"a"},
            preflight=lambda item: None,
            verify=verified.append,
        )
        self.assertEqual(verified, ["a", "b"])


if __name__ == "__main__":
    unittest.main()
