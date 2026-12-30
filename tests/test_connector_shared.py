"""Shared connector plumbing: HTTP error status, incremental page selector, local-source symlink refusal."""

from __future__ import annotations

import http.client
import io
import socket
import ssl
import tempfile
import unittest
import urllib.error
import urllib.request
from email.message import Message
from pathlib import Path

from collector.connectors import http_get_bytes, iter_local_source_files, select_unretained
from collector.connectors.email import EmailConnectorError
from collector.connectors.gdrive import DriveError


class ConnectorErrorStatusTests(unittest.TestCase):
    def test_http_error_status_is_carried_for_caller_decisions(self) -> None:
        def failing(req: urllib.request.Request, timeout: int) -> bytes:
            raise urllib.error.HTTPError(req.full_url, 404, "Not Found", Message(), io.BytesIO(b"gone"))

        with self.assertRaises(DriveError) as ctx:
            http_get_bytes("https://example.org/api/x", headers={}, opener=failing, error_cls=DriveError)
        self.assertEqual(ctx.exception.status, 404)


class TransportFailureTests(unittest.TestCase):
    def _fail_with(self, exc: BaseException) -> DriveError:
        def failing(req: urllib.request.Request, timeout: int) -> bytes:
            raise exc

        with self.assertRaises(DriveError) as ctx:
            http_get_bytes("https://example.org/api/x", headers={}, opener=failing, error_cls=DriveError)
        return ctx.exception

    def test_transient_transport_drops_become_retryable_connector_errors(self) -> None:
        reset = ConnectionResetError(104, "Connection reset by peer")
        transient: list[BaseException] = [
            reset,
            urllib.error.URLError(reset),
            urllib.error.URLError(ssl.SSLEOFError(8, "EOF occurred in violation of protocol")),
            urllib.error.URLError(socket.gaierror(socket.EAI_AGAIN, "Temporary failure in name resolution")),
            http.client.RemoteDisconnected("Remote end closed connection without response"),
            http.client.IncompleteRead(b"partial"),
            TimeoutError("timed out"),
            urllib.error.URLError(TimeoutError("timed out")),
        ]
        for exc in transient:
            with self.subTest(exc=repr(exc)):
                error = self._fail_with(exc)
                self.assertTrue(error.retryable)
                self.assertIsNone(error.status)

    def test_permanent_transport_failures_are_not_retryable(self) -> None:
        permanent: list[BaseException] = [
            urllib.error.URLError(ssl.SSLCertVerificationError(1, "certificate verify failed")),
            urllib.error.URLError(socket.gaierror(socket.EAI_NONAME, "Name or service not known")),
            urllib.error.URLError("unknown url type: foo"),
            http.client.InvalidURL("bad port"),
            PermissionError(13, "Permission denied"),
        ]
        for exc in permanent:
            with self.subTest(exc=repr(exc)):
                self.assertFalse(self._fail_with(exc).retryable)

    def test_http_status_errors_are_not_marked_as_transport_drops(self) -> None:
        def failing(req: urllib.request.Request, timeout: int) -> bytes:
            raise urllib.error.HTTPError(req.full_url, 503, "Unavailable", Message(), io.BytesIO(b"busy"))

        with self.assertRaises(DriveError) as ctx:
            http_get_bytes("https://example.org/api/x", headers={}, opener=failing, error_cls=DriveError)
        self.assertFalse(ctx.exception.retryable)
        self.assertEqual(ctx.exception.status, 503)

    def test_connection_drop_while_reading_an_error_body_keeps_the_http_status(self) -> None:
        class DroppedBody(io.BytesIO):
            def read(self, size: int | None = -1) -> bytes:
                raise ConnectionResetError(104, "Connection reset by peer")

        def failing(req: urllib.request.Request, timeout: int) -> bytes:
            raise urllib.error.HTTPError(req.full_url, 503, "Unavailable", Message(), DroppedBody())

        with self.assertRaises(DriveError) as ctx:
            http_get_bytes("https://example.org/api/x", headers={}, opener=failing, error_cls=DriveError)
        self.assertEqual(ctx.exception.status, 503)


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


class LocalSourceFileTests(unittest.TestCase):
    def test_iter_local_source_files_filters_glob_and_refuses_symlinks(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            keep_a = base / "a.eml"
            keep_b = base / "sub" / "b.eml"
            keep_b.parent.mkdir()
            keep_a.write_bytes(b"a")
            keep_b.write_bytes(b"b")
            (base / "ignore.txt").write_bytes(b"x")
            self.assertEqual(
                iter_local_source_files(base, glob_pattern="*.eml", recursive=True, error_cls=EmailConnectorError),
                (base.resolve(), [keep_a.resolve(), keep_b.resolve()]),
            )
            link = base / "escape.eml"
            link.symlink_to(keep_a)
            with self.assertRaises(EmailConnectorError):
                iter_local_source_files(link, glob_pattern="*.eml", recursive=True, error_cls=EmailConnectorError)


if __name__ == "__main__":
    unittest.main()
