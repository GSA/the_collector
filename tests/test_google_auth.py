"""Tests for shared read-only Google OAuth client, 0600 token cache, PKCE login, and health status."""

from __future__ import annotations

import contextlib
import datetime as dt
import io
import json
import os
import tempfile
import threading
import unittest
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

from collector.bucket import CollectorBucket
from collector.cli import run as cli_run
from collector.constants import (
    GDRIVE_CONNECTOR,
    GMAIL_CONNECTOR,
    GOOGLE_DRIVE_READONLY_SCOPE,
    GOOGLE_GMAIL_READONLY_SCOPE,
)
from collector.cursors import CursorStore
from collector.google_auth import (
    GoogleAuthError,
    GoogleOAuthTokenProvider,
    GoogleTokenRecord,
    google_health_report,
    interactive_google_login,
    load_google_oauth_client,
    normalize_readonly_scopes,
    save_google_token,
)
from collector.handling import detect_handling


def _write_private_json(path: Path, payload: dict[str, Any], mode: int = 0o600) -> Path:
    path.write_text(json.dumps(payload), encoding="utf-8")
    os.chmod(path, mode)
    return path


class GoogleAuthTests(unittest.TestCase):
    def test_readonly_scope_allowlist_refuses_write_scopes(self) -> None:
        self.assertEqual(
            normalize_readonly_scopes(["drive.readonly", "gmail"]),
            (GOOGLE_DRIVE_READONLY_SCOPE, GOOGLE_GMAIL_READONLY_SCOPE),
        )
        with self.assertRaisesRegex(GoogleAuthError, "non-read-only"):
            normalize_readonly_scopes(["https://www.googleapis.com/auth/gmail.send"])
        with self.assertRaisesRegex(GoogleAuthError, "non-read-only"):
            normalize_readonly_scopes(["https://www.googleapis.com/auth/drive"])

    def test_oauth_client_requires_0600_and_refuses_symlinks(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            cred = _write_private_json(
                tmp_path / "google-oauth.json",
                {"installed": {"client_id": "cid-1", "client_secret": "csec-1"}},
                mode=0o644,
            )
            with self.assertRaisesRegex(GoogleAuthError, "0600"):
                load_google_oauth_client(cred)

            os.chmod(cred, 0o600)
            loaded = load_google_oauth_client(cred)
            self.assertEqual(loaded.client_id, "cid-1")
            self.assertEqual(loaded.client_secret, "csec-1")

            link = tmp_path / "link.json"
            link.symlink_to(cred)
            with self.assertRaisesRegex(GoogleAuthError, "symlink"):
                load_google_oauth_client(link)

    def test_token_provider_caches_in_memory_and_refreshes_on_expiry(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            cred = _write_private_json(
                tmp_path / "google-oauth.json",
                {"client_id": "cid-1", "client_secret": "csec-1"},
            )
            token_path = tmp_path / "google-token.json"
            now = dt.datetime(2026, 6, 1, 12, 0, 0, tzinfo=dt.UTC)
            save_google_token(
                GoogleTokenRecord(
                    access_token="tok-initial",
                    refresh_token="ref-1",
                    expires_at="2026-06-01T12:10:00Z",
                    scopes=(GOOGLE_DRIVE_READONLY_SCOPE, GOOGLE_GMAIL_READONLY_SCOPE),
                ),
                token_path,
            )
            self.assertEqual(token_path.stat().st_mode & 0o777, 0o600)

            posts: list[dict[str, str]] = []

            def fake_post(url: str, form: dict[str, str], timeout: int) -> tuple[int, bytes]:
                posts.append(dict(form))
                return 200, json.dumps({"access_token": "tok-refreshed", "expires_in": 3600}).encode("utf-8")

            clock = [now]
            provider = GoogleOAuthTokenProvider(
                credentials_path=cred,
                token_path=token_path,
                required_scopes=(GOOGLE_DRIVE_READONLY_SCOPE,),
                http_post=fake_post,
                now_fn=lambda: clock[0],
            )

            self.assertEqual(provider(), "tok-initial")
            self.assertEqual(provider(), "tok-initial")
            self.assertEqual(provider.refresh_calls, 0)

            # Advance within the 120s refresh margin -> triggers exactly one HTTPS refresh and persists 0600 file.
            clock[0] = dt.datetime(2026, 6, 1, 12, 8, 30, tzinfo=dt.UTC)
            self.assertEqual(provider(), "tok-refreshed")
            self.assertEqual(provider(), "tok-refreshed")
            self.assertEqual(provider.refresh_calls, 1)
            self.assertEqual(posts[0]["grant_type"], "refresh_token")
            self.assertEqual(posts[0]["refresh_token"], "ref-1")
            persisted = json.loads(token_path.read_text(encoding="utf-8"))
            self.assertEqual(persisted["access_token"], "tok-refreshed")
            self.assertEqual(persisted["refresh_token"], "ref-1")

    def test_token_provider_marks_invalid_grant_as_needs_login(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            cred = _write_private_json(
                tmp_path / "google-oauth.json",
                {"client_id": "cid-1", "client_secret": "csec-1"},
            )
            token_path = tmp_path / "google-token.json"
            save_google_token(
                GoogleTokenRecord(
                    access_token="expired",
                    refresh_token="revoked-ref",
                    expires_at="2026-06-01T10:00:00Z",
                    scopes=(GOOGLE_DRIVE_READONLY_SCOPE,),
                ),
                token_path,
            )

            def fake_post(url: str, form: dict[str, str], timeout: int) -> tuple[int, bytes]:
                err = {"error": "invalid_grant", "error_description": "Token has been revoked"}
                return 400, json.dumps(err).encode()

            provider = GoogleOAuthTokenProvider(
                credentials_path=cred,
                token_path=token_path,
                http_post=fake_post,
                now_fn=lambda: dt.datetime(2026, 6, 1, 12, 0, 0, tzinfo=dt.UTC),
            )
            with self.assertRaisesRegex(GoogleAuthError, "invalid_grant") as exc_ctx:
                provider()
            self.assertTrue(exc_ctx.exception.needs_login)

    def test_interactive_pkce_login_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            cred = _write_private_json(
                tmp_path / "google-oauth.json",
                {"installed": {"client_id": "cid-pkce", "client_secret": "csec-pkce"}},
            )
            token_path = tmp_path / "google-token.json"
            exchanged: list[dict[str, str]] = []
            threads: list[threading.Thread] = []

            def hit_callback(url: str) -> None:
                with urllib.request.urlopen(url, timeout=5) as resp:  # noqa: S310
                    resp.read()

            def simulate_browser(auth_url: str) -> None:
                parsed = urllib.parse.urlparse(auth_url)
                qs = urllib.parse.parse_qs(parsed.query)
                self.assertEqual(qs["access_type"], ["offline"])
                self.assertEqual(qs["prompt"], ["consent"])
                self.assertEqual(qs["code_challenge_method"], ["S256"])
                callback = f"{qs['redirect_uri'][0]}?code=auth-code-123&state={qs['state'][0]}"
                t = threading.Thread(target=hit_callback, args=(callback,), daemon=True)
                threads.append(t)
                t.start()

            def fake_post(url: str, form: dict[str, str], timeout: int) -> tuple[int, bytes]:
                exchanged.append(dict(form))
                return (
                    200,
                    json.dumps(
                        {
                            "access_token": "acc-123",
                            "refresh_token": "ref-123",
                            "expires_in": 3600,
                            "scope": f"{GOOGLE_DRIVE_READONLY_SCOPE} {GOOGLE_GMAIL_READONLY_SCOPE}",
                        }
                    ).encode("utf-8"),
                )

            res = interactive_google_login(
                credentials_path=cred,
                token_path=token_path,
                open_browser=False,
                http_post=fake_post,
                url_callback=simulate_browser,
                timeout_seconds=10,
            )
            for t in threads:
                t.join(timeout=5)
            self.assertEqual(res["status"], "ok")
            self.assertTrue(res["has_refresh_token"])
            self.assertEqual(exchanged[0]["code"], "auth-code-123")
            self.assertTrue(exchanged[0]["code_verifier"])
            self.assertEqual(token_path.stat().st_mode & 0o777, 0o600)

    def test_google_health_report_and_cli_exit_codes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bucket = CollectorBucket(tmp_path / "bucket")
            bucket.initialize()
            store = CursorStore(bucket)
            token_path = tmp_path / "google-token.json"
            now = dt.datetime(2026, 6, 1, 12, 0, 0, tzinfo=dt.UTC)

            # 1. Missing token -> needs-login (exit 1)
            rep_missing = google_health_report(
                bucket=bucket, cursor_store=store, token_path=token_path, now_fn=lambda: now
            )
            self.assertEqual(rep_missing["state"], "needs-login")
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = cli_run(["google", "status", "--bucket", str(bucket.root), "--token", str(token_path)])
            self.assertEqual(rc, 1)
            self.assertEqual(json.loads(buf.getvalue())["state"], "needs-login")

            # 2. Valid token with both scopes, no cursors yet -> stale (exit 1)
            save_google_token(
                GoogleTokenRecord(
                    access_token="acc",
                    refresh_token="ref",
                    expires_at="2026-06-01T13:00:00Z",
                    scopes=(GOOGLE_DRIVE_READONLY_SCOPE, GOOGLE_GMAIL_READONLY_SCOPE),
                ),
                token_path,
            )
            rep_stale = google_health_report(
                bucket=bucket, cursor_store=store, token_path=token_path, now_fn=lambda: now
            )
            self.assertEqual(rep_stale["state"], "stale")

            # 3. Fresh cursors for both gdrive and gmail -> ok (exit 0)
            store.commit_batch(GDRIVE_CONNECTOR, "gdrive:root", profile="default", page_token="pt-1")
            store.commit_batch(GMAIL_CONNECTOR, "gmail-history:me", profile="default", history_id="500")
            buf_ok = io.StringIO()
            with contextlib.redirect_stdout(buf_ok):
                rc_ok = cli_run(
                    [
                        "google",
                        "status",
                        "--bucket",
                        str(bucket.root),
                        "--token",
                        str(token_path),
                        "--max-age-minutes",
                        "60",
                    ]
                )
            self.assertEqual(rc_ok, 0)
            payload = json.loads(buf_ok.getvalue())
            self.assertEqual(payload["state"], "ok")
            self.assertEqual(payload["sources"]["gdrive"]["state"], "ok")
            self.assertEqual(payload["sources"]["gmail"]["state"], "ok")

            # 4. Partial receipt commit marks the cursor incomplete -> stale (exit 1) even though last_run_at is fresh.
            partial = bucket.record(
                connector=GMAIL_CONNECTOR,
                origin_kind="declared-remote",
                system="gmail",
                instance="ops@example.org",
                upstream_id="m-partial",
                upstream_version="1700000000000",
                locator="https://mail.google.com/mail/u/0/#inbox/m-partial",
                artifact_bytes=b"{}",
                artifact_filename="m-partial.json",
                artifact_mime="application/json",
                handling=detect_handling(b"{}", mime="application/json"),
                scan_completeness="partial",
            )
            store.commit_batch(
                GMAIL_CONNECTOR,
                "gmail-history:me",
                profile="default",
                stored_receipts=[partial],
                history_id="501",
            )
            buf_partial = io.StringIO()
            with contextlib.redirect_stdout(buf_partial):
                rc_partial = cli_run(
                    [
                        "google",
                        "status",
                        "--bucket",
                        str(bucket.root),
                        "--token",
                        str(token_path),
                        "--max-age-minutes",
                        "60",
                    ]
                )
            self.assertEqual(rc_partial, 1)
            partial_payload = json.loads(buf_partial.getvalue())
            self.assertEqual(partial_payload["state"], "stale")
            self.assertEqual(partial_payload["sources"]["gmail"]["state"], "stale")
            self.assertIn("partial", partial_payload["sources"]["gmail"]["reason"])


if __name__ == "__main__":
    unittest.main()
