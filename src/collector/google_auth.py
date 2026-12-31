"""Shared read-only Google OAuth 2.0 client, 0600 token cache, PKCE login, and unified health status.

Keeps all Google OAuth token management inside The Collector with stdlib-only HTTPS calls,
enforcing read-only scopes (`drive.readonly`, `gmail.readonly`), 0600 file permissions, and
in-memory access-token caching so Drive and Gmail requests never spawn subprocesses per call.
"""

from __future__ import annotations

import base64
import datetime as dt
import hashlib
import http.server
import json
import os
import secrets
import socket
import threading
import urllib.error
import urllib.parse
import urllib.request
import webbrowser
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from collector.bucket import (
    BucketError,
    CollectorBucket,
    canonical_json_bytes,
    read_regular_file_bytes,
    write_private_bytes,
)
from collector.config import ConfigError, primary_config_dir
from collector.constants import (
    ENV_GOOGLE_OAUTH_CREDENTIALS,
    ENV_GOOGLE_OAUTH_TOKEN,
    GCHAT_CONNECTOR,
    GDRIVE_CONNECTOR,
    GMAIL_CONNECTOR,
    GOOGLE_ALLOWED_READONLY_SCOPES,
    GOOGLE_CHAT_MEMBERSHIPS_READONLY_SCOPE,
    GOOGLE_CHAT_MESSAGES_READONLY_SCOPE,
    GOOGLE_CHAT_READONLY_SCOPES,
    GOOGLE_CHAT_SPACES_READONLY_SCOPE,
    GOOGLE_DEFAULT_MAX_AGE_SECONDS,
    GOOGLE_DEFAULT_SCOPES,
    GOOGLE_DRIVE_READONLY_SCOPE,
    GOOGLE_GMAIL_READONLY_SCOPE,
    GOOGLE_OAUTH_AUTH_URL,
    GOOGLE_OAUTH_CREDENTIALS_FILENAME,
    GOOGLE_OAUTH_TOKEN_FILENAME,
    GOOGLE_OAUTH_TOKEN_URL,
    GOOGLE_TOKEN_REFRESH_MARGIN_SECONDS,
)
from collector.cursors import CursorStore, parse_upstream_timestamp

TokenHttpPost = Callable[[str, Mapping[str, str], int], tuple[int, bytes]]

_SCOPE_ALIASES: dict[str, str] = {
    "drive": GOOGLE_DRIVE_READONLY_SCOPE,
    "drive.readonly": GOOGLE_DRIVE_READONLY_SCOPE,
    GOOGLE_DRIVE_READONLY_SCOPE: GOOGLE_DRIVE_READONLY_SCOPE,
    "gmail": GOOGLE_GMAIL_READONLY_SCOPE,
    "gmail.readonly": GOOGLE_GMAIL_READONLY_SCOPE,
    GOOGLE_GMAIL_READONLY_SCOPE: GOOGLE_GMAIL_READONLY_SCOPE,
    "chat.spaces.readonly": GOOGLE_CHAT_SPACES_READONLY_SCOPE,
    GOOGLE_CHAT_SPACES_READONLY_SCOPE: GOOGLE_CHAT_SPACES_READONLY_SCOPE,
    "chat.messages.readonly": GOOGLE_CHAT_MESSAGES_READONLY_SCOPE,
    GOOGLE_CHAT_MESSAGES_READONLY_SCOPE: GOOGLE_CHAT_MESSAGES_READONLY_SCOPE,
    "chat.memberships.readonly": GOOGLE_CHAT_MEMBERSHIPS_READONLY_SCOPE,
    GOOGLE_CHAT_MEMBERSHIPS_READONLY_SCOPE: GOOGLE_CHAT_MEMBERSHIPS_READONLY_SCOPE,
}


class GoogleAuthError(ConfigError):
    """Raised when Google OAuth configuration, token storage, or refresh fails."""

    def __init__(self, message: str, *, needs_login: bool = False) -> None:
        super().__init__(message)
        self.needs_login = needs_login


@dataclass(frozen=True)
class GoogleOAuthClientConfig:
    """Desktop OAuth 2.0 client metadata loaded from a 0600 JSON file."""

    client_id: str
    client_secret: str
    auth_uri: str = GOOGLE_OAUTH_AUTH_URL
    token_uri: str = GOOGLE_OAUTH_TOKEN_URL


@dataclass(frozen=True)
class GoogleTokenRecord:
    """Persisted 0600 Google OAuth token bundle."""

    access_token: str
    refresh_token: str
    expires_at: str
    scopes: tuple[str, ...]
    token_type: str = "Bearer"
    client_id: str | None = None

    def expires_at_dt(self) -> dt.datetime | None:
        if not self.expires_at:
            return None
        try:
            parsed = dt.datetime.fromisoformat(self.expires_at.replace("Z", "+00:00"))
        except ValueError:
            return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=dt.UTC)
        return parsed.astimezone(dt.UTC)

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "access_token": self.access_token,
            "refresh_token": self.refresh_token,
            "expires_at": self.expires_at,
            "scopes": list(self.scopes),
            "token_type": self.token_type,
        }
        if self.client_id:
            payload["client_id"] = self.client_id
        return payload

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> GoogleTokenRecord:
        raw_scopes = payload.get("scopes")
        if isinstance(raw_scopes, str):
            scopes = tuple(s for s in raw_scopes.split() if s)
        elif isinstance(raw_scopes, list):
            scopes = tuple(str(s).strip() for s in raw_scopes if str(s).strip())
        else:
            scopes = ()
        return cls(
            access_token=str(payload.get("access_token") or "").strip(),
            refresh_token=str(payload.get("refresh_token") or "").strip(),
            expires_at=str(payload.get("expires_at") or "").strip(),
            scopes=scopes,
            token_type=str(payload.get("token_type") or "Bearer").strip() or "Bearer",
            client_id=str(payload.get("client_id") or "").strip() or None,
        )


def normalize_readonly_scopes(scopes: Sequence[str] | None) -> tuple[str, ...]:
    """Validate and deduplicate requested Google OAuth scopes; fail closed on any non-read-only scope."""
    requested = list(scopes) if scopes else list(GOOGLE_DEFAULT_SCOPES)
    resolved: list[str] = []
    for raw in requested:
        cleaned = raw.strip()
        if not cleaned:
            continue
        mapped = _SCOPE_ALIASES.get(cleaned, cleaned)
        if mapped not in GOOGLE_ALLOWED_READONLY_SCOPES:
            raise GoogleAuthError(
                f"Refused non-read-only Google OAuth scope {raw!r}; "
                f"allowed scopes: {', '.join(sorted(GOOGLE_ALLOWED_READONLY_SCOPES))}"
            )
        if mapped not in resolved:
            resolved.append(mapped)
    if not resolved:
        raise GoogleAuthError("At least one read-only Google OAuth scope is required")
    return tuple(resolved)


def _first_env(keys: Sequence[str], environ: Mapping[str, str]) -> str | None:
    for key in keys:
        val = environ.get(key, "").strip()
        if val:
            return val
    return None


def resolve_google_credentials_path(
    explicit_path: Path | str | None = None,
    *,
    environ: Mapping[str, str] | None = None,
) -> Path:
    env = os.environ if environ is None else environ
    if explicit_path is not None:
        return Path(explicit_path).expanduser()
    from_env = _first_env(ENV_GOOGLE_OAUTH_CREDENTIALS, env)
    if from_env:
        return Path(from_env).expanduser()
    return primary_config_dir(env) / GOOGLE_OAUTH_CREDENTIALS_FILENAME


def resolve_google_token_path(
    explicit_path: Path | str | None = None,
    *,
    environ: Mapping[str, str] | None = None,
) -> Path:
    env = os.environ if environ is None else environ
    if explicit_path is not None:
        return Path(explicit_path).expanduser()
    from_env = _first_env(ENV_GOOGLE_OAUTH_TOKEN, env)
    if from_env:
        return Path(from_env).expanduser()
    return primary_config_dir(env) / GOOGLE_OAUTH_TOKEN_FILENAME


def load_google_oauth_client(
    path: Path | str | None = None,
    *,
    environ: Mapping[str, str] | None = None,
) -> GoogleOAuthClientConfig:
    """Load OAuth client_id and client_secret from a 0600 JSON file (installed, web, or flat format)."""
    cred_path = resolve_google_credentials_path(path, environ=environ)
    raw_bytes = read_regular_file_bytes(
        cred_path, error_cls=GoogleAuthError, require_private_mode=True, check_ancestors=False
    )
    try:
        parsed = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise GoogleAuthError(f"Unreadable Google OAuth client JSON at {cred_path}") from exc
    if not isinstance(parsed, dict):
        raise GoogleAuthError(f"Google OAuth client JSON at {cred_path} must be an object")

    section: Mapping[str, Any] = parsed
    if isinstance(parsed.get("installed"), dict):
        section = parsed["installed"]
    elif isinstance(parsed.get("web"), dict):
        section = parsed["web"]

    client_id = str(section.get("client_id") or "").strip()
    client_secret = str(section.get("client_secret") or "").strip()
    if not client_id or not client_secret:
        raise GoogleAuthError(f"Google OAuth client file {cred_path} must contain client_id and client_secret")

    auth_uri = str(section.get("auth_uri") or GOOGLE_OAUTH_AUTH_URL).strip()
    token_uri = str(section.get("token_uri") or GOOGLE_OAUTH_TOKEN_URL).strip()
    for label, uri in (("auth_uri", auth_uri), ("token_uri", token_uri)):
        if urllib.parse.urlparse(uri).scheme != "https":
            raise GoogleAuthError(f"Google OAuth {label} must use https")

    return GoogleOAuthClientConfig(
        client_id=client_id,
        client_secret=client_secret,
        auth_uri=auth_uri,
        token_uri=token_uri,
    )


def load_google_token(
    path: Path | str | None = None,
    *,
    environ: Mapping[str, str] | None = None,
) -> GoogleTokenRecord:
    """Read a 0600 Google OAuth token bundle."""
    token_path = resolve_google_token_path(path, environ=environ)
    raw_bytes = read_regular_file_bytes(
        token_path, error_cls=GoogleAuthError, require_private_mode=True, check_ancestors=False
    )
    try:
        parsed = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise GoogleAuthError(f"Unreadable Google OAuth token JSON at {token_path}", needs_login=True) from exc
    if not isinstance(parsed, dict):
        raise GoogleAuthError(f"Google OAuth token file {token_path} must be a JSON object", needs_login=True)
    return GoogleTokenRecord.from_dict(parsed)


def save_google_token(
    record: GoogleTokenRecord,
    path: Path | str | None = None,
    *,
    environ: Mapping[str, str] | None = None,
) -> Path:
    """Atomically write a Google OAuth token bundle with 0600 permissions."""
    token_path = resolve_google_token_path(path, environ=environ)
    try:
        write_private_bytes(token_path, canonical_json_bytes(record.to_dict()), check_ancestors=False)
    except BucketError as exc:
        raise GoogleAuthError(str(exc)) from exc
    return token_path


def _default_token_http_post(url: str, form: Mapping[str, str], timeout: int) -> tuple[int, bytes]:
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme != "https":
        raise GoogleAuthError(f"Refused non-HTTPS OAuth token endpoint: {url!r}")
    body = urllib.parse.urlencode(form).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={
            "Content-Type": "application/x-www-form-urlencoded",
            "Accept": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
            return int(resp.status), resp.read()
    except urllib.error.HTTPError as exc:
        try:
            err_body = exc.read(64 * 1024)
        finally:
            exc.close()
        return int(exc.code), err_body
    except urllib.error.URLError as exc:
        raise GoogleAuthError(f"Network error contacting Google OAuth token endpoint: {exc.reason}") from exc


def _parse_token_response(status: int, body: bytes) -> dict[str, Any]:
    try:
        payload = json.loads(body.decode("utf-8", errors="replace"))
    except json.JSONDecodeError as exc:
        raise GoogleAuthError(f"Google OAuth token endpoint returned non-JSON (HTTP {status})") from exc
    if not isinstance(payload, dict):
        raise GoogleAuthError(f"Google OAuth token endpoint returned unexpected payload (HTTP {status})")
    if status >= 400 or payload.get("error"):
        err_code = str(payload.get("error") or f"http_{status}")
        err_desc = str(payload.get("error_description") or "").strip()
        needs_login = err_code in {"invalid_grant", "unauthorized_client", "invalid_client", "access_denied"}
        detail = f"{err_code}: {err_desc}" if err_desc else err_code
        hint = " Run: collector google login" if needs_login else ""
        raise GoogleAuthError(f"Google OAuth token exchange failed ({detail}).{hint}", needs_login=needs_login)
    return payload


def _expires_at_from_seconds(expires_in: Any, now: dt.datetime) -> str:
    try:
        seconds = max(0, int(expires_in))
    except (TypeError, ValueError):
        seconds = 3600
    target = (now + dt.timedelta(seconds=seconds)).astimezone(dt.UTC).replace(microsecond=0)
    return target.strftime("%Y-%m-%dT%H:%M:%SZ")


class GoogleOAuthTokenProvider:
    """In-memory cached bearer token provider backed by a 0600 Google OAuth token file."""

    def __init__(
        self,
        *,
        credentials_path: Path | str | None = None,
        token_path: Path | str | None = None,
        required_scopes: Sequence[str] = (),
        environ: Mapping[str, str] | None = None,
        http_post: TokenHttpPost | None = None,
        now_fn: Callable[[], dt.datetime] | None = None,
        refresh_margin_seconds: int = GOOGLE_TOKEN_REFRESH_MARGIN_SECONDS,
    ) -> None:
        self._credentials_path = resolve_google_credentials_path(credentials_path, environ=environ)
        self._token_path = resolve_google_token_path(token_path, environ=environ)
        self._required_scopes = normalize_readonly_scopes(required_scopes) if required_scopes else ()
        self._http_post = http_post or _default_token_http_post
        self._now = now_fn or (lambda: dt.datetime.now(dt.UTC))
        self._margin = max(0, int(refresh_margin_seconds))
        self._lock = threading.Lock()
        self._cached: GoogleTokenRecord | None = None
        self.refresh_calls = 0

    @property
    def token_path(self) -> Path:
        return self._token_path

    @property
    def credentials_path(self) -> Path:
        return self._credentials_path

    def _is_fresh(self, record: GoogleTokenRecord, now: dt.datetime) -> bool:
        if not record.access_token:
            return False
        exp = record.expires_at_dt()
        if exp is None:
            return False
        return exp > now + dt.timedelta(seconds=self._margin)

    def _check_scopes(self, record: GoogleTokenRecord) -> None:
        if not self._required_scopes:
            return
        granted = set(record.scopes)
        missing = [scope for scope in self._required_scopes if scope not in granted]
        if missing:
            raise GoogleAuthError(
                f"Google OAuth token at {self._token_path} is missing required read-only scope(s): "
                f"{', '.join(missing)}. Run: collector google login",
                needs_login=True,
            )

    def _refresh(self, current: GoogleTokenRecord) -> GoogleTokenRecord:
        if not current.refresh_token:
            raise GoogleAuthError(
                f"Google OAuth token at {self._token_path} has no refresh_token. Run: collector google login",
                needs_login=True,
            )
        client = load_google_oauth_client(self._credentials_path)
        self.refresh_calls += 1
        status, body = self._http_post(
            client.token_uri,
            {
                "client_id": client.client_id,
                "client_secret": client.client_secret,
                "refresh_token": current.refresh_token,
                "grant_type": "refresh_token",
            },
            30,
        )
        payload = _parse_token_response(status, body)
        access_token = str(payload.get("access_token") or "").strip()
        if not access_token:
            raise GoogleAuthError("Google OAuth refresh response omitted access_token", needs_login=True)
        returned_scopes = tuple(s for s in str(payload.get("scope") or "").split() if s)
        updated = GoogleTokenRecord(
            access_token=access_token,
            refresh_token=str(payload.get("refresh_token") or current.refresh_token).strip(),
            expires_at=_expires_at_from_seconds(payload.get("expires_in"), self._now()),
            scopes=returned_scopes or current.scopes,
            token_type=str(payload.get("token_type") or current.token_type or "Bearer").strip(),
            client_id=client.client_id,
        )
        save_google_token(updated, self._token_path)
        return updated

    def __call__(self) -> str:
        with self._lock:
            now = self._now()
            if self._cached is None:
                if not self._token_path.exists() and not self._token_path.is_symlink():
                    raise GoogleAuthError(
                        f"Google OAuth token not found at {self._token_path}. Run: collector google login",
                        needs_login=True,
                    )
                self._cached = load_google_token(self._token_path)
            self._check_scopes(self._cached)
            if not self._is_fresh(self._cached, now):
                self._cached = self._refresh(self._cached)
                self._check_scopes(self._cached)
            return self._cached.access_token


def _pkce_pair() -> tuple[str, str]:
    verifier = base64.urlsafe_b64encode(secrets.token_bytes(32)).decode("ascii").rstrip("=")
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    challenge = base64.urlsafe_b64encode(digest).decode("ascii").rstrip("=")
    return verifier, challenge


def build_google_authorize_url(
    client: GoogleOAuthClientConfig,
    *,
    redirect_uri: str,
    scopes: Sequence[str],
    state: str,
    code_challenge: str,
) -> str:
    """Build a read-only Google OAuth authorization URL that always requests a refresh_token."""
    validated_scopes = normalize_readonly_scopes(scopes)
    params = {
        "client_id": client.client_id,
        "redirect_uri": redirect_uri,
        "response_type": "code",
        "scope": " ".join(validated_scopes),
        "access_type": "offline",
        "prompt": "consent",
        "include_granted_scopes": "false",
        "state": state,
        "code_challenge": code_challenge,
        "code_challenge_method": "S256",
    }
    return f"{client.auth_uri}?{urllib.parse.urlencode(params)}"


def parse_oauth_callback_input(raw: str) -> dict[str, str | None]:
    """Extract `code`, `state`, and `error` from a pasted redirect URL, query string, or bare `code=...&state=...`."""
    text = raw.strip().strip("\"'")
    if "?" in text:
        text = text.split("?", 1)[1]
    text = text.split("#", 1)[0].lstrip("?")
    qs = urllib.parse.parse_qs(text)
    return {key: (qs.get(key) or [None])[0] for key in ("code", "state", "error")}


def _free_loopback_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _wait_for_loopback_callback(
    auth_url_for: Callable[[str], str],
    *,
    open_browser: bool,
    timeout_seconds: int,
    url_callback: Callable[[str], None] | None,
) -> tuple[str, dict[str, str | None]]:
    """Serve one loopback callback; returns `(redirect_uri, {code, state, error})`."""
    result: dict[str, str | None] = {"code": None, "state": None, "error": None}
    done = threading.Event()

    class _CallbackHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            parsed = urllib.parse.urlparse(self.path)
            if parsed.path != "/callback":
                self.send_response(404)
                self.end_headers()
                return
            qs = urllib.parse.parse_qs(parsed.query)
            result["code"] = (qs.get("code") or [None])[0]
            result["state"] = (qs.get("state") or [None])[0]
            result["error"] = (qs.get("error") or [None])[0]
            body = (
                b"<html><body><h2>The Collector: Google sign-in complete.</h2>"
                b"<p>You may close this tab and return to the terminal.</p></body></html>"
            )
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            done.set()

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

    server = http.server.HTTPServer(("127.0.0.1", 0), _CallbackHandler)
    try:
        redirect_uri = f"http://127.0.0.1:{int(server.server_address[1])}/callback"
        auth_url = auth_url_for(redirect_uri)
        serve_thread = threading.Thread(target=server.serve_forever, daemon=True)
        serve_thread.start()
        if url_callback is not None:
            url_callback(auth_url)
        if open_browser:
            webbrowser.open(auth_url)
        if not done.wait(timeout=timeout_seconds):
            raise GoogleAuthError(f"Timed out after {timeout_seconds}s waiting for Google OAuth callback")
    finally:
        server.shutdown()
        server.server_close()
    return redirect_uri, result


def interactive_google_login(
    *,
    credentials_path: Path | str | None = None,
    token_path: Path | str | None = None,
    scopes: Sequence[str] | None = None,
    with_chat: bool = False,
    manual: bool = False,
    callback_input: Callable[[str], str] | None = None,
    open_browser: bool = True,
    timeout_seconds: int = 300,
    environ: Mapping[str, str] | None = None,
    http_post: TokenHttpPost | None = None,
    url_callback: Callable[[str], None] | None = None,
    now_fn: Callable[[], dt.datetime] | None = None,
) -> dict[str, Any]:
    """Run a PKCE OAuth login for read-only Google scopes and persist a 0600 token file.

    `with_chat` adds the three Google Chat read-only scopes to the requested (or default) scopes.
    `manual` serves WSL, SSH, and remote hosts whose browser cannot reach a loopback listener here:
    the operator opens the printed URL anywhere, then pastes the redirected URL (or its query string)
    through `callback_input` (default: `input`). The `state` is verified before the code is exchanged.
    """
    validated_scopes = normalize_readonly_scopes(scopes)
    if with_chat:
        validated_scopes = normalize_readonly_scopes([*validated_scopes, *GOOGLE_CHAT_READONLY_SCOPES])
    client = load_google_oauth_client(credentials_path, environ=environ)
    verifier, challenge = _pkce_pair()
    expected_state = secrets.token_urlsafe(24)

    def auth_url_for(redirect_uri: str) -> str:
        return build_google_authorize_url(
            client,
            redirect_uri=redirect_uri,
            scopes=validated_scopes,
            state=expected_state,
            code_challenge=challenge,
        )

    if manual:
        redirect_uri = f"http://127.0.0.1:{_free_loopback_port()}/callback"
        auth_url = auth_url_for(redirect_uri)
        if url_callback is not None:
            url_callback(auth_url)
        prompt = (
            "After approving access, your browser may show a page that fails to load. Copy the full address from "
            "its address bar (http://127.0.0.1:.../callback?code=...&state=...) and paste it here: "
        )
        result = parse_oauth_callback_input((callback_input or input)(prompt))
    else:
        redirect_uri, result = _wait_for_loopback_callback(
            auth_url_for, open_browser=open_browser, timeout_seconds=timeout_seconds, url_callback=url_callback
        )

    if result["error"]:
        raise GoogleAuthError(f"Google OAuth authorization declined: {result['error']}", needs_login=True)
    if result["state"] != expected_state:
        raise GoogleAuthError("Google OAuth state mismatch; refused callback", needs_login=True)
    code = (result["code"] or "").strip()
    if not code:
        raise GoogleAuthError("Google OAuth callback did not include an authorization code", needs_login=True)

    post = http_post or _default_token_http_post
    now = (now_fn or (lambda: dt.datetime.now(dt.UTC)))()
    status, body = post(
        client.token_uri,
        {
            "client_id": client.client_id,
            "client_secret": client.client_secret,
            "code": code,
            "code_verifier": verifier,
            "redirect_uri": redirect_uri,
            "grant_type": "authorization_code",
        },
        30,
    )
    payload = _parse_token_response(status, body)
    access_token = str(payload.get("access_token") or "").strip()
    refresh_token = str(payload.get("refresh_token") or "").strip()
    if not access_token or not refresh_token:
        raise GoogleAuthError(
            "Google OAuth response did not include both access_token and refresh_token. "
            "Revoke prior consent at https://myaccount.google.com/connections and retry.",
            needs_login=True,
        )
    granted_scopes = tuple(s for s in str(payload.get("scope") or "").split() if s) or validated_scopes
    record = GoogleTokenRecord(
        access_token=access_token,
        refresh_token=refresh_token,
        expires_at=_expires_at_from_seconds(payload.get("expires_in"), now),
        scopes=granted_scopes,
        token_type=str(payload.get("token_type") or "Bearer").strip() or "Bearer",
        client_id=client.client_id,
    )
    saved_path = save_google_token(record, token_path, environ=environ)
    return {
        "status": "ok",
        "token_path": str(saved_path),
        "scopes": list(record.scopes),
        "expires_at": record.expires_at,
        "has_refresh_token": True,
    }


def has_google_oauth_token(
    *,
    required_scope: str | None = None,
    token_path: Path | str | None = None,
    environ: Mapping[str, str] | None = None,
) -> bool:
    """Return True if a readable 0600 Google OAuth token exists (and carries `required_scope`, if given)."""
    resolved = resolve_google_token_path(token_path, environ=environ)
    if not resolved.exists() and not resolved.is_symlink():
        return False
    try:
        record = load_google_token(resolved)
    except GoogleAuthError:
        return False
    if not record.access_token and not record.refresh_token:
        return False
    if required_scope is not None:
        return required_scope in set(record.scopes)
    return True


def inspect_google_token_health(
    *,
    token_path: Path | str | None = None,
    required_scopes: Sequence[str] = (),
    environ: Mapping[str, str] | None = None,
    now_fn: Callable[[], dt.datetime] | None = None,
) -> dict[str, Any]:
    """Inspect Google OAuth token health without printing secrets; returns `ok` or `needs-login`."""
    resolved = resolve_google_token_path(token_path, environ=environ)
    now = (now_fn or (lambda: dt.datetime.now(dt.UTC)))()
    if not resolved.exists() and not resolved.is_symlink():
        return {
            "state": "needs-login",
            "reason": "token-missing",
            "token_path": str(resolved),
            "has_refresh_token": False,
            "scopes": [],
            "expires_at": None,
        }
    try:
        record = load_google_token(resolved)
    except GoogleAuthError as exc:
        return {
            "state": "needs-login",
            "reason": f"token-invalid: {exc}",
            "token_path": str(resolved),
            "has_refresh_token": False,
            "scopes": [],
            "expires_at": None,
        }
    missing = [s for s in required_scopes if s not in set(record.scopes)]
    exp = record.expires_at_dt()
    access_valid = bool(record.access_token and exp is not None and exp > now)
    has_refresh = bool(record.refresh_token)
    if missing:
        state, reason = "needs-login", f"missing-scopes:{','.join(missing)}"
    elif not has_refresh and not access_valid:
        state, reason = "needs-login", "token-expired-without-refresh-token"
    elif not has_refresh:
        state, reason = "needs-login", "missing-refresh-token"
    else:
        state, reason = "ok", "valid-refresh-token"
    return {
        "state": state,
        "reason": reason,
        "token_path": str(resolved),
        "has_refresh_token": has_refresh,
        "access_token_valid": access_valid,
        "scopes": list(record.scopes),
        "expires_at": record.expires_at or None,
    }


def _connector_cursor_health(
    store: CursorStore | None,
    *,
    connector: str,
    profile: str | None,
    max_age_seconds: int,
    now: dt.datetime,
) -> dict[str, Any]:
    if store is None:
        return {"state": "stale", "reason": "no-cursor-store", "scopes": 0, "last_run_at": None, "age_seconds": None}
    cursors = [
        cur
        for cur in store.load().values()
        if cur.connector == connector and (profile is None or cur.profile == profile)
    ]
    if not cursors:
        return {"state": "stale", "reason": "never-run", "scopes": 0, "last_run_at": None, "age_seconds": None}
    latest_dt: dt.datetime | None = None
    latest_iso: str | None = None
    incomplete_statuses: list[str] = []
    for cur in cursors:
        if cur.status != "ok":
            incomplete_statuses.append(cur.status)
        parsed = parse_upstream_timestamp(cur.last_run_at)
        if parsed is not None and (latest_dt is None or parsed > latest_dt):
            latest_dt = parsed
            latest_iso = cur.last_run_at
    if incomplete_statuses:
        age_seconds = max(0, int((now - latest_dt).total_seconds())) if latest_dt is not None else None
        return {
            "state": "stale",
            "reason": f"cursor-incomplete:{','.join(sorted(set(incomplete_statuses)))}",
            "scopes": len(cursors),
            "last_run_at": latest_iso,
            "age_seconds": age_seconds,
        }
    if latest_dt is None:
        return {
            "state": "stale",
            "reason": "no-last-run-timestamp",
            "scopes": len(cursors),
            "last_run_at": None,
            "age_seconds": None,
        }
    age_seconds = max(0, int((now - latest_dt).total_seconds()))
    is_stale = age_seconds > max_age_seconds
    return {
        "state": "stale" if is_stale else "ok",
        "reason": "cursor-stale" if is_stale else "fresh",
        "scopes": len(cursors),
        "last_run_at": latest_iso,
        "age_seconds": age_seconds,
    }


def google_health_report(
    *,
    bucket: CollectorBucket | None = None,
    cursor_store: CursorStore | None = None,
    profile: str | None = None,
    token_path: Path | str | None = None,
    max_age_seconds: int = GOOGLE_DEFAULT_MAX_AGE_SECONDS,
    include_gchat: bool = False,
    environ: Mapping[str, str] | None = None,
    now_fn: Callable[[], dt.datetime] | None = None,
) -> dict[str, Any]:
    """Build one unified `ok` / `stale` / `needs-login` health report for Google Drive, Gmail, and Google Chat.

    `gchat` is reported only when `include_gchat` is set, `gchat` cursors exist, or the token carries any Chat scope,
    so Drive + Gmail installations are unaffected.
    """
    now = (now_fn or (lambda: dt.datetime.now(dt.UTC)))()
    store = cursor_store or (CursorStore(bucket) if bucket is not None else None)
    auth = inspect_google_token_health(token_path=token_path, environ=environ, now_fn=lambda: now)
    granted = set(auth["scopes"])

    source_scopes = (
        (GDRIVE_CONNECTOR, GOOGLE_DRIVE_READONLY_SCOPE),
        (GMAIL_CONNECTOR, GOOGLE_GMAIL_READONLY_SCOPE),
    )
    chat_in_use = (
        include_gchat
        or bool(granted & set(GOOGLE_CHAT_READONLY_SCOPES))
        or (
            store is not None
            and any(
                cur.connector == GCHAT_CONNECTOR and (profile is None or cur.profile == profile)
                for cur in store.load().values()
            )
        )
    )
    sources: dict[str, dict[str, Any]] = {}
    for name, needed in (
        *((n, (sc,)) for n, sc in source_scopes),
        *(((GCHAT_CONNECTOR, GOOGLE_CHAT_READONLY_SCOPES),) if chat_in_use else ()),
    ):
        freshness = _connector_cursor_health(
            store, connector=name, profile=profile, max_age_seconds=max_age_seconds, now=now
        )
        missing = [sc for sc in needed if sc not in granted]
        has_scope = auth["state"] == "ok" and not missing
        if not has_scope:
            source_state = "needs-login"
            source_reason = auth["reason"] if auth["state"] != "ok" else f"missing-scope:{','.join(missing)}"
        elif freshness["state"] != "ok":
            source_state = "stale"
            source_reason = freshness["reason"]
        else:
            source_state = "ok"
            source_reason = "ok"
        sources[name] = {
            "state": source_state,
            "reason": source_reason,
            "scope_granted": not missing,
            "freshness": freshness,
        }

    states = {src["state"] for src in sources.values()}
    if "needs-login" in states:
        overall = "needs-login"
    elif "stale" in states:
        overall = "stale"
    else:
        overall = "ok"

    return {
        "state": overall,
        "checked_at": now.astimezone(dt.UTC).replace(microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "max_age_seconds": max_age_seconds,
        "auth": auth,
        "sources": sources,
    }
