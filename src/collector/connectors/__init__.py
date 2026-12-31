"""Read-only source connectors and shared GET-only HTTP helpers for The Collector."""

from __future__ import annotations

import http.client
import io
import json
import socket
import ssl
import threading
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from collector.bucket import (
    AttachmentInput,
    CollectorBucket,
    RenditionInput,
    StoredReceipt,
    assert_safe_storage_path,
)
from collector.constants import DEFAULT_OVERLAP_SECONDS
from collector.cursors import CursorStore
from collector.handling import HandlingFloor, detect_handling

HttpOpener = Callable[[urllib.request.Request, int], bytes]


# Error-body bytes kept for classification; messages show only the first 400 characters.
MAX_ERROR_DETAIL_BYTES = 64 * 1024


class ConnectorError(RuntimeError):
    """Base connector failure. `status` is the HTTP status when the failure was an HTTP error.

    `retryable` marks a transient transport drop (connection reset, TLS EOF, timeout, temporary DNS failure);
    callers with a retry policy may repeat the GET. HTTP responses and permanent failures are never retryable here.
    """

    def __init__(
        self, message: str, *, status: int | None = None, detail: str | None = None, retryable: bool = False
    ) -> None:
        super().__init__(message)
        self.status = status
        self.retryable = retryable
        self.detail = detail  # the start of the HTTP error body, for connectors that classify a refusal


@dataclass(frozen=True)
class HttpResponse:
    """A GET response body with lower-cased headers, for connectors that need response headers."""

    body: bytes
    headers: Mapping[str, str] = field(default_factory=dict)
    status: int = 200


ResponseOpener = Callable[[urllib.request.Request, int], HttpResponse]


def default_http_response_opener(req: urllib.request.Request, timeout: int) -> HttpResponse:
    if req.get_method() != "GET":
        raise ValueError(f"Connectors are strictly read-only; refused HTTP {req.get_method()}")
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
        headers = {str(k).lower(): str(v) for k, v in resp.headers.items()}
        return HttpResponse(body=resp.read(), headers=headers, status=int(resp.status))


def default_http_opener(req: urllib.request.Request, timeout: int) -> bytes:
    return default_http_response_opener(req, timeout).body


def is_transient_transport_error(exc: BaseException) -> bool:
    """True for a dropped or stalled connection that a repeat GET can reasonably survive.

    Connection resets and aborts, timeouts, TLS EOF, `RemoteDisconnected`/short reads and temporary DNS failures
    are transient. Certificate failures, unknown hosts, bad URLs and other `OSError`s are permanent.
    """
    if isinstance(exc, urllib.error.URLError):
        return is_transient_transport_error(exc.reason) if isinstance(exc.reason, BaseException) else False
    if isinstance(exc, socket.gaierror):
        return exc.errno == socket.EAI_AGAIN
    if isinstance(exc, ssl.SSLCertVerificationError):
        return False
    if isinstance(exc, ConnectionError | TimeoutError | ssl.SSLEOFError | ssl.SSLZeroReturnError):
        return True
    return isinstance(exc, http.client.HTTPException) and not isinstance(exc, http.client.InvalidURL)


class KeepAliveHttpOpener:
    """Thread-safe GET-only HTTP/HTTPS opener that reuses persistent connections per origin.

    Raises `urllib.error.HTTPError` and `urllib.error.URLError` so it drops directly into
    `http_get_bytes` and `http_get_json`. Stale pooled connections that drop mid-request are
    discarded and reconnected once transparently.
    """

    def __init__(
        self,
        *,
        ssl_context: ssl.SSLContext | None = None,
        connection_factory: Callable[[str, str, int, int], http.client.HTTPConnection] | None = None,
        max_redirects: int = 5,
    ) -> None:
        self._ssl_context = ssl_context or ssl.create_default_context()
        self._connection_factory = connection_factory
        self._max_redirects = max(0, max_redirects)
        self._lock = threading.Lock()
        self._conns: dict[tuple[str, str, int], http.client.HTTPConnection] = {}

    def _new_conn(self, scheme: str, host: str, port: int, timeout: int) -> http.client.HTTPConnection:
        if self._connection_factory is not None:
            return self._connection_factory(scheme, host, port, timeout)
        if scheme == "https":
            return http.client.HTTPSConnection(host, port, timeout=timeout, context=self._ssl_context)
        return http.client.HTTPConnection(host, port, timeout=timeout)

    def close(self) -> None:
        with self._lock:
            for conn in self._conns.values():
                try:
                    conn.close()
                except Exception:
                    pass
            self._conns.clear()

    def _drop_conn(self, key: tuple[str, str, int], conn: http.client.HTTPConnection) -> None:
        try:
            conn.close()
        except Exception:
            pass
        if self._conns.get(key) is conn:
            del self._conns[key]

    def _request_once(
        self,
        url: str,
        headers: Mapping[str, str],
        timeout: int,
    ) -> tuple[int, str, http.client.HTTPMessage, bytes]:
        parsed = urllib.parse.urlparse(url)
        scheme = parsed.scheme.lower()
        if scheme not in {"https", "http"} or not parsed.hostname:
            raise urllib.error.URLError(f"Unsupported URL: {url!r}")
        port = parsed.port or (443 if scheme == "https" else 80)
        key = (scheme, parsed.hostname, port)
        target = parsed.path or "/"
        if parsed.query:
            target = f"{target}?{parsed.query}"
        req_headers = {"Connection": "keep-alive", **headers}

        with self._lock:
            for attempt in range(2):
                reused = key in self._conns
                conn = self._conns.get(key)
                if conn is None:
                    conn = self._new_conn(scheme, parsed.hostname, port, timeout)
                    self._conns[key] = conn
                else:
                    conn.timeout = timeout
                try:
                    conn.request("GET", target, headers=req_headers)
                    resp = conn.getresponse()
                    body = resp.read()
                    status = int(resp.status)
                    reason = resp.reason
                    resp_headers = resp.headers
                    if resp.will_close or str(resp.getheader("Connection") or "").lower() == "close":
                        self._drop_conn(key, conn)
                    return status, reason, resp_headers, body
                except (
                    http.client.RemoteDisconnected,
                    http.client.CannotSendRequest,
                    http.client.BadStatusLine,
                    BrokenPipeError,
                    ConnectionResetError,
                ) as exc:
                    self._drop_conn(key, conn)
                    if reused and attempt == 0:
                        continue
                    raise urllib.error.URLError(exc) from exc
                except (OSError, http.client.HTTPException) as exc:
                    self._drop_conn(key, conn)
                    raise urllib.error.URLError(exc) from exc
        raise urllib.error.URLError("Connection failed")  # pragma: no cover

    def __call__(self, req: urllib.request.Request, timeout: int) -> bytes:
        if req.get_method() != "GET":
            raise ValueError(f"Connectors are strictly read-only; refused HTTP {req.get_method()}")
        current_url = req.full_url
        headers = dict(req.header_items())
        for _ in range(self._max_redirects + 1):
            status, reason, resp_headers, body = self._request_once(current_url, headers, timeout)
            if status in {301, 302, 303, 307, 308}:
                location = resp_headers.get("Location")
                if not location:
                    break
                next_url = urllib.parse.urljoin(current_url, location)
                if urllib.parse.urlparse(next_url).hostname != urllib.parse.urlparse(current_url).hostname:
                    headers = {k: v for k, v in headers.items() if k.lower() != "authorization"}
                current_url = next_url
                continue
            if status >= 400:
                raise urllib.error.HTTPError(current_url, status, reason, resp_headers, io.BytesIO(body))
            return body
        raise urllib.error.URLError(f"Too many redirects for {req.full_url}")


def http_get_bytes(
    url: str,
    *,
    headers: Mapping[str, str],
    opener: HttpOpener | None = None,
    timeout: int = 60,
    error_cls: type[ConnectorError] = ConnectorError,
    http_error_hint: str | None = None,
) -> bytes:
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme not in {"https", "http"}:
        raise error_cls(f"Unsupported URL scheme: {parsed.scheme!r}")
    req = urllib.request.Request(url, method="GET", headers=dict(headers))
    active_opener = opener or default_http_opener
    try:
        return active_opener(req, timeout)
    except urllib.error.HTTPError as exc:
        try:
            body = exc.read(MAX_ERROR_DETAIL_BYTES).decode("utf-8", errors="replace")
        except OSError, http.client.HTTPException:
            body = ""  # the status is known; a dropped body must not hide it from the caller's retry policy
        finally:
            exc.close()
        message = http_error_hint if http_error_hint is not None else body[:400]
        raise error_cls(f"HTTP {exc.code} GET {parsed.path}: {message}", status=exc.code, detail=body) from exc
    except (urllib.error.URLError, OSError, http.client.HTTPException) as exc:
        reason = exc.reason if isinstance(exc, urllib.error.URLError) else exc
        error = error_cls(f"Network error GET {parsed.path}: {reason}")
        error.retryable = is_transient_transport_error(exc)
        raise error from exc


def http_get_json(
    url: str,
    *,
    params: Mapping[str, Any] | None = None,
    headers: Mapping[str, str],
    opener: HttpOpener | None = None,
    timeout: int = 60,
    error_cls: type[ConnectorError] = ConnectorError,
    http_error_hint: str | None = None,
    non_json_message: str | None = None,
) -> Any:
    clean_params = {k: v for k, v in (params or {}).items() if v is not None}
    full_url = f"{url}?{urllib.parse.urlencode(clean_params)}" if clean_params else url
    raw = http_get_bytes(
        full_url,
        headers=headers,
        opener=opener,
        timeout=timeout,
        error_cls=error_cls,
        http_error_hint=http_error_hint,
    )
    try:
        return json.loads(raw.decode("utf-8"))
    except json.JSONDecodeError as exc:
        raise error_cls(non_json_message or f"Non-JSON response from {urllib.parse.urlparse(url).path}") from exc


def select_unretained[Item, Hit, Cursor](
    fetch_page: Callable[[Cursor | None], tuple[Sequence[Item], Cursor | None]],
    *,
    limit: int,
    item_id: Callable[[Item], str],
    seen_ids: set[str],
    preflight: Callable[[Item], Hit | None],
    verify: Callable[[Item], None] | None = None,
) -> tuple[list[Item], dict[str, Hit]]:
    """Page until `limit` items miss the preflight check or the source runs out.

    `fetch_page(cursor)` returns one page and the next cursor (`None` ends paging; the first call
    gets `None`). Paging also ends on an empty page or a repeated cursor. Items whose id is in
    `seen_ids` are skipped. Every other item is selected; a preflight hit is recorded by id and does
    not count toward `limit`, a miss does. `verify` runs on every item first. The next page is only
    requested while fewer than `limit` misses are selected.
    """
    items: list[Item] = []
    hits: dict[str, Hit] = {}
    misses = 0
    cursor: Cursor | None = None
    seen_cursors: set[Cursor] = set()
    while misses < limit:
        page, cursor = fetch_page(cursor)
        if not page:
            break
        for item in page:
            if verify is not None:
                verify(item)
            ident = item_id(item)
            if ident in seen_ids:
                continue
            hit = preflight(item)
            seen_ids.add(ident)
            items.append(item)
            if hit is not None:
                hits[ident] = hit
                continue
            misses += 1
            if misses >= limit:
                return items, hits
        if cursor is None or cursor in seen_cursors:
            break
        seen_cursors.add(cursor)
    return items, hits


@dataclass
class IncrementalRun:
    """State of one incremental collect run: scope, prior cursor, receipts, observed versions, skips.

    `incremental` is set when a cursor is read and committed; `preflight` is set unless the run is a
    full rescan. Plain functions drive the connector loops; this object only holds their shared state.
    """

    store: CursorStore
    connector: str
    scope_key: str
    profile: str
    overlap_seconds: int
    incremental: bool
    preflight: bool
    stored: list[StoredReceipt] = field(default_factory=list)
    observed_versions: list[str | None] = field(default_factory=list)
    skipped_count: int = 0

    @classmethod
    def start(
        cls,
        bucket: CollectorBucket,
        connector: str,
        scope_key: str,
        *,
        incremental: bool,
        full_rescan: bool,
        profile: str = "default",
        overlap_seconds: int = DEFAULT_OVERLAP_SECONDS,
        cursor_store: CursorStore | None = None,
    ) -> IncrementalRun:
        use_incremental = bool(incremental and not full_rescan)
        store = cursor_store or CursorStore(bucket)
        return cls(
            store=store,
            connector=connector,
            scope_key=scope_key,
            profile=profile,
            overlap_seconds=overlap_seconds,
            incremental=use_incremental,
            preflight=not full_rescan,
        )

    @property
    def watermark(self) -> str | None:
        """Prior cursor watermark of an incremental run; `None` on first run or when not incremental."""
        if not self.incremental:
            return None
        prior = self.store.get_cursor(self.connector, self.scope_key, profile=self.profile)
        return prior.watermark_updated_at if prior else None

    def observe(self, version: str | None) -> None:
        self.observed_versions.append(version)

    def reuse(self, receipt: StoredReceipt) -> None:
        """Keep an already-retained receipt and count it as skipped."""
        self.stored.append(receipt)
        self.skipped_count += 1

    def record(self, receipt: StoredReceipt) -> None:
        self.stored.append(receipt)

    def commit(self, *, has_work: bool, **batch: Any) -> list[StoredReceipt]:
        """Advance the cursor for an incremental run that had work, then return the stored receipts."""
        if self.incremental and has_work:
            self.store.commit_batch(
                self.connector,
                self.scope_key,
                profile=self.profile,
                observed_versions=self.observed_versions,
                stored_receipts=self.stored,
                skipped_count=self.skipped_count,
                overlap_seconds=self.overlap_seconds,
                **batch,
            )
        return self.stored


def dedupe_nonempty_ids(values: Iterable[Any]) -> list[str]:
    """Strip, discard blanks, and deduplicate string identifiers while preserving order."""
    return list(dict.fromkeys(cleaned for raw in values if (cleaned := str(raw).strip())))


def record_remote_receipt(
    bucket: CollectorBucket,
    *,
    connector: str,
    system: str,
    instance: str | None,
    upstream_id: str,
    upstream_version: str | None,
    locator: str,
    artifact_bytes: bytes,
    artifact_filename: str,
    markdown_bytes: bytes,
    floor: HandlingFloor,
    base_metadata: Mapping[str, Any],
    renditions: list[RenditionInput] | None = None,
    attachments: list[AttachmentInput] | None = None,
    include_attachments: bool = True,
    errors: Sequence[str] = (),
) -> StoredReceipt:
    """Record a JSON-artifact remote receipt; attachment errors make it `partial`, skipped attachments are flagged."""
    metadata = dict(base_metadata)
    if not include_attachments:
        metadata["attachments_skipped"] = True
    if errors:
        metadata["errors"] = list(errors)
    return bucket.record(
        connector=connector,
        origin_kind="declared-remote",
        system=system,
        instance=instance,
        upstream_id=upstream_id,
        upstream_version=upstream_version,
        locator=locator,
        artifact_bytes=artifact_bytes,
        artifact_filename=artifact_filename,
        artifact_mime="application/json",
        renditions=renditions,
        attachments=attachments,
        handling=detect_handling(markdown_bytes, mime="text/markdown", floor=floor),
        metadata=metadata,
        scan_completeness="partial" if errors else "complete",
    )


def iter_local_source_files(
    source_path: Path | str,
    *,
    glob_pattern: str,
    recursive: bool,
    error_cls: type[Exception],
) -> tuple[Path, list[Path]]:
    """Validate `source_path` and return `(root_dir, files)` for a single file or matching directory tree."""
    target = assert_safe_storage_path(source_path, error_cls=error_cls)
    if not target.is_dir():
        return target.parent, [target]
    candidates = target.rglob(glob_pattern) if recursive else target.glob(glob_pattern)
    return target, sorted(p for p in candidates if p.is_file() and not p.is_symlink())

