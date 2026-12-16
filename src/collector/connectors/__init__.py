"""Read-only source connectors and shared GET-only HTTP helpers for The Collector."""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

HttpOpener = Callable[[urllib.request.Request, int], bytes]


class ConnectorError(RuntimeError):
    """Base connector failure. `status` is the HTTP status when the failure was an HTTP error."""

    def __init__(self, message: str, *, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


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
            detail = exc.read().decode("utf-8", errors="replace")[:400]
        finally:
            exc.close()
        message = http_error_hint if http_error_hint is not None else detail
        raise error_cls(f"HTTP {exc.code} GET {parsed.path}: {message}", status=exc.code) from exc
    except urllib.error.URLError as exc:
        raise error_cls(f"Network error GET {parsed.path}: {exc.reason}") from exc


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
