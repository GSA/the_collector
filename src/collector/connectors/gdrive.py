"""Strictly read-only Google Drive v3 client (GET only; `drive.readonly` or an rclone read-only token).

Inventory code uses only the metadata calls (files, shared drives, changes feed). Collection code additionally
calls `download` (`alt=media`) and `export` (native Docs, Sheets and Slides). Revision strings follow
`collector.versions`.
"""

from __future__ import annotations

import json
import time
import urllib.parse
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import Any

from collector.config import ConfigError
from collector.connectors import ConnectorError, HttpOpener, http_get_bytes, http_get_json
from collector.constants import (
    GDRIVE_API_BASE,
    GDRIVE_EXPORT_TOO_LARGE_REASON,
    GDRIVE_FOLDER_MIME,
    GDRIVE_MAX_BACKOFF_SECONDS,
    GDRIVE_NATIVE_MIME_PREFIX,
    GDRIVE_RETRY_STATUSES,
    GDRIVE_SHORTCUT_MIME,
)
from collector.versions import VersionError, gdrive_binary_upstream_version

FILE_FIELDS = (
    "id,name,mimeType,size,modifiedTime,trashed,parents,driveId,webViewLink,ownedByMe,"
    "owners(displayName,emailAddress),shortcutDetails(targetId,targetMimeType),"
    "headRevisionId,md5Checksum,version,sharedWithMeTime"
)
MAX_PAGE_SIZE = 1000


class DriveError(ConnectorError):
    """Raised for Drive API failures. `status` is the HTTP status when the failure was an HTTP error."""


class DriveExportTooLarge(DriveError):
    """Drive refused to export a native file because it exceeds the export size limit (a permanent refusal)."""


def _is_export_too_large(exc: DriveError) -> bool:
    """True only for HTTP 403 whose structured error names `exportSizeLimitExceeded`; anything else is not it."""
    if exc.status != 403 or not exc.detail:
        return False
    try:
        errors = json.loads(exc.detail)["error"]["errors"]
    except ValueError, KeyError, TypeError:
        return False
    return isinstance(errors, list) and any(
        isinstance(e, dict) and e.get("reason") == GDRIVE_EXPORT_TOO_LARGE_REASON for e in errors
    )


class DriveClient:
    """Read-only Drive v3 metadata client."""

    def __init__(
        self,
        *,
        token_provider: Callable[[], str],
        api_base: str = GDRIVE_API_BASE,
        opener: HttpOpener | None = None,
        retries: int = 0,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        self._token_provider = token_provider
        self.api_base = api_base.rstrip("/")
        self._opener = opener
        self._retries = max(0, retries)
        self._sleep = sleeper
        self.api_calls = 0  # every HTTP attempt, retries included

    def _attempt[T](self, call: Callable[[], T]) -> T:
        """Run one GET; with `retries` set, rate limits (429), 5xx responses and transient connection drops back off.

        Auth failures, other HTTP errors and permanent transport failures raise at once.
        """
        for attempt in range(self._retries + 1):
            self.api_calls += 1
            try:
                return call()
            except DriveError as exc:
                transient = exc.status in GDRIVE_RETRY_STATUSES or (exc.status is None and exc.retryable)
                if not transient or attempt >= self._retries:
                    raise
                self._sleep(float(min(2**attempt, GDRIVE_MAX_BACKOFF_SECONDS)))
        raise AssertionError("unreachable")  # pragma: no cover

    def _auth(self, accept: str) -> dict[str, str]:
        """Request headers; a token-provider failure becomes a `DriveError` so reports carry it."""
        try:
            token = self._token_provider()
        except ConfigError as exc:
            raise DriveError(f"Drive authentication failed: {exc}") from exc
        return {"Authorization": f"Bearer {token}", "Accept": accept}

    def _get(self, path: str, params: Mapping[str, Any]) -> Any:
        return self._attempt(
            lambda: http_get_json(
                f"{self.api_base}/{path.lstrip('/')}",
                params=params,
                headers=self._auth("application/json"),
                opener=self._opener,
                timeout=60,
                error_cls=DriveError,
                non_json_message=f"Non-JSON response from Drive {path}",
            )
        )

    def _get_bytes(self, path: str, params: Mapping[str, Any]) -> bytes:
        clean = {k: v for k, v in params.items() if v is not None}
        url = f"{self.api_base}/{path.lstrip('/')}?{urllib.parse.urlencode(clean)}"
        return self._attempt(
            lambda: http_get_bytes(
                url,
                headers=self._auth("*/*"),
                opener=self._opener,
                timeout=300,
                error_cls=DriveError,
            )
        )

    def _pages(self, path: str, params: dict[str, Any]) -> Iterator[dict[str, Any]]:
        token: str | None = None
        seen: set[str] = set()
        while True:
            page = self._get(path, {**params, "pageToken": token})
            yield page
            token = page.get("nextPageToken")
            if not token or token in seen:
                return
            seen.add(token)

    # -- files ------------------------------------------------------------------

    def _iter_files(
        self, query: str | None, corpora: str, drive_id: str | None, include_all: bool, page_size: int
    ) -> Iterator[dict[str, Any]]:
        """Every file of a listing; the one place that pages `/files` and refuses an incomplete search."""
        params: dict[str, Any] = {
            "q": query,
            "corpora": corpora,
            "driveId": drive_id,
            "supportsAllDrives": "true",
            "includeItemsFromAllDrives": "true" if include_all else "false",
            "pageSize": max(1, min(page_size, MAX_PAGE_SIZE)),
            "fields": f"nextPageToken,incompleteSearch,files({FILE_FIELDS})",
        }
        for page in self._pages("/files", params):
            if page.get("incompleteSearch"):
                raise DriveError("Drive reported an incomplete search; the listing is not trustworthy")
            yield from page.get("files") or []

    def list_files(
        self, *, query: str | None = None, corpora: str = "user", drive_id: str | None = None, page_size: int = 500
    ) -> Iterator[dict[str, Any]]:
        return self._iter_files(query, corpora, drive_id, bool(drive_id), page_size)

    def list_children(
        self, folder_id: str, *, include_trashed: bool = False, page_size: int = 500
    ) -> list[dict[str, Any]]:
        """Direct children of a folder (or a shared-drive root), across My Drive and shared drives."""
        query = f"'{folder_id}' in parents"
        if not include_trashed:
            query += " and trashed = false"
        return list(self._iter_files(query, "allDrives", None, True, page_size))

    def get_file(self, file_id: str, *, fields: str = "id,name,parents,driveId") -> dict[str, Any]:
        return self._get(f"/files/{file_id}", {"fields": fields, "supportsAllDrives": "true"})

    def get_file_meta(self, file_id: str) -> dict[str, Any]:
        """Full inventory/collection metadata for one file (`FILE_FIELDS`)."""
        return self.get_file(file_id, fields=FILE_FIELDS)

    def download(self, file_id: str) -> bytes:
        """Fetch the bytes of a binary (non-native) file with a read-only GET (`alt=media`)."""
        return self._get_bytes(f"/files/{file_id}", {"alt": "media", "supportsAllDrives": "true"})

    def export(self, file_id: str, mime_type: str) -> bytes:
        """Export a native Google Docs, Sheets or Slides file to an explicit MIME type with a read-only GET.

        Raises `DriveExportTooLarge` for Drive's export size refusal; every other failure stays a `DriveError`.
        """
        try:
            return self._get_bytes(f"/files/{file_id}/export", {"mimeType": mime_type})
        except DriveError as exc:
            if _is_export_too_large(exc):
                raise DriveExportTooLarge(str(exc), status=exc.status, detail=exc.detail) from exc
            raise

    # -- shared drives ----------------------------------------------------------

    def list_drives(self, *, page_size: int = 100) -> list[dict[str, Any]]:
        params = {"pageSize": max(1, min(page_size, 100)), "fields": "nextPageToken,drives(id,name)"}
        drives: list[dict[str, Any]] = []
        for page in self._pages("/drives", params):
            drives.extend(page.get("drives") or [])
        return drives

    def get_drive(self, drive_id: str) -> dict[str, Any]:
        return self._get(f"/drives/{drive_id}", {"fields": "id,name"})

    # -- changes feed -----------------------------------------------------------

    def start_page_token(self, *, drive_id: str | None = None) -> str:
        res = self._get("/changes/startPageToken", {"supportsAllDrives": "true", "driveId": drive_id})
        token = res.get("startPageToken")
        if not token:
            raise DriveError("Drive returned no startPageToken")
        return str(token)

    def list_changes(self, page_token: str, *, drive_id: str | None = None) -> tuple[list[dict[str, Any]], str]:
        """Return all changes since `page_token` and the token to resume from next time."""
        params: dict[str, Any] = {
            "pageToken": page_token,
            "driveId": drive_id,
            "supportsAllDrives": "true",
            "includeItemsFromAllDrives": "true" if drive_id else "false",
            "includeRemoved": "true",
            "pageSize": MAX_PAGE_SIZE,
            "fields": f"nextPageToken,newStartPageToken,changes(changeType,removed,fileId,driveId,file({FILE_FIELDS}))",
        }
        changes: list[dict[str, Any]] = []
        token = page_token
        seen = {token}
        while True:
            page = self._get("/changes", {**params, "pageToken": token})
            changes.extend(page.get("changes") or [])
            if page.get("newStartPageToken"):
                return changes, str(page["newStartPageToken"])
            token = page.get("nextPageToken")
            if not token or token in seen:
                raise DriveError("Drive changes feed ended without a newStartPageToken")
            seen.add(str(token))


def drive_revision(meta: Mapping[str, Any]) -> str | None:
    """Revision string for inventory: binary files use `collector.versions` rules; natives use `v<version>`.

    Inventory never exports content, so a native file's revision does not claim an export MIME.
    """
    mime = str(meta.get("mimeType") or "")
    if mime.startswith(GDRIVE_NATIVE_MIME_PREFIX):
        version = meta.get("version")
        return f"v{int(version)}" if version is not None and str(version).isdigit() else None
    try:
        return gdrive_binary_upstream_version(
            head_revision_id=meta.get("headRevisionId"), md5_checksum=meta.get("md5Checksum")
        )
    except VersionError:
        return None


def is_folder(meta: Mapping[str, Any]) -> bool:
    return meta.get("mimeType") == GDRIVE_FOLDER_MIME


def is_shortcut(meta: Mapping[str, Any]) -> bool:
    return meta.get("mimeType") == GDRIVE_SHORTCUT_MIME


MAX_PATH_DEPTH = 64
_LOST_STATUSES = {403, 404}


class PathResolver:
    """Resolve a file's folder path from parent IDs, caching folders seen in listings and API lookups."""

    def __init__(
        self, client: DriveClient, *, roots: Mapping[str, str] | None = None, max_depth: int = MAX_PATH_DEPTH
    ) -> None:
        self._client = client
        self._roots = dict(roots or {})
        self._max_depth = max_depth
        self._folders: dict[str, dict[str, Any] | None] = {}

    def remember(self, meta: Mapping[str, Any]) -> None:
        if is_folder(meta):
            self._folders[str(meta["id"])] = dict(meta)

    def _lookup(self, folder_id: str) -> dict[str, Any] | None:
        if folder_id not in self._folders:
            try:
                self._folders[folder_id] = self._client.get_file(folder_id)
            except DriveError as exc:
                if exc.status not in _LOST_STATUSES:
                    raise
                self._folders[folder_id] = None
        return self._folders[folder_id]

    def _climb(self, parents: Sequence[str]) -> tuple[str | None, bool, str | None, bool]:
        """Return (folder path, complete, root ID reached, depth exhausted). The path excludes the My Drive root."""
        if not parents:
            return None, False, None, False
        names: list[str] = []
        current = parents[0]
        for _ in range(self._max_depth):
            if current in self._roots:
                names.append(self._roots[current])
                return "/".join(reversed(names)), True, current, False
            meta = self._lookup(current)
            if meta is None:
                return ("/".join(reversed(names)) or None), False, None, False
            grand = meta.get("parents") or []
            if not grand:  # My Drive root
                return "/".join(reversed(names)), True, None, False
            names.append(str(meta.get("name") or current))
            current = grand[0]
        return "/".join(reversed(names)), False, None, True

    def resolve(self, parents: Sequence[str]) -> tuple[str | None, bool]:
        """Return (folder path, complete). The path excludes the My Drive root and names shared drives by ID."""
        path, complete, _root, _exhausted = self._climb(parents)
        return path, complete

    def find_root(self, parents: Sequence[str]) -> tuple[str, str] | None:
        """Return (root ID, folder path) when the parents lead into one of this resolver's roots, else `None`.

        Raises `DriveError` when the ancestry is deeper than the limit: that is unresolved, not out of scope.
        """
        path, _complete, root, exhausted = self._climb(parents)
        if exhausted:
            raise DriveError(f"folder ancestry deeper than {self._max_depth} levels; scope cannot be decided")
        return (root, path or "") if root is not None else None
