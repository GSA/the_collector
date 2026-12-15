"""Strictly read-only Google Drive v3 client (GET only; `drive.readonly` or an rclone read-only token).

Inventory code uses only the metadata calls (files, shared drives, changes feed). Collection code additionally
calls `download` (`alt=media`) and `export` (native Docs, Sheets and Slides). Revision strings follow
`collector.versions`.
"""

from __future__ import annotations

import re
import urllib.parse
from collections.abc import Callable, Iterator, Mapping
from typing import Any

from collector.config import ConfigError
from collector.connectors import HttpOpener, http_get_bytes, http_get_json
from collector.constants import (
    GDRIVE_API_BASE,
    GDRIVE_FOLDER_MIME,
    GDRIVE_NATIVE_MIME_PREFIX,
    GDRIVE_SHORTCUT_MIME,
)
from collector.versions import VersionError, gdrive_binary_upstream_version

FILE_FIELDS = (
    "id,name,mimeType,size,modifiedTime,trashed,parents,driveId,webViewLink,ownedByMe,"
    "owners(displayName,emailAddress),shortcutDetails(targetId,targetMimeType),"
    "headRevisionId,md5Checksum,version"
)
_STATUS_RE = re.compile(r"^HTTP (\d{3}) ")
MAX_PAGE_SIZE = 1000


class DriveError(RuntimeError):
    """Raised for Drive API failures. `status` is the HTTP status when the failure was an HTTP error."""

    def __init__(self, message: str, *, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


def _with_status(exc: DriveError) -> DriveError:
    match = _STATUS_RE.match(str(exc))
    if match and exc.status is None:
        return DriveError(str(exc), status=int(match.group(1)))
    return exc


class DriveClient:
    """Read-only Drive v3 metadata client."""

    def __init__(
        self,
        *,
        token_provider: Callable[[], str],
        api_base: str = GDRIVE_API_BASE,
        opener: HttpOpener | None = None,
    ) -> None:
        self._token_provider = token_provider
        self.api_base = api_base.rstrip("/")
        self._opener = opener

    def _auth(self, accept: str) -> dict[str, str]:
        """Request headers; a token-provider failure becomes a `DriveError` so reports carry it."""
        try:
            token = self._token_provider()
        except ConfigError as exc:
            raise DriveError(f"Drive authentication failed: {exc}") from exc
        return {"Authorization": f"Bearer {token}", "Accept": accept}

    def _get(self, path: str, params: Mapping[str, Any]) -> Any:
        try:
            return http_get_json(
                f"{self.api_base}/{path.lstrip('/')}",
                params=params,
                headers=self._auth("application/json"),
                opener=self._opener,
                timeout=60,
                error_cls=DriveError,
                non_json_message=f"Non-JSON response from Drive {path}",
            )
        except DriveError as exc:
            raise _with_status(exc) from exc

    def _get_bytes(self, path: str, params: Mapping[str, Any]) -> bytes:
        clean = {k: v for k, v in params.items() if v is not None}
        url = f"{self.api_base}/{path.lstrip('/')}?{urllib.parse.urlencode(clean)}"
        try:
            return http_get_bytes(
                url,
                headers=self._auth("*/*"),
                opener=self._opener,
                timeout=300,
                error_cls=DriveError,
            )
        except DriveError as exc:
            raise _with_status(exc) from exc

    def _pages(self, path: str, params: dict[str, Any], key: str) -> Iterator[dict[str, Any]]:
        token: str | None = None
        seen: set[str] = set()
        while True:
            page = self._get(path, {**params, "pageToken": token})
            yield page
            token = page.get(key)
            if not token or token in seen:
                return
            seen.add(token)

    # -- files ------------------------------------------------------------------

    def list_files(
        self, *, query: str | None = None, corpora: str = "user", drive_id: str | None = None, page_size: int = 500
    ) -> Iterator[dict[str, Any]]:
        params: dict[str, Any] = {
            "q": query,
            "corpora": corpora,
            "driveId": drive_id,
            "supportsAllDrives": "true",
            "includeItemsFromAllDrives": "true" if drive_id else "false",
            "pageSize": max(1, min(page_size, MAX_PAGE_SIZE)),
            "fields": f"nextPageToken,incompleteSearch,files({FILE_FIELDS})",
        }
        for page in self._pages("/files", params, "nextPageToken"):
            if page.get("incompleteSearch"):
                raise DriveError("Drive reported an incomplete search; the listing is not trustworthy")
            yield from page.get("files") or []

    def list_children(
        self, folder_id: str, *, include_trashed: bool = False, page_size: int = 500
    ) -> list[dict[str, Any]]:
        """Direct children of a folder (or a shared-drive root), across My Drive and shared drives."""
        query = f"'{folder_id}' in parents"
        if not include_trashed:
            query += " and trashed = false"
        params: dict[str, Any] = {
            "q": query,
            "corpora": "allDrives",
            "supportsAllDrives": "true",
            "includeItemsFromAllDrives": "true",
            "pageSize": max(1, min(page_size, MAX_PAGE_SIZE)),
            "fields": f"nextPageToken,incompleteSearch,files({FILE_FIELDS})",
        }
        rows: list[dict[str, Any]] = []
        for page in self._pages("/files", params, "nextPageToken"):
            if page.get("incompleteSearch"):
                raise DriveError("Drive reported an incomplete search; the listing is not trustworthy")
            rows.extend(page.get("files") or [])
        return rows

    def get_file(self, file_id: str, *, fields: str = "id,name,parents,driveId") -> dict[str, Any]:
        return self._get(f"/files/{file_id}", {"fields": fields, "supportsAllDrives": "true"})

    def get_file_meta(self, file_id: str) -> dict[str, Any]:
        """Full inventory/collection metadata for one file (`FILE_FIELDS`)."""
        return self.get_file(file_id, fields=FILE_FIELDS)

    def download(self, file_id: str) -> bytes:
        """Fetch the bytes of a binary (non-native) file with a read-only GET (`alt=media`)."""
        return self._get_bytes(f"/files/{file_id}", {"alt": "media", "supportsAllDrives": "true"})

    def export(self, file_id: str, mime_type: str) -> bytes:
        """Export a native Google Docs, Sheets or Slides file to an explicit MIME type with a read-only GET."""
        return self._get_bytes(f"/files/{file_id}/export", {"mimeType": mime_type})

    # -- shared drives ----------------------------------------------------------

    def list_drives(self, *, page_size: int = 100) -> list[dict[str, Any]]:
        params = {"pageSize": max(1, min(page_size, 100)), "fields": "nextPageToken,drives(id,name)"}
        drives: list[dict[str, Any]] = []
        for page in self._pages("/drives", params, "nextPageToken"):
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
