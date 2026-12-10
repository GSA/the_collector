"""Authoritative `origin.upstream_version` builders for sources with structured version metadata.

Each builder returns a deterministic, locale-independent string or raises `VersionError`.
Builders never guess a version from filenames or local mtimes.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime

MIME_TOKEN_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9!#$&^_.+-]{0,126}/[A-Za-z0-9][A-Za-z0-9!#$&^_.+-]{0,126}$")
SNOW_TIMESTAMP_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}:[0-9]{2}Z?$")
MD5_RE = re.compile(r"^[0-9a-fA-F]{32}$")
REVISION_ID_RE = re.compile(r"^[A-Za-z0-9._~=-]{1,100}$")
DIGITS_RE = re.compile(r"^[0-9]{1,12}$")


class VersionError(ValueError):
    """Raised when upstream version metadata is missing or not in canonical form."""


def _digits(value: object, name: str) -> str:
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        raise VersionError(f"{name} must be a non-negative integer, got {value!r}")
    text = str(value)
    if not DIGITS_RE.fullmatch(text):
        raise VersionError(f"{name} must be a non-negative integer, got {value!r}")
    return str(int(text))


def servicenow_upstream_version(sys_mod_count: object, sys_updated_on: object) -> str:
    """Return `<sys_mod_count>@<UTC sys_updated_on>` from ServiceNow API values.

    `sys_updated_on` must be the API's internal UTC form (`YYYY-MM-DD HH:MM:SS`) or ISO-8601 with `Z`.
    Locale-dependent display strings are rejected.
    """
    count = _digits(sys_mod_count, "sys_mod_count")
    if not isinstance(sys_updated_on, str) or not SNOW_TIMESTAMP_RE.fullmatch(sys_updated_on.strip()):
        raise VersionError(f"sys_updated_on must be canonical UTC 'YYYY-MM-DD HH:MM:SS', got {sys_updated_on!r}")
    raw = sys_updated_on.strip().removesuffix("Z").replace(" ", "T")
    try:
        stamp = datetime.fromisoformat(raw).replace(tzinfo=UTC)
    except ValueError as exc:
        raise VersionError(f"sys_updated_on is not a valid timestamp: {sys_updated_on!r}") from exc
    return f"{count}@{stamp.strftime('%Y-%m-%dT%H:%M:%SZ')}"


def gdrive_binary_upstream_version(*, head_revision_id: str | None = None, md5_checksum: str | None = None) -> str:
    """Return `rev:<headRevisionId>[;md5:<md5Checksum>]` for Google Drive binary files."""
    parts: list[str] = []
    if head_revision_id is not None:
        if not isinstance(head_revision_id, str) or not REVISION_ID_RE.fullmatch(head_revision_id):
            raise VersionError(f"Invalid headRevisionId: {head_revision_id!r}")
        parts.append(f"rev:{head_revision_id}")
    if md5_checksum is not None:
        if not isinstance(md5_checksum, str) or not MD5_RE.fullmatch(md5_checksum):
            raise VersionError(f"Invalid md5Checksum: {md5_checksum!r}")
        parts.append(f"md5:{md5_checksum.lower()}")
    if not parts:
        raise VersionError("Drive binary files require headRevisionId or md5Checksum")
    return ";".join(parts)


def gdrive_native_upstream_version(*, version: object, export_mime: str | None) -> str:
    """Return `v<version>;export=<MIME>` for Google Docs/Sheets/Slides exports."""
    number = _digits(version, "version")
    if not isinstance(export_mime, str) or not MIME_TOKEN_RE.fullmatch(export_mime):
        raise VersionError(f"Drive native exports require an explicit export MIME type, got {export_mime!r}")
    return f"v{number};export={export_mime}"
