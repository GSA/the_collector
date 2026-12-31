"""Authoritative `origin.upstream_version` builders for sources with structured version metadata.

Each builder returns a deterministic, locale-independent string or raises `VersionError`.
Builders never guess a version from filenames or local mtimes.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterable, Mapping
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


_FRACTION_RE = re.compile(r"\.(\d+)")


def parse_chat_timestamp(value: object) -> datetime:
    """Parse a Google Chat RFC 3339 timestamp (nanosecond fractions allowed) into an aware UTC datetime."""
    if not isinstance(value, str) or not value.strip():
        raise VersionError(f"Google Chat timestamp must be a non-empty string, got {value!r}")
    text = value.strip()
    if text.endswith(("Z", "z")):
        text = f"{text[:-1]}+00:00"
    text = _FRACTION_RE.sub(lambda m: "." + m.group(1)[:6].ljust(6, "0"), text, count=1)
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise VersionError(f"Invalid Google Chat timestamp: {value!r}") from exc
    return (parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)).astimezone(UTC)


def gchat_attachment_refs(message: Mapping[str, object]) -> list[str]:
    """Stable identifiers of a Chat message's attachments (resource name, media resource, or Drive file ID)."""
    refs: list[str] = []
    for att in message.get("attachment") or ():  # type: ignore[attr-defined]
        if not isinstance(att, Mapping):
            continue
        data_ref = att.get("attachmentDataRef")
        drive_ref = att.get("driveDataRef")
        ref = (
            att.get("name")
            or (data_ref.get("resourceName") if isinstance(data_ref, Mapping) else None)
            or (drive_ref.get("driveFileId") if isinstance(drive_ref, Mapping) else None)
            or att.get("contentName")
        )
        if ref:
            refs.append(str(ref))
    return sorted(refs)


def build_gchat_version(messages: Iterable[Mapping[str, object]]) -> str:
    """Return `count:<N>|latest:<max update time>|sha256:<hex>` for the messages of one Chat conversation.

    The digest covers each message's name, create/update/delete times, text, and attachment references, so a new
    reply, an edit, or a deletion advances the version while an unchanged re-poll reproduces it exactly.
    """
    rows: list[list[object]] = []
    latest_text: str | None = None
    latest_at: datetime | None = None
    for msg in messages:
        name, created = msg.get("name"), msg.get("createTime")
        if not isinstance(name, str) or not name:
            raise VersionError("Google Chat messages require a resource name")
        stamp = str(msg.get("lastUpdateTime") or created or "")
        moment = parse_chat_timestamp(stamp)
        if latest_at is None or moment > latest_at:
            latest_at, latest_text = moment, stamp
        rows.append(
            [
                name,
                created,
                msg.get("lastUpdateTime") or None,
                msg.get("deleteTime") or None,
                msg.get("text") or "",
                gchat_attachment_refs(msg),
            ]
        )
    if not rows or latest_text is None:
        raise VersionError("A Google Chat conversation needs at least one message to derive a version")
    rows.sort(key=lambda row: str(row[0]))
    digest = hashlib.sha256(
        json.dumps(rows, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    ).hexdigest()
    return f"count:{len(rows)}|latest:{latest_text}|sha256:{digest}"
