"""One validator for Drive collections and shared-drive IDs, shared by profiles and inventory scans."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Sequence
from typing import Any

from collector.constants import GDRIVE_COLLECTIONS, GDRIVE_ID_RE

ScopeError = Callable[[str, Any], Exception]
"""Build the caller's exception from ``(kind, detail)``.

Kinds: ``collection`` (unsupported name), ``drive`` (invalid ID), ``blocked`` (IDs outside the allowlist),
``no_drives`` (``shared-drive`` requested without IDs).
"""


def normalize_drive_ids(raw: Any, error: Callable[[Any], Exception]) -> list[str]:
    """Return stripped, de-duplicated Drive IDs; raise ``error(bad_value)`` unless every entry is a valid ID."""
    if not isinstance(raw, (list, tuple)):
        raise error(raw)
    for value in raw:
        if not isinstance(value, str) or not GDRIVE_ID_RE.fullmatch(value.strip()):
            raise error(value)
    return list(dict.fromkeys(v.strip() for v in raw))


def validate_drive_scope(
    collections: Iterable[str],
    drive_ids: Iterable[str],
    *,
    allow_drives: Sequence[str] | None,
    error: ScopeError,
) -> tuple[list[str], list[str]]:
    """Check requested collections and shared-drive IDs; an allowlist is enforced fail-closed."""
    requested = list(collections)
    for col in requested:
        if col not in GDRIVE_COLLECTIONS:
            raise error("collection", col)
    cols = list(dict.fromkeys(requested))
    drives = normalize_drive_ids(list(drive_ids), lambda bad: error("drive", bad))
    if allow_drives is not None:
        if not drives:
            drives = list(allow_drives)
        blocked = sorted(set(drives) - set(allow_drives))
        if blocked:
            raise error("blocked", blocked)
    if "shared-drive" in cols and not drives:
        raise error("no_drives", None)
    if drives and "shared-drive" not in cols:
        cols.append("shared-drive")
    return cols, drives
