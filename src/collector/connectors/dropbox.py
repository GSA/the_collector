"""Local human-dropbox directory scanner emitting collector.receipt/v1 provenance."""

from __future__ import annotations

import os
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from collector.bucket import (
    CollectorBucket,
    RenditionInput,
    StoredReceipt,
    assert_safe_storage_path,
    read_regular_file_bytes,
)
from collector.connectors.atlassian import (
    AtlassianError,
    build_jira_ticket_renditions,
    parse_jira_xml_export,
)
from collector.constants import DROPBOX_CONNECTOR, IGNORED_EXACT_NAMES, IGNORED_SUFFIXES
from collector.handling import detect_handling, guess_mime, sanitize_filename


class DropboxError(RuntimeError):
    """Raised when a dropbox root is unsafe or mutated during ingestion."""


def is_ignored_dropbox_entry(name: str) -> bool:
    if not name or name in IGNORED_EXACT_NAMES:
        return True
    if name.startswith(".") or name.startswith("~$"):
        return True
    lower = name.lower()
    return any(name.endswith(sfx) or lower.endswith(sfx.lower()) for sfx in IGNORED_SUFFIXES)


def _maybe_jira_xml_renditions(filename: str, data: bytes) -> tuple[list[RenditionInput], dict[str, Any]]:
    if not filename.lower().endswith(".xml"):
        return [], {}
    try:
        parsed = parse_jira_xml_export(data)
    except AtlassianError:
        return [], {}
    key = parsed["key"]
    return (
        build_jira_ticket_renditions(key, normalized_ticket=parsed),
        {"detected_format": "jira-rss-xml", "issue_key": key},
    )


def scan_dropbox(
    bucket: CollectorBucket,
    dropbox_dir: Path | str,
    *,
    system: str = "human-dropbox",
    explicit_cui: bool = False,
    explicit_markings: Iterable[str] = (),
    source_scope: str = "restricted",
) -> dict[str, Any]:
    """Scan a local dropbox directory without following symlinks and record receipts."""
    root = assert_safe_storage_path(dropbox_dir, error_cls=DropboxError)
    if not root.is_dir():
        raise DropboxError(f"Dropbox directory does not exist: {root}")

    created_ids: list[str] = []
    unchanged_ids: list[str] = []
    ignored_paths: list[str] = []
    refused_symlinks: list[str] = []

    def _walk(current: Path) -> None:
        with os.scandir(current) as entries:
            ordered = sorted(entries, key=lambda e: e.name)
        for entry in ordered:
            rel_posix = Path(entry.path).relative_to(root).as_posix()
            if entry.is_symlink():
                refused_symlinks.append(rel_posix)
                continue
            if is_ignored_dropbox_entry(entry.name):
                ignored_paths.append(rel_posix)
                continue
            if entry.is_dir(follow_symlinks=False):
                _walk(Path(entry.path))
                continue
            if not entry.is_file(follow_symlinks=False):
                ignored_paths.append(rel_posix)
                continue

            raw_bytes = read_regular_file_bytes(Path(entry.path), error_cls=DropboxError)
            safe_name = sanitize_filename(entry.name)
            mime = guess_mime(safe_name)
            handling = detect_handling(
                raw_bytes,
                mime=mime,
                explicit_cui=explicit_cui,
                explicit_markings=explicit_markings,
                source_scope=source_scope,
            )
            renditions, extra_meta = _maybe_jira_xml_renditions(entry.name, raw_bytes)
            stored: StoredReceipt = bucket.record(
                connector=DROPBOX_CONNECTOR,
                origin_kind="local-path",
                system=system,
                instance=None,
                upstream_id=rel_posix,
                upstream_version=None,
                locator=rel_posix,
                artifact_bytes=raw_bytes,
                artifact_filename=safe_name,
                artifact_mime=mime,
                renditions=renditions,
                attachments=[],
                handling=handling,
                metadata={"relative_path": rel_posix, **extra_meta},
            )
            if stored.created:
                created_ids.append(stored.receipt["receipt_id"])
            else:
                unchanged_ids.append(stored.receipt["receipt_id"])

    _walk(root)
    return {
        "dropbox_dir": str(root),
        "system": system,
        "created_receipts": created_ids,
        "unchanged_receipts": unchanged_ids,
        "ignored_entries": ignored_paths,
        "refused_symlinks": refused_symlinks,
    }
