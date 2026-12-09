"""Local human-dropbox directory scanner emitting collector.receipt/v1 provenance."""

from __future__ import annotations

import json
import os
import stat
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from collector.bucket import CollectorBucket, RenditionInput, StoredReceipt
from collector.connectors.atlassian import (
    AtlassianError,
    normalized_ticket_to_markdown,
    parse_jira_xml_export,
)
from collector.constants import IGNORED_EXACT_NAMES, IGNORED_SUFFIXES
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


def _read_regular_file_once(path: Path) -> bytes:
    before = path.stat(follow_symlinks=False)
    if stat.S_ISLNK(before.st_mode) or not stat.S_ISREG(before.st_mode):
        raise DropboxError(f"Refusing non-regular or symlinked file: {path}")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags)
    with os.fdopen(fd, "rb") as handle:
        data = handle.read()
        after = os.fstat(handle.fileno())
    if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (
        after.st_dev,
        after.st_ino,
        len(data),
        after.st_mtime_ns,
    ):
        raise DropboxError(f"File mutated concurrently during dropbox scan: {path}")
    return data


def _maybe_jira_xml_renditions(filename: str, data: bytes) -> tuple[list[RenditionInput], dict[str, Any]]:
    if not filename.lower().endswith(".xml"):
        return [], {}
    try:
        parsed = parse_jira_xml_export(data)
    except AtlassianError:
        return [], {}
    key = parsed["key"]
    md_bytes = normalized_ticket_to_markdown(parsed).encode("utf-8")
    norm_bytes = (json.dumps(parsed, indent=2, sort_keys=True, ensure_ascii=False) + "\n").encode("utf-8")
    return (
        [
            RenditionInput(role="markdown", data=md_bytes, filename=f"{key}.md", mime="text/markdown"),
            RenditionInput(
                role="normalized-ticket",
                data=norm_bytes,
                filename=f"{key}.ticket.json",
                mime="application/json",
            ),
        ],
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
    root = Path(dropbox_dir).expanduser().absolute()
    if any(part.is_symlink() for part in (root, *root.parents)):
        raise DropboxError(f"Refusing symlinked dropbox root or ancestor: {dropbox_dir}")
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

            file_path = Path(entry.path)
            raw_bytes = _read_regular_file_once(file_path)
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
                connector="human-dropbox",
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
