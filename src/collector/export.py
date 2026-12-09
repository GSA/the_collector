"""Local zero-network export bridges to The Librarian and The Engineer."""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any

from collector.bucket import (
    BucketError,
    CollectorBucket,
    assert_safe_storage_path,
    compute_upstream_key,
    ensure_private_directory,
)
from collector.constants import (
    LIBRARIAN_DESCRIPTOR_SUFFIX,
    LIBRARIAN_DROP_MARKER,
    LIBRARIAN_EXTENSION_FORMATS,
)
from collector.handling import sanitize_filename, sha256_hex


def _librarian_format_for(filename: str) -> str | None:
    ext = Path(filename).suffix.lower()
    return LIBRARIAN_EXTENSION_FORMATS.get(ext)


def _safe_segment(raw: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", raw.strip()).strip("._-")
    return cleaned[:120] or "item"


def _safe_local_component(raw: str) -> str:
    """Preserve already-safe local path components (including leading/trailing '_' or '-')."""
    if raw not in ("", ".", "..") and re.fullmatch(r"[A-Za-z0-9._-]{1,200}", raw) and not raw.startswith("."):
        return raw
    return sanitize_filename(raw)


def _write_private_file(path: Path, data: bytes) -> None:
    safe_path = assert_safe_storage_path(path)
    safe_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(safe_path.parent, 0o700)
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(safe_path, flags, 0o600)
    with os.fdopen(fd, "wb") as handle:
        handle.write(data)


def _select_primary_for_librarian(receipt: dict[str, Any]) -> dict[str, Any] | None:
    """Prefer a Markdown rendition for structured API JSON receipts when available, else primary artifact."""
    artifact = receipt["artifact"]
    if artifact["mime"] == "application/json":
        for rend in receipt["renditions"]:
            if rend["role"] == "markdown" and _librarian_format_for(rend["filename"]):
                return rend
    if _librarian_format_for(artifact["filename"]):
        return artifact
    for rend in receipt["renditions"]:
        if _librarian_format_for(rend["filename"]):
            return rend
    return None


def _build_librarian_descriptor(
    *,
    submission_id: str,
    format_name: str,
    staged_filename: str,
    actor: str,
    reason: str,
    origin: dict[str, Any],
    expected_sha256: str,
) -> dict[str, Any]:
    kind = origin["kind"]
    if kind == "operator-supplied":
        lib_origin = {"kind": "operator-supplied", "system": None, "locator": None, "version": None}
    elif kind == "local-path":
        lib_origin = {
            "kind": "local-path",
            "system": origin["system"],
            "locator": origin["locator"],
            "version": None,
        }
    else:
        lib_origin = {
            "kind": "declared-remote",
            "system": origin["system"],
            "locator": origin["locator"],
            "version": origin["upstream_version"],
        }
    return {
        "version": 1,
        "submission_id": submission_id,
        "correction_of": None,
        "format": format_name,
        "name": staged_filename,
        "actor": actor,
        "reason": reason,
        "origin": lib_origin,
        "expected_sha256": expected_sha256,
    }


def export_librarian_drop(
    bucket: CollectorBucket,
    out_dir: Path | str,
    *,
    actor: str = "collector",
    reason: str = "Retained source export from The Collector",
    connector: str | None = None,
    system: str | None = None,
    include_attachments: bool = True,
    enforce_private: bool = True,
) -> dict[str, Any]:
    """Materialize a Librarian .librarian-drop directory with v1 .submission.json descriptors."""
    dest = assert_safe_storage_path(out_dir)
    if enforce_private:
        ensure_private_directory(dest)
    dest.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(dest, 0o700)
    _write_private_file(dest / LIBRARIAN_DROP_MARKER, b"")

    exported = 0
    skipped = 0
    for receipt in bucket.iter_receipts(connector=connector, system=system, latest_only=True):
        if receipt["scan_completeness"] != "complete":
            skipped += 1
            continue
        primary = _select_primary_for_librarian(receipt)
        items: list[tuple[str, dict[str, Any], str]] = []
        if primary is not None:
            items.append(("primary", primary, receipt["origin"]["locator"]))
        if include_attachments:
            for att in receipt["attachments"]:
                if _librarian_format_for(att["filename"]):
                    att_locator = f"{receipt['origin']['locator']}#attachment={att['attachment_id']}"
                    if receipt["origin"]["kind"] == "local-path":
                        att_locator = f"{receipt['origin']['locator']}/{att['filename']}"
                    items.append((f"att-{att['attachment_id']}", att, att_locator))

        if not items:
            skipped += 1
            continue

        for tag, blob_ref, locator in items:
            fmt = _librarian_format_for(blob_ref["filename"])
            if fmt is None:
                skipped += 1
                continue
            sub_hash = sha256_hex(f"{receipt['receipt_id']}\0{tag}\0{blob_ref['sha256']}".encode())[:20]
            submission_id = f"col-{sub_hash}"
            staged_name = sanitize_filename(f"{submission_id}-{blob_ref['filename']}")
            item_origin = dict(receipt["origin"])
            item_origin["locator"] = locator
            descriptor = _build_librarian_descriptor(
                submission_id=submission_id,
                format_name=fmt,
                staged_filename=staged_name,
                actor=actor,
                reason=reason,
                origin=item_origin,
                expected_sha256=blob_ref["sha256"],
            )
            _write_private_file(dest / staged_name, bucket.read_blob(blob_ref))
            desc_bytes = (json.dumps(descriptor, indent=2, sort_keys=True) + "\n").encode("utf-8")
            _write_private_file(dest / f"{staged_name}{LIBRARIAN_DESCRIPTOR_SUFFIX}", desc_bytes)
            exported += 1

    return {"drop_dir": str(dest), "exported_submissions": exported, "skipped_items": skipped}


def export_cohort_inbox(
    bucket: CollectorBucket,
    out_dir: Path | str,
    *,
    connector: str | None = None,
    system: str | None = None,
    include_attachments: bool = True,
    enforce_private: bool = True,
) -> dict[str, Any]:
    """Materialize a deterministic, collision-resistant cohort --inbox tree."""
    dest = assert_safe_storage_path(out_dir)
    if enforce_private:
        ensure_private_directory(dest)
    dest.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(dest, 0o700)

    files_written = 0
    claimed_files: set[Path] = set()
    claimed_dirs: set[Path] = {dest}

    def _register_file(file_path: Path) -> None:
        claimed_files.add(file_path)
        anc = file_path.parent
        while anc != dest and dest in anc.parents:
            claimed_dirs.add(anc)
            anc = anc.parent

    for receipt in bucket.iter_receipts(connector=connector, system=system, latest_only=True):
        id_tag = compute_upstream_key(receipt["origin"])[:12]
        if receipt["origin"]["kind"] == "local-path":
            # Preserve safe relative paths under system root for local-path dropboxes,
            # disambiguating with the upstream identity digest on file or directory collision.
            rel_parts = [p for p in Path(receipt["origin"]["upstream_id"]).parts if p not in ("", ".", "..")]
            item_dir = dest / _safe_segment(receipt["origin"]["system"])
            claimed_dirs.add(item_dir)
            for raw_dir in rel_parts[:-1]:
                seg = _safe_local_component(raw_dir)
                next_dir = item_dir / seg
                if next_dir in claimed_files:
                    next_dir = item_dir / _safe_local_component(f"{seg}--dir-{id_tag}")
                item_dir = next_dir
                claimed_dirs.add(item_dir)

            raw_leaf = rel_parts[-1] if rel_parts else receipt["artifact"]["filename"]
            primary_name = _safe_local_component(raw_leaf)
            primary_path = item_dir / primary_name
            if primary_path in claimed_files or primary_path in claimed_dirs:
                p_obj = Path(primary_name)
                primary_name = _safe_local_component(f"{p_obj.stem}--{id_tag}{p_obj.suffix}")
                primary_path = item_dir / primary_name
            _register_file(primary_path)
            _write_private_file(primary_path, bucket.read_blob(receipt["artifact"]))
            files_written += 1
            if include_attachments and receipt["attachments"]:
                att_dir = item_dir / f"{primary_name}--{id_tag}.attachments"
                if att_dir in claimed_files:
                    att_dir = item_dir / f"{primary_name}--attdir-{id_tag}"
                claimed_dirs.add(att_dir)
                for idx, att in enumerate(receipt["attachments"], start=1):
                    att_name = sanitize_filename(f"att-{idx:02d}-{att['filename']}")
                    att_path = att_dir / att_name
                    _register_file(att_path)
                    _write_private_file(att_path, bucket.read_blob(att))
                    files_written += 1
            continue

        item_dir = (
            dest
            / _safe_segment(receipt["origin"]["system"])
            / f"{_safe_segment(receipt['origin']['upstream_id'])}--{id_tag}"
        )
        claimed_dirs.add(item_dir.parent)
        claimed_dirs.add(item_dir)
        primary = _select_primary_for_librarian(receipt) or receipt["artifact"]
        primary_path = item_dir / primary["filename"]
        _register_file(primary_path)
        _write_private_file(primary_path, bucket.read_blob(primary))
        files_written += 1
        if include_attachments:
            for idx, att in enumerate(receipt["attachments"], start=1):
                att_name = sanitize_filename(f"att-{idx:02d}-{att['filename']}")
                att_path = item_dir / att_name
                _register_file(att_path)
                _write_private_file(att_path, bucket.read_blob(att))
                files_written += 1

    return {"inbox_dir": str(dest), "files_written": files_written}


def export_jira_ticket(
    bucket: CollectorBucket,
    receipt_id: str,
    out_dir: Path | str,
    *,
    enforce_private: bool = True,
) -> dict[str, str]:
    """Export a retained Jira receipt's normalized-ticket JSON and provenance receipt for Engineer."""
    receipt = bucket.get_receipt(receipt_id)
    rendition = next((r for r in receipt["renditions"] if r["role"] == "normalized-ticket"), None)
    if rendition is None:
        raise BucketError(f"Receipt {receipt_id} has no normalized-ticket rendition")
    dest = assert_safe_storage_path(out_dir)
    if enforce_private:
        ensure_private_directory(dest)
    dest.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(dest, 0o700)

    ticket_path = dest / "ticket.json"
    receipt_out = dest / "collector-receipt.json"
    _write_private_file(ticket_path, bucket.read_blob(rendition))
    _write_private_file(receipt_out, (json.dumps(receipt, indent=2, sort_keys=True) + "\n").encode("utf-8"))
    return {"ticket_json": str(ticket_path), "receipt_json": str(receipt_out)}
