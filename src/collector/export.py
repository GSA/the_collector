"""Local zero-network export bridges to The Librarian and The Engineer."""

from __future__ import annotations

import json
import os
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any

from collector.bucket import (
    BucketError,
    CollectorBucket,
    assert_safe_storage_path,
    canonical_json_bytes,
    ensure_private_directory,
    receipt_is_retained,
    receipt_upstream_key,
    write_private_bytes,
)
from collector.changes import (
    is_material_classification,
    list_changes,
    load_consumer_state,
    normalize_diff_info,
    read_all_changes,
    resolve_upstream_receipts,
    save_consumer_state,
)
from collector.constants import (
    LIBRARIAN_DESCRIPTOR_SUFFIX,
    LIBRARIAN_DROP_MARKER,
    LIBRARIAN_EXTENSION_FORMATS,
    STRUCTURED_RECORD_CONNECTORS,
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


def _prepare_export_dir(out_dir: Path | str, *, enforce_private: bool) -> Path:
    dest = assert_safe_storage_path(out_dir)
    if enforce_private:
        ensure_private_directory(dest)
    dest.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(dest, 0o700)
    return dest


def _is_structured_record_receipt(receipt: dict[str, Any]) -> bool:
    """True when the primary artifact is canonical API JSON that belongs in a structured evidence batch."""
    if receipt["artifact"]["mime"] != "application/json":
        return False
    return receipt["origin"]["connector"] in STRUCTURED_RECORD_CONNECTORS or any(
        rend["role"] == "structured-record" for rend in receipt["renditions"]
    )


def select_primary_file(receipt: dict[str, Any], accepts: Callable[[str], bool]) -> dict[str, Any] | None:
    """Pick the prose artifact for prose-only exports, among files whose name `accepts` takes.

    Structured API JSON receipts stage their Markdown rendition when present. Receipts flagged by
    `_is_structured_record_receipt` never stage their JSON as prose; they stay in the bucket for
    structured evidence batches. A structured receipt without a Markdown rendition yields no prose.
    """
    artifact = receipt["artifact"]
    structured = _is_structured_record_receipt(receipt)
    if artifact["mime"] == "application/json":
        for rend in receipt["renditions"]:
            if rend["role"] == "markdown" and accepts(rend["filename"]):
                return rend
    if not structured and accepts(artifact["filename"]):
        return artifact
    if structured:
        return None
    for rend in receipt["renditions"]:
        if accepts(rend["filename"]):
            return rend
    return None


def _select_primary_for_librarian(receipt: dict[str, Any]) -> dict[str, Any] | None:
    """Pick the prose artifact the Librarian can read (a filename with a supported format class)."""
    return select_primary_file(receipt, lambda filename: _librarian_format_for(filename) is not None)


def _build_librarian_descriptor(
    *,
    submission_id: str,
    correction_of: str | None,
    format_name: str,
    staged_filename: str,
    actor: str,
    reason: str,
    origin: dict[str, Any],
    expected_sha256: str,
    receipt_identity: tuple[str, str] | None = None,
) -> dict[str, Any]:
    """Build a drop descriptor v1.

    By default the output is the plain v1 shape that current Librarian readers accept (closed key sets).
    When `receipt_identity` is `(receipt_id, upstream_key)`, four extra keys are added: root
    `collector_receipt_id` and `upstream_key`, and `origin.upstream_id` and `origin.instance`.
    Operator-supplied origins then carry `null` for all four. Only enable this for a reader that accepts them.
    """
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
    identity_fields: dict[str, Any] = {}
    if receipt_identity is not None:
        known = kind != "operator-supplied"
        lib_origin["upstream_id"] = origin["upstream_id"] if known else None
        lib_origin["instance"] = origin["instance"] if known else None
        identity_fields = {
            "collector_receipt_id": receipt_identity[0] if known else None,
            "upstream_key": receipt_identity[1] if known else None,
        }
    return {
        "version": 1,
        "submission_id": submission_id,
        "correction_of": correction_of,
        "format": format_name,
        "name": staged_filename,
        "actor": actor,
        "reason": reason,
        "origin": lib_origin,
        "expected_sha256": expected_sha256,
        **identity_fields,
    }


def _unlink_stale_drop_files(dest: Path, staged_name: str | None) -> None:
    if not staged_name:
        return
    for name in (staged_name, f"{staged_name}{LIBRARIAN_DESCRIPTOR_SUFFIX}"):
        candidate = dest / name
        if candidate.is_file() and not candidate.is_symlink():
            candidate.unlink(missing_ok=True)


def select_export_receipts(
    bucket: CollectorBucket,
    *,
    connector: str | None,
    system: str | None,
    material_only: bool,
) -> tuple[list[dict[str, Any]], int]:
    """Select receipts to stage, skipping federated references whose bytes this bucket does not hold.

    Returns (receipts, skipped_unresolved_references). Mirror receipts retain bytes and export normally.
    """
    if material_only:
        candidates = resolve_upstream_receipts(
            bucket,
            connector=connector,
            system=system,
            material_only=True,
        )
    else:
        candidates = bucket.iter_receipts(connector=connector, system=system, latest_only=True)
    retained = [r for r in candidates if receipt_is_retained(r)]
    return retained, len(candidates) - len(retained)


def export_librarian_drop(
    bucket: CollectorBucket,
    out_dir: Path | str,
    *,
    actor: str = "collector",
    reason: str = "Retained source export from The Collector",
    connector: str | None = None,
    system: str | None = None,
    include_attachments: bool = True,
    material_only: bool = False,
    consumer: str | None = None,
    enforce_private: bool = True,
    receipt_identity: bool = False,
) -> dict[str, Any]:
    """Materialize a Librarian .librarian-drop directory with v1 .submission.json descriptors.

    `receipt_identity` (default off) adds the optional receipt identity keys to new descriptors. A reused
    submission is re-staged in the shape it was first staged in, so its sidecar bytes never change.
    """
    dest = _prepare_export_dir(out_dir, enforce_private=enforce_private)
    write_private_bytes(dest / LIBRARIAN_DROP_MARKER, b"")

    state_consumer = consumer or "librarian-drop"
    state = load_consumer_state(bucket, state_consumer)
    tracked_items: dict[str, Any] = dict(state.get("items") or {})

    # Capture feed high-water mark before selecting receipts so concurrent arrivals stay pending.
    snapshot_events = read_all_changes(bucket)
    snapshot_max_seq = snapshot_events[-1]["seq"] if snapshot_events else state["acked_seq"]

    exported = 0
    updated = 0
    skipped = 0
    skipped_unchanged = 0
    receipts, unresolved = select_export_receipts(
        bucket,
        connector=connector,
        system=system,
        material_only=material_only,
    )
    for receipt in receipts:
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

        upstream_key = receipt_upstream_key(receipt)
        prev_item_entry = tracked_items.get(upstream_key) if isinstance(tracked_items.get(upstream_key), dict) else {}
        prev_subs: dict[str, Any] = {}
        if isinstance(prev_item_entry.get("submissions"), dict):
            prev_subs = dict(prev_item_entry["submissions"])
        next_subs: dict[str, Any] = dict(prev_subs)

        for tag, blob_ref, locator in items:
            fmt = _librarian_format_for(blob_ref["filename"])
            if fmt is None:
                skipped += 1
                continue
            prev_tag = prev_subs.get(tag) if isinstance(prev_subs.get(tag), dict) else None
            same_content = (
                prev_tag is not None
                and prev_tag.get("sha256") == blob_ref["sha256"]
                and prev_tag.get("filename") == blob_ref["filename"]
                and prev_tag.get("locator") == locator
            )
            if same_content:
                assert prev_tag is not None
                revision = int(prev_tag.get("revision", 1))
                submission_id = str(prev_tag["submission_id"])
                correction_of = prev_tag.get("correction_of")
                staged_name = str(prev_tag["staged_filename"])
                staged_file = dest / staged_name
                desc_file = dest / f"{staged_name}{LIBRARIAN_DESCRIPTOR_SUFFIX}"
                if staged_file.is_file() and desc_file.is_file():
                    skipped_unchanged += 1
                    exported += 1
                    continue
                item_origin = dict(receipt["origin"])
                item_origin["locator"] = locator
                if "upstream_version" in prev_tag:
                    item_origin["upstream_version"] = prev_tag["upstream_version"]
                # A reused submission keeps the receipt that first staged it, as it keeps its version.
                submission_receipt_id = str(prev_tag.get("receipt_id", receipt["receipt_id"]))
                with_identity = prev_tag.get("receipt_identity") is True
            else:
                submission_receipt_id = receipt["receipt_id"]
                with_identity = receipt_identity
                revision = (int(prev_tag.get("revision", 1)) + 1) if prev_tag is not None else 1
                seed = f"{receipt['receipt_id']}\0{tag}\0{blob_ref['sha256']}"
                if revision > 1:
                    seed = f"{seed}\0rev-{revision}"
                sub_hash = sha256_hex(seed.encode())[:20]
                submission_id = f"col-{sub_hash}"
                correction_of = None
                if prev_tag is not None and prev_tag.get("submission_id") != submission_id:
                    correction_of = str(prev_tag["submission_id"])
                    _unlink_stale_drop_files(dest, prev_tag.get("staged_filename"))
                staged_name = sanitize_filename(f"{submission_id}-{blob_ref['filename']}")
                item_origin = dict(receipt["origin"])
                item_origin["locator"] = locator

            descriptor = _build_librarian_descriptor(
                submission_id=submission_id,
                correction_of=correction_of,
                format_name=fmt,
                staged_filename=staged_name,
                actor=actor,
                reason=reason,
                origin=item_origin,
                expected_sha256=blob_ref["sha256"],
                receipt_identity=(submission_receipt_id, upstream_key) if with_identity else None,
            )
            write_private_bytes(dest / staged_name, bucket.read_blob(blob_ref))
            write_private_bytes(dest / f"{staged_name}{LIBRARIAN_DESCRIPTOR_SUFFIX}", canonical_json_bytes(descriptor))
            next_subs[tag] = {
                "receipt_id": submission_receipt_id,
                "submission_id": submission_id,
                "correction_of": correction_of,
                "revision": revision,
                "sha256": blob_ref["sha256"],
                "filename": blob_ref["filename"],
                "locator": locator,
                "upstream_version": item_origin["upstream_version"],
                "staged_filename": staged_name,
                **({"receipt_identity": True} if with_identity else {}),
            }
            exported += 1
            updated += 1

        merged_entry = dict(prev_item_entry)
        merged_entry.update(
            {
                "receipt_id": receipt["receipt_id"],
                "upstream_version": receipt["origin"]["upstream_version"],
                "submissions": next_subs,
            }
        )
        tracked_items[upstream_key] = merged_entry

    if consumer is not None and snapshot_max_seq > state["acked_seq"]:
        state["acked_seq"] = snapshot_max_seq
    state["items"] = tracked_items
    save_consumer_state(bucket, state_consumer, state)

    result: dict[str, Any] = {
        "drop_dir": str(dest),
        "exported_submissions": exported,
        "updated_submissions": updated,
        "skipped_items": skipped,
        "skipped_unchanged": skipped_unchanged,
        "skipped_unresolved_references": unresolved,
    }
    if consumer is not None:
        result["consumer"] = consumer
        result["acked_seq"] = state["acked_seq"]
    return result


def export_cohort_inbox(
    bucket: CollectorBucket,
    out_dir: Path | str,
    *,
    connector: str | None = None,
    system: str | None = None,
    include_attachments: bool = True,
    material_only: bool = False,
    consumer: str | None = None,
    enforce_private: bool = True,
) -> dict[str, Any]:
    """Materialize a deterministic, collision-resistant cohort --inbox tree."""
    dest = _prepare_export_dir(out_dir, enforce_private=enforce_private)

    files_written = 0
    claimed_files: set[Path] = set()
    claimed_dirs: set[Path] = {dest}

    def _stage_file(file_path: Path, blob_ref: dict[str, Any]) -> None:
        nonlocal files_written
        claimed_files.add(file_path)
        anc = file_path.parent
        while anc != dest and dest in anc.parents:
            claimed_dirs.add(anc)
            anc = anc.parent
        write_private_bytes(file_path, bucket.read_blob(blob_ref))
        files_written += 1

    def _stage_attachments(target_dir: Path, attachments: list[dict[str, Any]]) -> None:
        for idx, att in enumerate(attachments, start=1):
            att_name = sanitize_filename(f"att-{idx:02d}-{att['filename']}")
            _stage_file(target_dir / att_name, att)

    state = load_consumer_state(bucket, consumer) if consumer is not None else None
    snapshot_events = read_all_changes(bucket) if consumer is not None else []
    snapshot_max_seq = snapshot_events[-1]["seq"] if snapshot_events else (state["acked_seq"] if state else 0)

    receipts, unresolved = select_export_receipts(
        bucket,
        connector=connector,
        system=system,
        material_only=material_only,
    )
    for receipt in receipts:
        id_tag = receipt_upstream_key(receipt)[:12]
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
            _stage_file(primary_path, receipt["artifact"])
            if include_attachments and receipt["attachments"]:
                att_dir = item_dir / f"{primary_name}--{id_tag}.attachments"
                if att_dir in claimed_files:
                    att_dir = item_dir / f"{primary_name}--attdir-{id_tag}"
                claimed_dirs.add(att_dir)
                _stage_attachments(att_dir, receipt["attachments"])
            continue

        item_dir = (
            dest
            / _safe_segment(receipt["origin"]["system"])
            / f"{_safe_segment(receipt['origin']['upstream_id'])}--{id_tag}"
        )
        claimed_dirs.add(item_dir.parent)
        claimed_dirs.add(item_dir)
        primary = _select_primary_for_librarian(receipt)
        if primary is None and not _is_structured_record_receipt(receipt):
            primary = receipt["artifact"]
        if primary is not None:
            _stage_file(item_dir / primary["filename"], primary)
        if include_attachments:
            _stage_attachments(item_dir, receipt["attachments"])

    result: dict[str, Any] = {
        "inbox_dir": str(dest),
        "files_written": files_written,
        "skipped_unresolved_references": unresolved,
    }
    if consumer is not None and state is not None:
        tracked = dict(state.get("items") or {})
        for receipt in receipts:
            ukey = receipt_upstream_key(receipt)
            prev_entry = tracked.get(ukey) if isinstance(tracked.get(ukey), dict) else {}
            merged = dict(prev_entry)
            merged.update(
                {
                    "receipt_id": receipt["receipt_id"],
                    "upstream_version": receipt["origin"]["upstream_version"],
                }
            )
            tracked[ukey] = merged
        if snapshot_max_seq > state["acked_seq"]:
            state["acked_seq"] = snapshot_max_seq
        state["items"] = tracked
        save_consumer_state(bucket, consumer, state)
        result["consumer"] = consumer
        result["acked_seq"] = state["acked_seq"]
    return result


def _stage_single_ticket_bundle(
    bucket: CollectorBucket,
    receipt: dict[str, Any],
    dest: Path,
    *,
    previous_receipt_id: str | None = None,
) -> dict[str, Any]:
    rendition = next((r for r in receipt["renditions"] if r["role"] == "normalized-ticket"), None)
    if rendition is None:
        raise BucketError(f"Receipt {receipt['receipt_id']} has no normalized-ticket rendition")
    if not receipt_is_retained(receipt):
        raise BucketError(f"Receipt {receipt['receipt_id']} is a federated reference; resolve it before exporting")
    dest.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(dest, 0o700)
    ticket_path = dest / "ticket.json"
    receipt_out = dest / "collector-receipt.json"
    prev_out = dest / "previous-receipt.json"
    write_private_bytes(ticket_path, bucket.read_blob(rendition))
    write_private_bytes(receipt_out, canonical_json_bytes(receipt))
    out: dict[str, Any] = {
        "receipt_id": receipt["receipt_id"],
        "upstream_id": receipt["origin"]["upstream_id"],
        "ticket_json": str(ticket_path),
        "receipt_json": str(receipt_out),
    }
    if previous_receipt_id and previous_receipt_id != receipt["receipt_id"]:
        prev_receipt = bucket.get_receipt(previous_receipt_id)
        write_private_bytes(prev_out, canonical_json_bytes(prev_receipt))
        out["previous_receipt_id"] = previous_receipt_id
        out["previous_receipt_json"] = str(prev_out)
    elif prev_out.exists() or prev_out.is_symlink():
        if prev_out.is_symlink():
            raise BucketError(f"Refusing symlinked previous receipt path: {prev_out}")
        prev_out.unlink(missing_ok=True)
    return out


def _predecessor_from_history(history: list[dict[str, Any]], target_receipt_id: str) -> str | None:
    for hist in history:
        if hist.get("receipt_id") == target_receipt_id:
            return hist.get("previous_receipt_id")
    return None


def export_jira_ticket(
    bucket: CollectorBucket,
    receipt_id: str | None,
    out_dir: Path | str,
    *,
    material_only: bool = False,
    consumer: str | None = None,
    since_seq: int | None = None,
    enforce_private: bool = True,
) -> dict[str, Any]:
    """Export retained Jira normalized-ticket JSON and provenance receipt(s) for Engineer."""
    dest = _prepare_export_dir(out_dir, enforce_private=enforce_private)

    if receipt_id is not None:
        receipt = bucket.get_receipt(receipt_id)
        upstream_key = receipt_upstream_key(receipt)
        idx_path = bucket.upstream_index_dir / f"{upstream_key}.json"
        previous_receipt_id: str | None = None
        if idx_path.is_file():
            entry = json.loads(idx_path.read_text(encoding="utf-8"))
            history = list(entry.get("history") or ())
            previous_receipt_id = _predecessor_from_history(history, receipt["receipt_id"])
            if material_only:
                hist_cls: str | None = None
                for hist in history:
                    if hist.get("receipt_id") == receipt["receipt_id"]:
                        hist_cls = hist.get("classification")
                        break
                diff_info = normalize_diff_info(
                    receipt,
                    previous_receipt_id=previous_receipt_id,
                    diff={"classification": hist_cls} if hist_cls else None,
                )
                if not is_material_classification(diff_info["classification"]):
                    mat_id = entry.get("latest_material_receipt_id")
                    if mat_id and mat_id != receipt["receipt_id"]:
                        receipt = bucket.get_receipt(mat_id)
                        previous_receipt_id = _predecessor_from_history(history, receipt["receipt_id"])
        bundle = _stage_single_ticket_bundle(
            bucket,
            receipt,
            dest,
            previous_receipt_id=previous_receipt_id,
        )
        return bundle

    if consumer is None and since_seq is None:
        raise BucketError("Specify --receipt <id>, --consumer <name>, or --since-seq <n> for jira-ticket export")

    state = load_consumer_state(bucket, consumer) if consumer is not None else None
    tracked = dict(state.get("items") or {}) if state is not None else {}

    all_events = list_changes(
        bucket,
        since_seq=since_seq,
        consumer=consumer,
        material_only=False,
    )
    snapshot_max_seq = all_events[-1]["seq"] if all_events else (state["acked_seq"] if state else 0)
    events = (
        [ev for ev in all_events if is_material_classification(ev["classification"])]
        if material_only
        else all_events
    )

    latest_event_by_key: dict[str, dict[str, Any]] = {}
    for ev in events:
        latest_event_by_key[ev["upstream_key"]] = ev

    exported_bundles: list[dict[str, Any]] = []
    unresolved = 0
    for ukey, ev in latest_event_by_key.items():
        candidate = bucket.get_receipt(ev["receipt_id"])
        if not any(r["role"] == "normalized-ticket" for r in candidate["renditions"]):
            continue
        if not receipt_is_retained(candidate):
            unresolved += 1
            continue
        prev_tracked = tracked.get(ukey) if isinstance(tracked.get(ukey), dict) else None
        prev_receipt_id = (
            prev_tracked.get("receipt_id")
            if prev_tracked and prev_tracked.get("receipt_id")
            else ev.get("previous_receipt_id")
        )
        if prev_receipt_id == candidate["receipt_id"]:
            continue
        id_tag = ukey[:12]
        item_dir = dest / f"{_safe_segment(candidate['origin']['upstream_id'])}--{id_tag}"
        bundle = _stage_single_ticket_bundle(
            bucket,
            candidate,
            item_dir,
            previous_receipt_id=prev_receipt_id,
        )
        exported_bundles.append(bundle)
        merged_tracked = dict(prev_tracked or {})
        merged_tracked.update(
            {
                "receipt_id": candidate["receipt_id"],
                "upstream_version": candidate["origin"]["upstream_version"],
            }
        )
        tracked[ukey] = merged_tracked

    if consumer is not None and state is not None:
        if snapshot_max_seq > state["acked_seq"]:
            state["acked_seq"] = snapshot_max_seq
        state["items"] = tracked
        save_consumer_state(bucket, consumer, state)

    result: dict[str, Any] = {
        "tickets_dir": str(dest),
        "exported_tickets": len(exported_bundles),
        "skipped_unresolved_references": unresolved,
        "tickets": exported_bundles,
    }
    if consumer is not None and state is not None:
        result["consumer"] = consumer
        result["acked_seq"] = state["acked_seq"]
    return result
