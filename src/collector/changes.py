"""Append-only change feed (index/changes.jsonl) and per-consumer cursors (state/consumers/<name>.json)."""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any

from collector.bucket import (
    BucketError,
    assert_safe_storage_path,
    canonical_json_bytes,
    receipt_upstream_key,
    utc_now_iso,
    write_private_bytes,
)
from collector.constants import (
    CHANGE_SCHEMA,
    CONSUMER_SCHEMA,
    DIFF_CLASSIFICATIONS,
    MATERIAL_CLASSIFICATIONS,
    RECEIPT_ID_RE,
    SAFE_NAME_RE,
    UTC_ISO_RE,
)

if TYPE_CHECKING:
    from collector.bucket import CollectorBucket


def _clean_string_list(raw: Any, *, field_name: str) -> list[str]:
    if raw is None:
        return []
    if not isinstance(raw, (list, tuple)):
        raise BucketError(f"{field_name} must be a list of strings")
    result: list[str] = []
    for item in raw:
        if not isinstance(item, str) or not (1 <= len(item.strip()) <= 200):
            raise BucketError(f"Invalid entry in {field_name}: {item!r}")
        cleaned = item.strip()
        if cleaned not in result:
            result.append(cleaned)
    return result


def normalize_diff_info(
    receipt: Mapping[str, Any],
    *,
    previous_receipt_id: str | None,
    diff: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Extract or synthesize normalized diff materiality metadata for a receipt transition.

    When explicit diff metadata or `classification` is absent (for example before
    source-aware diffing merges), transitions without a prior receipt default to
    `initial` and updates to an existing item default to `material`.
    """
    raw_diff: Mapping[str, Any] | None = diff
    if raw_diff is None:
        metadata = receipt.get("metadata")
        if isinstance(metadata, Mapping) and isinstance(metadata.get("diff"), Mapping):
            raw_diff = metadata["diff"]
        elif isinstance(metadata, Mapping) and "classification" in metadata:
            raw_diff = metadata

    classification: str | None = None
    changed_fields: list[str] = []
    changed_sections: list[str] = []
    if raw_diff is not None:
        raw_cls = raw_diff.get("classification")
        if raw_cls is not None:
            if not isinstance(raw_cls, str) or raw_cls not in DIFF_CLASSIFICATIONS:
                raise BucketError(f"Unsupported diff classification: {raw_cls!r}")
            classification = raw_cls
        changed_fields = _clean_string_list(raw_diff.get("changed_fields"), field_name="changed_fields")
        changed_sections = _clean_string_list(raw_diff.get("changed_sections"), field_name="changed_sections")

    if classification is None:
        classification = "initial" if previous_receipt_id is None else "material"

    return {
        "classification": classification,
        "changed_fields": changed_fields,
        "changed_sections": changed_sections,
    }


def is_material_classification(classification: str | None) -> bool:
    if classification is None:
        return True
    return classification in MATERIAL_CLASSIFICATIONS


def validate_change_event(event: Mapping[str, Any]) -> dict[str, Any]:
    required = {
        "schema",
        "seq",
        "observed_at",
        "upstream_key",
        "origin",
        "previous_receipt_id",
        "receipt_id",
        "upstream_version",
        "classification",
        "changed_fields",
        "changed_sections",
    }
    if not isinstance(event, Mapping) or set(event.keys()) != required:
        bad_keys = sorted(event.keys()) if isinstance(event, Mapping) else event
        raise BucketError(f"Invalid change event keys: {bad_keys!r}")
    if event["schema"] != CHANGE_SCHEMA:
        raise BucketError(f"Unsupported change event schema: {event['schema']!r}")
    if type(event["seq"]) is not int or event["seq"] < 1:
        raise BucketError(f"Invalid change event seq: {event['seq']!r}")
    if not isinstance(event["observed_at"], str) or not UTC_ISO_RE.fullmatch(event["observed_at"]):
        raise BucketError(f"Invalid change event observed_at: {event['observed_at']!r}")
    if not isinstance(event["upstream_key"], str) or len(event["upstream_key"]) != 24:
        raise BucketError(f"Invalid change event upstream_key: {event['upstream_key']!r}")
    if event["previous_receipt_id"] is not None and (
        not isinstance(event["previous_receipt_id"], str) or not RECEIPT_ID_RE.fullmatch(event["previous_receipt_id"])
    ):
        raise BucketError(f"Invalid previous_receipt_id: {event['previous_receipt_id']!r}")
    if not isinstance(event["receipt_id"], str) or not RECEIPT_ID_RE.fullmatch(event["receipt_id"]):
        raise BucketError(f"Invalid receipt_id: {event['receipt_id']!r}")
    if event["classification"] not in DIFF_CLASSIFICATIONS:
        raise BucketError(f"Invalid change classification: {event['classification']!r}")
    _clean_string_list(event["changed_fields"], field_name="changed_fields")
    _clean_string_list(event["changed_sections"], field_name="changed_sections")
    return dict(event)


def read_all_changes(bucket: CollectorBucket) -> list[dict[str, Any]]:
    assert_safe_storage_path(bucket.root)
    changes_path = assert_safe_storage_path(bucket.changes_path)
    if not changes_path.exists():
        return []
    if changes_path.is_symlink() or not changes_path.is_file():
        raise BucketError(f"Refusing non-regular changes feed path: {changes_path}")
    events: list[dict[str, Any]] = []
    expected_seq = 1
    for line_no, raw_line in enumerate(changes_path.read_text(encoding="utf-8").splitlines(), start=1):
        stripped = raw_line.strip()
        if not stripped:
            continue
        try:
            parsed = json.loads(stripped)
        except json.JSONDecodeError as exc:
            raise BucketError(f"Corrupt JSON in {changes_path} at line {line_no}: {exc}") from exc
        validated = validate_change_event(parsed)
        if validated["seq"] != expected_seq:
            raise BucketError(
                f"Non-monotonic seq in {changes_path} at line {line_no}: "
                f"expected {expected_seq}, got {validated['seq']}"
            )
        events.append(validated)
        expected_seq += 1
    return events


def append_change_event(
    bucket: CollectorBucket,
    *,
    receipt: Mapping[str, Any],
    previous_receipt_id: str | None,
    diff_info: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Append a monotonic collector.change/v1 event to index/changes.jsonl under the bucket lock."""
    with bucket.lock():
        existing_events = read_all_changes(bucket)
        next_seq = (existing_events[-1]["seq"] + 1) if existing_events else 1
        norm_diff = normalize_diff_info(receipt, previous_receipt_id=previous_receipt_id, diff=diff_info)
        origin = receipt["origin"]
        event = validate_change_event(
            {
                "schema": CHANGE_SCHEMA,
                "seq": next_seq,
                "observed_at": receipt["observed_at"],
                "upstream_key": receipt_upstream_key(receipt),
                "origin": {
                    "connector": origin["connector"],
                    "kind": origin["kind"],
                    "system": origin["system"],
                    "instance": origin["instance"],
                    "upstream_id": origin["upstream_id"],
                    "locator": origin["locator"],
                },
                "previous_receipt_id": previous_receipt_id,
                "receipt_id": receipt["receipt_id"],
                "upstream_version": origin["upstream_version"],
                "classification": norm_diff["classification"],
                "changed_fields": norm_diff["changed_fields"],
                "changed_sections": norm_diff["changed_sections"],
            }
        )
        line_bytes = (json.dumps(event, sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n").encode(
            "utf-8"
        )
        changes_path = assert_safe_storage_path(bucket.changes_path)
        changes_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(changes_path.parent, 0o700)
        if changes_path.is_symlink():
            raise BucketError(f"Refusing symlinked changes feed path: {changes_path}")
        if not changes_path.exists():
            write_private_bytes(changes_path, line_bytes)
        else:
            flags = os.O_WRONLY | os.O_APPEND | getattr(os, "O_NOFOLLOW", 0)
            fd = os.open(changes_path, flags, 0o600)
            try:
                os.fchmod(fd, 0o600)
                with os.fdopen(fd, "ab") as handle:
                    handle.write(line_bytes)
                    handle.flush()
                    os.fsync(handle.fileno())
            except OSError as exc:
                raise BucketError(f"Failed appending to {changes_path}: {exc}") from exc
        return event


def validate_consumer_name(consumer: str) -> str:
    if not isinstance(consumer, str) or not SAFE_NAME_RE.fullmatch(consumer):
        raise BucketError(f"Invalid consumer name: {consumer!r}")
    return consumer


def _consumer_state_path(bucket: CollectorBucket, consumer: str) -> Path:
    safe_name = validate_consumer_name(consumer)
    assert_safe_storage_path(bucket.root)
    return assert_safe_storage_path(bucket.consumers_dir / f"{safe_name}.json")


def load_consumer_state(bucket: CollectorBucket, consumer: str) -> dict[str, Any]:
    safe_name = validate_consumer_name(consumer)
    path = _consumer_state_path(bucket, safe_name)
    if not path.exists():
        return {
            "schema": CONSUMER_SCHEMA,
            "consumer": safe_name,
            "acked_seq": 0,
            "updated_at": None,
            "items": {},
        }
    if path.is_symlink() or not path.is_file():
        raise BucketError(f"Refusing non-regular consumer state file: {path}")
    try:
        loaded = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise BucketError(f"Corrupt consumer state file {path}: {exc}") from exc
    if not isinstance(loaded, dict) or loaded.get("schema") != CONSUMER_SCHEMA:
        bad_schema = loaded.get("schema") if isinstance(loaded, dict) else loaded
        raise BucketError(f"Unsupported consumer state schema in {path}: {bad_schema!r}")
    if loaded.get("consumer") != safe_name:
        raise BucketError(f"Consumer name mismatch in {path}: {loaded.get('consumer')!r} != {safe_name!r}")
    acked_seq = loaded.get("acked_seq", 0)
    if type(acked_seq) is not int or acked_seq < 0:
        raise BucketError(f"Invalid acked_seq in {path}: {acked_seq!r}")
    items = loaded.get("items")
    if not isinstance(items, dict):
        raise BucketError(f"Invalid items map in {path}")
    return {
        "schema": CONSUMER_SCHEMA,
        "consumer": safe_name,
        "acked_seq": acked_seq,
        "updated_at": loaded.get("updated_at"),
        "items": dict(items),
    }


def save_consumer_state(bucket: CollectorBucket, consumer: str, state: Mapping[str, Any]) -> Path:
    safe_name = validate_consumer_name(consumer)
    bucket.initialize()
    path = _consumer_state_path(bucket, safe_name)
    acked_seq = state.get("acked_seq", 0)
    if type(acked_seq) is not int or acked_seq < 0:
        raise BucketError(f"Invalid acked_seq: {acked_seq!r}")
    items = state.get("items", {})
    if not isinstance(items, Mapping):
        raise BucketError("Consumer state items must be a mapping")
    payload = {
        "schema": CONSUMER_SCHEMA,
        "consumer": safe_name,
        "acked_seq": acked_seq,
        "updated_at": state.get("updated_at") or utc_now_iso(),
        "items": dict(items),
    }
    write_private_bytes(path, canonical_json_bytes(payload))
    return path


def ack_consumer(bucket: CollectorBucket, consumer: str, seq: int) -> dict[str, Any]:
    safe_name = validate_consumer_name(consumer)
    if type(seq) is not int or seq < 0:
        raise BucketError(f"Invalid sequence number for ack: {seq!r}")
    events = read_all_changes(bucket)
    max_seq = events[-1]["seq"] if events else 0
    if seq > max_seq:
        raise BucketError(f"Cannot ack seq {seq}: highest recorded change seq is {max_seq}")
    state = load_consumer_state(bucket, safe_name)
    if seq > state["acked_seq"]:
        state["acked_seq"] = seq
    state["updated_at"] = utc_now_iso()
    save_consumer_state(bucket, safe_name, state)
    return {
        "consumer": safe_name,
        "acked_seq": state["acked_seq"],
        "max_seq": max_seq,
        "updated_at": state["updated_at"],
    }


def list_changes(
    bucket: CollectorBucket,
    *,
    since_seq: int | None = None,
    consumer: str | None = None,
    material_only: bool = False,
    connector: str | None = None,
    system: str | None = None,
) -> list[dict[str, Any]]:
    if since_seq is not None and (type(since_seq) is not int or since_seq < 0):
        raise BucketError(f"since_seq must be a non-negative integer, got {since_seq!r}")
    floor_seq = since_seq if since_seq is not None else 0
    if consumer is not None:
        state = load_consumer_state(bucket, consumer)
        if since_seq is None:
            floor_seq = state["acked_seq"]
    events = read_all_changes(bucket)
    filtered: list[dict[str, Any]] = []
    for event in events:
        if event["seq"] <= floor_seq:
            continue
        if material_only and not is_material_classification(event["classification"]):
            continue
        if connector is not None and event["origin"]["connector"] != connector:
            continue
        if system is not None and event["origin"]["system"] != system:
            continue
        filtered.append(event)
    return filtered


def resolve_upstream_receipts(
    bucket: CollectorBucket,
    *,
    connector: str | None = None,
    system: str | None = None,
    material_only: bool = False,
) -> list[dict[str, Any]]:
    """Return the active receipt per upstream item, using latest_material_receipt_id when material_only=True."""
    assert_safe_storage_path(bucket.root)
    if not bucket.upstream_index_dir.exists():
        return []
    assert_safe_storage_path(bucket.upstream_index_dir)
    receipts: list[dict[str, Any]] = []
    for idx_file in sorted(bucket.upstream_index_dir.glob("*.json")):
        assert_safe_storage_path(idx_file)
        entry = json.loads(idx_file.read_text(encoding="utf-8"))
        origin = entry.get("origin") or {}
        if connector is not None and origin.get("connector") != connector:
            continue
        if system is not None and origin.get("system") != system:
            continue
        target_id: str | None = None
        if material_only:
            target_id = entry.get("latest_material_receipt_id")
            if not target_id:
                for hist in reversed(entry.get("history") or []):
                    if is_material_classification(hist.get("classification")):
                        target_id = hist.get("receipt_id")
                        break
        if not target_id:
            target_id = entry.get("latest_receipt_id")
        if target_id:
            receipts.append(bucket.get_receipt(target_id))
    return sorted(receipts, key=lambda r: (r["observed_at"], r["receipt_id"]))
