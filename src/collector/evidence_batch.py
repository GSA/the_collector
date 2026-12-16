"""Profile-scoped, replayable structured evidence batches (collector.batch/v1) for Silver intake.

A batch stages a bounded `[from_seq, to_seq]` window of `index/changes.jsonl` as one `batch.json` manifest plus
content-addressed blobs. Unlike the prose exports it carries every revision (no materiality filter), because a
status, component, or CI relationship change is material to structured work-item and CMDB tables.

Staging never advances a consumer cursor or rewrites receipts (the bucket only assigns its stable collector_id on
first use): the consumer acknowledges with
`collector changes ack` only after durable intake. Every check runs before the output directory changes.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from collector.bucket import (
    BucketError,
    CollectorBucket,
    assert_safe_storage_path,
    blob_is_retained,
    canonical_json_bytes,
    read_regular_file_bytes,
    receipt_upstream_key,
    write_private_bytes,
)
from collector.changes import load_consumer_state, read_all_changes, validate_consumer_name
from collector.constants import APP_SLUG, BATCH_MANIFEST_FILENAME, BATCH_SCHEMA, SOURCE_SCOPE_RANK
from collector.cursors import normalize_watermark_iso
from collector.export import _prepare_export_dir
from collector.instance import HandlingFloor, ProfileConfig

BATCH_BLOBS_DIRNAME = "blobs"
_ISO_TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}")


class BatchError(BucketError):
    """Raised when a batch cannot be staged safely (fails closed; nothing is written)."""


def upstream_effective_at(origin: Mapping[str, Any], upstream_version: str | None) -> str | None:
    """Return the upstream's own modification time when `upstream_version` carries one, else None.

    ServiceNow versions are `<sys_mod_count>@<UTC ISO-8601>`; Jira versions are the issue `updated` timestamp.
    Other connectors (and versions that are plain counters) have no upstream clock, so this never guesses.
    """
    if not upstream_version:
        return None
    connector = origin["connector"]
    candidate: str | None = None
    if connector == "servicenow" and "@" in upstream_version:
        candidate = upstream_version.split("@", 1)[1]
    elif connector == "jira":
        candidate = upstream_version
    if candidate is None or not _ISO_TS_RE.match(candidate):
        return None
    return normalize_watermark_iso(candidate)


def floor_violations(floor: HandlingFloor, handling: Mapping[str, Any], *, owner: str = "profile") -> list[str]:
    """Return why `handling` is stronger than `floor` (empty when within it). `owner` names the floor in messages."""
    problems: list[str] = []
    if SOURCE_SCOPE_RANK[handling["source_scope"]] > SOURCE_SCOPE_RANK[floor.source_scope]:
        problems.append(
            f"source_scope {handling['source_scope']!r} is stronger than the {owner}'s declared {floor.source_scope!r}"
        )
    if handling["cui"] and not floor.cui:
        problems.append(f"CUI handling is stronger than the {owner}'s non-CUI declaration")
    extra = sorted(set(handling["markings"]) - set(floor.markings))
    if extra:
        problems.append(f"markings not covered by the {owner} floor: {', '.join(extra)}")
    return problems


def _assert_within_floor(floor: HandlingFloor, handling: Mapping[str, Any], *, receipt_id: str) -> None:
    problems = floor_violations(floor, handling)
    if problems:
        raise BatchError(f"{receipt_id}: {problems[0]}")


def assert_bucket_matches_profile(bucket: CollectorBucket, profile: ProfileConfig) -> None:
    if bucket.root != profile.bucket_dir:
        raise BatchError(f"Bucket {bucket.root} does not belong to profile {profile.name!r} ({profile.bucket_dir})")
    published = bucket.published_manifest_path
    if published.is_file():
        try:
            doc = json.loads(read_regular_file_bytes(published).decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise BatchError(f"Unreadable published manifest {published}: {exc}") from exc
        if doc.get("profile") != profile.name:
            raise BatchError(
                f"Bucket manifest belongs to profile {doc.get('profile')!r}, not requested profile {profile.name!r}"
            )


def _assert_event_matches_receipt(event: Mapping[str, Any], receipt: Mapping[str, Any]) -> None:
    origin = receipt["origin"]
    projected = {key: origin[key] for key in event["origin"]}
    if (
        receipt["receipt_id"] != event["receipt_id"]
        or receipt_upstream_key(receipt) != event["upstream_key"]
        or receipt["observed_at"] != event["observed_at"]
        or origin["upstream_version"] != event["upstream_version"]
        or projected != event["origin"]
    ):
        raise BatchError(f"Change event seq {event['seq']} does not match receipt {event['receipt_id']}")


def _assert_destination_outside_bucket(dest: Path, bucket: CollectorBucket) -> None:
    root = bucket.root
    if dest == root or root in dest.parents or dest in root.parents:
        raise BatchError(f"Batch destination {dest} must not overlap the bucket {root}")


def _file_entry(role: str, ref: Mapping[str, Any], extra: Mapping[str, Any] | None = None) -> dict[str, Any]:
    retained = blob_is_retained(ref)
    entry: dict[str, Any] = {
        "role": role,
        "filename": ref["filename"],
        "mime": ref["mime"],
        "sha256": ref["sha256"],
        "byte_length": ref["byte_length"],
        "retained": retained,
        "path": ref["blob_path"] if retained else None,
    }
    if extra:
        entry.update(extra)
    return entry


def _receipt_files(receipt: Mapping[str, Any]) -> tuple[list[dict[str, Any]], list[Mapping[str, Any]]]:
    """Return (manifest file entries, retained blob refs to stage) for one receipt, in stable order."""
    refs: list[tuple[str, Mapping[str, Any], dict[str, Any]]] = [("artifact", receipt["artifact"], {})]
    refs.extend((f"rendition:{r['role']}", r, {}) for r in receipt["renditions"])
    refs.extend(("attachment", a, {"attachment_id": a["attachment_id"]}) for a in receipt["attachments"])
    entries = [_file_entry(role, ref, extra) for role, ref, extra in refs]
    return entries, [ref for _, ref, _ in refs if blob_is_retained(ref)]


def _resolve_window(
    bucket: CollectorBucket,
    consumer: str,
    from_seq: int | None,
    to_seq: int | None,
    max_seq: int,
) -> tuple[int, int]:
    for name, val in (("from_seq", from_seq), ("to_seq", to_seq)):
        if val is not None and (type(val) is not int or val < 1):
            raise BatchError(f"{name} must be a positive integer, got {val!r}")
    start = from_seq if from_seq is not None else load_consumer_state(bucket, consumer)["acked_seq"] + 1
    end = to_seq if to_seq is not None else max_seq
    if end > max_seq:
        raise BatchError(f"to_seq {end} is beyond the highest recorded change seq {max_seq}")
    if from_seq is not None and start > max_seq:
        raise BatchError(f"from_seq {start} is beyond the highest recorded change seq {max_seq}")
    if from_seq is not None and to_seq is not None and start > end:
        raise BatchError(f"from_seq {start} is greater than to_seq {end}")
    return start, end


def _prune_unreferenced_blobs(blobs_root: Path, keep: set[str]) -> int:
    removed = 0
    if not blobs_root.is_dir() or blobs_root.is_symlink():
        return 0
    for path in sorted(blobs_root.rglob("*")):
        if path.is_symlink() or not path.is_file():
            continue
        if path.relative_to(blobs_root.parent).as_posix() not in keep:
            path.unlink()
            removed += 1
    return removed


def export_evidence_batch(
    bucket: CollectorBucket,
    out_dir: Path | str,
    *,
    profile: ProfileConfig,
    consumer: str,
    from_seq: int | None = None,
    to_seq: int | None = None,
    connector: str | None = None,
    system: str | None = None,
    enforce_private: bool = True,
) -> dict[str, Any]:
    """Stage a deterministic `collector.batch/v1` manifest and its blobs for one profile and consumer.

    The window defaults to `[acked_seq + 1, latest seq]` for `consumer`. Re-staging the same window yields a
    byte-identical manifest. Consumer state is only read, never written. The whole stage runs under the bucket
    lock, so concurrent stagings to one destination cannot prune each other's blobs.
    """
    with bucket.lock():
        return _export_evidence_batch_locked(
            bucket,
            out_dir,
            profile=profile,
            consumer=consumer,
            from_seq=from_seq,
            to_seq=to_seq,
            connector=connector,
            system=system,
            enforce_private=enforce_private,
        )


def _export_evidence_batch_locked(
    bucket: CollectorBucket,
    out_dir: Path | str,
    *,
    profile: ProfileConfig,
    consumer: str,
    from_seq: int | None = None,
    to_seq: int | None = None,
    connector: str | None = None,
    system: str | None = None,
    enforce_private: bool = True,
) -> dict[str, Any]:
    consumer = validate_consumer_name(consumer)
    assert_bucket_matches_profile(bucket, profile)
    dest_path = assert_safe_storage_path(out_dir)
    if dest_path != profile.outbox_dir and profile.outbox_dir not in dest_path.parents:
        raise BatchError(f"Batch destination {dest_path} must reside inside profile outbox_dir ({profile.outbox_dir})")
    _assert_destination_outside_bucket(dest_path, bucket)

    # Snapshot the feed once so events arriving mid-run stay pending for the next batch.
    events = read_all_changes(bucket)
    max_seq = events[-1]["seq"] if events else 0
    start, end = _resolve_window(bucket, consumer, from_seq, to_seq, max_seq)
    if start > end:
        return {
            "staged": False,
            "profile": profile.name,
            "consumer": consumer,
            "from_seq": start,
            "to_seq": end,
            "events": 0,
        }
    window = [ev for ev in events if start <= ev["seq"] <= end]

    manifest_events: list[dict[str, Any]] = []
    refs_to_verify: dict[tuple[str, int], Mapping[str, Any]] = {}
    to_stage: dict[str, Mapping[str, Any]] = {}
    batch_complete = True
    for ev in window:
        if connector is not None and ev["origin"]["connector"] != connector:
            continue
        if system is not None and ev["origin"]["system"] != system:
            continue
        receipt = bucket.get_receipt(ev["receipt_id"])
        _assert_event_matches_receipt(ev, receipt)
        _assert_within_floor(profile.handling, receipt["handling"], receipt_id=receipt["receipt_id"])
        files, refs = _receipt_files(receipt)
        for ref in refs:
            refs_to_verify[(ref["sha256"], ref["byte_length"])] = ref
            to_stage.setdefault(ref["sha256"], ref)
        if receipt["scan_completeness"] != "complete":
            batch_complete = False
        manifest_events.append(
            {
                "seq": ev["seq"],
                "observed_at": ev["observed_at"],
                "upstream_effective_at": upstream_effective_at(
                    receipt["origin"], receipt["origin"]["upstream_version"]
                ),
                "upstream_key": ev["upstream_key"],
                "origin": dict(ev["origin"]),
                "upstream_version": ev["upstream_version"],
                "receipt_id": ev["receipt_id"],
                "correction_of": ev["previous_receipt_id"],
                "classification": ev["classification"],
                "changed_fields": list(ev["changed_fields"]),
                "changed_sections": list(ev["changed_sections"]),
                "scan_completeness": receipt["scan_completeness"],
                "handling": dict(receipt["handling"]),
                "files": files,
            }
        )

    # Verify every retained blob (existence, length, SHA-256) before the output directory changes.
    blob_bytes_total = 0
    for ref in refs_to_verify.values():
        bucket.read_blob(dict(ref))
    for ref in to_stage.values():
        blob_bytes_total += ref["byte_length"]

    body: dict[str, Any] = {
        "schema": BATCH_SCHEMA,
        "producer": {"product": APP_SLUG, "collector_id": bucket.collector_id()},
        "profile": profile.name,
        "audience": profile.audience,
        "consumer": consumer,
        "handling_floor": profile.handling.to_dict(),
        "window": {"from_seq": start, "to_seq": end},
        "scan_completeness": "complete" if batch_complete else "partial",
        "events": manifest_events,
    }
    batch_id = "batch-" + hashlib.sha256(canonical_json_bytes(body)).hexdigest()[:24]
    manifest = {"batch_id": batch_id, **body}

    dest = _prepare_export_dir(out_dir, enforce_private=enforce_private)
    keep: set[str] = set()
    for ref in to_stage.values():
        rel = ref["blob_path"]
        keep.add(rel)
        target = assert_safe_storage_path(dest / rel)
        if target.is_file() and not target.is_symlink():
            if hashlib.sha256(target.read_bytes()).hexdigest() == ref["sha256"]:
                continue
        write_private_bytes(target, bucket.read_blob(dict(ref)))
    # Manifest last: a reader that sees batch.json always finds its blobs.
    write_private_bytes(dest / BATCH_MANIFEST_FILENAME, canonical_json_bytes(manifest))
    pruned = _prune_unreferenced_blobs(dest / BATCH_BLOBS_DIRNAME, keep)

    return {
        "staged": True,
        "batch_dir": str(dest),
        "batch_id": batch_id,
        "profile": profile.name,
        "consumer": consumer,
        "from_seq": start,
        "to_seq": end,
        "events": len(manifest_events),
        "blobs": len(to_stage),
        "blob_bytes": blob_bytes_total,
        "pruned_blobs": pruned,
        "scan_completeness": manifest["scan_completeness"],
    }
