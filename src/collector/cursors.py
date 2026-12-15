"""Per-source watch cursors, clock-skew watermarks, and lightweight upstream version preflight."""

from __future__ import annotations

import datetime as dt
import email.utils
import json
import os
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from collector.bucket import (
    BucketError,
    CollectorBucket,
    StoredReceipt,
    assert_safe_storage_path,
    canonical_json_bytes,
    compute_upstream_key,
    ensure_private_directory,
    read_regular_file_bytes,
    utc_now_iso,
    write_private_bytes,
)
from collector.constants import (
    CURSOR_SCHEMA,
    CURSOR_STATE_FILENAME,
    DEFAULT_OVERLAP_SECONDS,
    SOURCE_SCOPE_RANK,
)


class CursorError(BucketError):
    """Raised when cursor state files or watermark invariants are invalid."""


@dataclass(frozen=True)
class ScopeCursor:
    profile: str
    connector: str
    scope_key: str
    watermark_updated_at: str | None = None
    last_run_at: str | None = None
    overlap_seconds: int = DEFAULT_OVERLAP_SECONDS
    page_cursor: str | None = None
    history_id: str | None = None
    page_token: str | None = None
    seen_ids: list[str] = field(default_factory=list)
    last_batch_size: int = 0
    last_created_count: int = 0
    last_skipped_count: int = 0
    status: str = "ok"
    metadata: dict[str, Any] = field(default_factory=dict)

    @property
    def composite_key(self) -> str:
        return f"{self.profile}:{self.connector}:{self.scope_key}"

    def to_dict(self) -> dict[str, Any]:
        return {
            "profile": self.profile,
            "connector": self.connector,
            "scope_key": self.scope_key,
            "watermark_updated_at": self.watermark_updated_at,
            "last_run_at": self.last_run_at,
            "overlap_seconds": self.overlap_seconds,
            "page_cursor": self.page_cursor,
            "history_id": self.history_id,
            "page_token": self.page_token,
            "seen_ids": list(self.seen_ids),
            "last_batch_size": self.last_batch_size,
            "last_created_count": self.last_created_count,
            "last_skipped_count": self.last_skipped_count,
            "status": self.status,
            "metadata": dict(self.metadata),
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> ScopeCursor:
        return cls(
            profile=str(payload["profile"]),
            connector=str(payload["connector"]),
            scope_key=str(payload["scope_key"]),
            watermark_updated_at=payload.get("watermark_updated_at"),
            last_run_at=payload.get("last_run_at"),
            overlap_seconds=int(payload.get("overlap_seconds", DEFAULT_OVERLAP_SECONDS)),
            page_cursor=payload.get("page_cursor"),
            history_id=payload.get("history_id"),
            page_token=payload.get("page_token"),
            seen_ids=[str(x) for x in (payload.get("seen_ids") or [])],
            last_batch_size=int(payload.get("last_batch_size", 0)),
            last_created_count=int(payload.get("last_created_count", 0)),
            last_skipped_count=int(payload.get("last_skipped_count", 0)),
            status=str(payload.get("status") or "ok"),
            metadata=dict(payload.get("metadata") or {}),
        )


def parse_upstream_timestamp(value: str | int | float | dt.datetime | None) -> dt.datetime | None:
    """Parse ISO-8601, epoch seconds/milliseconds, RFC 2822, or date-only values into UTC datetime."""
    if value is None:
        return None
    if isinstance(value, dt.datetime):
        dt_val = value if value.tzinfo is not None else value.replace(tzinfo=dt.UTC)
        return dt_val.astimezone(dt.UTC).replace(microsecond=0)
    if isinstance(value, (int, float)):
        num = float(value)
        if num < 1e8:
            return None
        if num >= 1e11:
            num /= 1000.0
        return dt.datetime.fromtimestamp(num, tz=dt.UTC).replace(microsecond=0)

    raw = str(value).strip()
    if not raw:
        return None
    if raw.isdigit():
        num = float(raw)
        if num < 1e8:
            return None
        if num >= 1e11:
            num /= 1000.0
        return dt.datetime.fromtimestamp(num, tz=dt.UTC).replace(microsecond=0)

    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", raw):
        try:
            d = dt.date.fromisoformat(raw)
            return dt.datetime(d.year, d.month, d.day, tzinfo=dt.UTC)
        except ValueError:
            return None

    iso_candidate = re.sub(r"([+-]\d{2})(\d{2})$", r"\1:\2", raw)
    try:
        parsed = dt.datetime.fromisoformat(iso_candidate)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=dt.UTC)
        return parsed.astimezone(dt.UTC).replace(microsecond=0)
    except ValueError:
        pass

    try:
        parsed_rfc = email.utils.parsedate_to_datetime(raw)
        if parsed_rfc.tzinfo is None:
            parsed_rfc = parsed_rfc.replace(tzinfo=dt.UTC)
        return parsed_rfc.astimezone(dt.UTC).replace(microsecond=0)
    except (TypeError, ValueError):
        return None


def normalize_watermark_iso(value: str | int | float | dt.datetime | None) -> str | None:
    """Normalize a timestamp value to canonical UTC ISO-8601 (YYYY-MM-DDTHH:MM:SSZ)."""
    parsed = parse_upstream_timestamp(value)
    if parsed is None:
        return None
    return parsed.strftime("%Y-%m-%dT%H:%M:%SZ")


def compute_effective_watermark(
    watermark_iso: str | int | float | dt.datetime | None,
    *,
    overlap_seconds: int = DEFAULT_OVERLAP_SECONDS,
) -> str | None:
    """Subtract the clock-skew safety overlap window from a watermark timestamp."""
    parsed = parse_upstream_timestamp(watermark_iso)
    if parsed is None:
        return None
    effective = parsed - dt.timedelta(seconds=max(0, int(overlap_seconds)))
    return effective.strftime("%Y-%m-%dT%H:%M:%SZ")


def format_atlassian_watermark(
    watermark_iso: str | int | float | dt.datetime | None,
    *,
    overlap_seconds: int = DEFAULT_OVERLAP_SECONDS,
) -> str | None:
    """Format an overlap-adjusted watermark as 'YYYY-MM-DD HH:MM' UTC for Jira JQL / Confluence CQL."""
    effective_iso = compute_effective_watermark(watermark_iso, overlap_seconds=overlap_seconds)
    if effective_iso is None:
        return None
    parsed = parse_upstream_timestamp(effective_iso)
    return parsed.strftime("%Y-%m-%d %H:%M") if parsed is not None else None


def format_drive_watermark(
    watermark_iso: str | int | float | dt.datetime | None,
    *,
    overlap_seconds: int = DEFAULT_OVERLAP_SECONDS,
) -> str | None:
    """Format an overlap-adjusted watermark as RFC 3339 UTC for Google Drive modifiedTime queries."""
    return compute_effective_watermark(watermark_iso, overlap_seconds=overlap_seconds)


def format_servicenow_watermark(
    watermark_iso: str | int | float | dt.datetime | None,
    *,
    overlap_seconds: int = DEFAULT_OVERLAP_SECONDS,
) -> str | None:
    """Format an overlap-adjusted watermark as ServiceNow's internal UTC 'YYYY-MM-DD HH:MM:SS' form."""
    effective_iso = compute_effective_watermark(watermark_iso, overlap_seconds=overlap_seconds)
    if effective_iso is None:
        return None
    parsed = parse_upstream_timestamp(effective_iso)
    return parsed.strftime("%Y-%m-%d %H:%M:%S") if parsed is not None else None


def _split_order_by(query: str) -> tuple[str, str | None]:
    """Split a JQL/CQL query on the outermost unquoted ORDER BY clause."""
    s = query.strip()
    in_quote: str | None = None
    escaped = False
    paren_depth = 0
    order_re = re.compile(r"^ORDER\s+BY\b", flags=re.IGNORECASE)
    i = 0
    while i < len(s):
        ch = s[i]
        if in_quote is not None:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == in_quote:
                in_quote = None
            i += 1
            continue
        if ch in ("'", '"'):
            in_quote = ch
            i += 1
            continue
        if ch == "(":
            paren_depth += 1
            i += 1
            continue
        if ch == ")":
            paren_depth = max(0, paren_depth - 1)
            i += 1
            continue
        if paren_depth == 0 and (i == 0 or not (s[i - 1].isalnum() or s[i - 1] == "_")):
            m = order_re.match(s[i:])
            if m:
                filter_clause = s[:i].strip()
                order_clause = s[i + m.end() :].strip() or None
                return filter_clause, order_clause
        i += 1
    return s, None


def build_incremental_jql(
    base_jql: str,
    watermark_iso: str | int | float | dt.datetime | None,
    *,
    overlap_seconds: int = DEFAULT_OVERLAP_SECONDS,
) -> str:
    """Build an incremental Jira JQL query with clock-skew overlap and ascending update order."""
    filter_clause, _ = _split_order_by(base_jql)
    effective_wm = format_atlassian_watermark(watermark_iso, overlap_seconds=overlap_seconds)
    if effective_wm:
        if filter_clause:
            filter_clause = f'({filter_clause}) AND updated >= "{effective_wm}"'
        else:
            filter_clause = f'updated >= "{effective_wm}"'
    return f"{filter_clause} ORDER BY updated ASC".strip()


def build_incremental_cql(
    base_cql: str,
    watermark_iso: str | int | float | dt.datetime | None,
    *,
    overlap_seconds: int = DEFAULT_OVERLAP_SECONDS,
) -> str:
    """Build an incremental Confluence CQL query with clock-skew overlap and ascending lastModified order."""
    filter_clause, _ = _split_order_by(base_cql)
    effective_wm = format_atlassian_watermark(watermark_iso, overlap_seconds=overlap_seconds)
    if effective_wm:
        if filter_clause:
            filter_clause = f'({filter_clause}) AND lastModified >= "{effective_wm}"'
        else:
            filter_clause = f'lastModified >= "{effective_wm}"'
    return f"{filter_clause} ORDER BY lastModified ASC".strip()


def build_drive_modified_query(
    base_query: str,
    watermark_iso: str | int | float | dt.datetime | None,
    *,
    overlap_seconds: int = DEFAULT_OVERLAP_SECONDS,
) -> str:
    """Build an incremental Google Drive query filtering by modifiedTime with overlap."""
    cleaned = base_query.strip()
    effective_wm = format_drive_watermark(watermark_iso, overlap_seconds=overlap_seconds)
    if not effective_wm:
        return cleaned
    if cleaned:
        return f"({cleaned}) and modifiedTime >= '{effective_wm}'"
    return f"modifiedTime >= '{effective_wm}'"


def build_scope_key(
    connector: str,
    *,
    instance: str | None = None,
    jql: str | None = None,
    keys: Iterable[str] = (),
    space_key: str | None = None,
    cql: str | None = None,
    page_ids: Iterable[str] = (),
    query: str | None = None,
    message_ids: Iterable[str] = (),
    drive_scope: str | None = None,
    table: str | None = None,
    include_attachments: bool = True,
    extra: str | None = None,
) -> str:
    """Derive a stable human-readable scope_key for a connector invocation."""
    parts: list[str] = []
    if instance and instance.strip():
        parts.append(f"instance:{instance.strip().rstrip('/')}")
    if jql and jql.strip():
        parts.append(f"jql:{jql.strip()}")
    key_list = sorted({str(k).strip() for k in keys if str(k).strip()})
    if key_list:
        parts.append(f"keys:{','.join(key_list)}")
    if space_key and space_key.strip():
        parts.append(f"space:{space_key.strip()}")
    if cql and cql.strip():
        parts.append(f"cql:{cql.strip()}")
    pid_list = sorted({str(p).strip() for p in page_ids if str(p).strip()})
    if pid_list:
        parts.append(f"pages:{','.join(pid_list)}")
    if query and query.strip():
        parts.append(f"query:{query.strip()}")
    mid_list = sorted({str(m).strip() for m in message_ids if str(m).strip()})
    if mid_list:
        parts.append(f"messages:{','.join(mid_list)}")
    if drive_scope and drive_scope.strip():
        parts.append(f"drive:{drive_scope.strip()}")
    if table and table.strip():
        parts.append(f"table:{table.strip()}")
    if extra and extra.strip():
        parts.append(extra.strip())
    if not include_attachments:
        parts.append("attachments:false")
    return "|".join(parts) if parts else f"{connector}:default"


class CursorStore:
    """Atomic per-(profile, connector, scope_key) cursor persistence in state/cursors.json."""

    def __init__(
        self,
        bucket: CollectorBucket | Path | str | None = None,
        *,
        state_path: Path | str | None = None,
        enforce_private: bool = True,
    ) -> None:
        if state_path is not None:
            self.state_path = assert_safe_storage_path(state_path, error_cls=CursorError)
            self.bucket_root: Path | None = (
                bucket.root
                if isinstance(bucket, CollectorBucket)
                else (assert_safe_storage_path(bucket, error_cls=CursorError) if bucket is not None else None)
            )
        elif isinstance(bucket, CollectorBucket):
            self.bucket_root = assert_safe_storage_path(bucket.root, error_cls=CursorError)
            self.state_path = assert_safe_storage_path(
                self.bucket_root / "state" / CURSOR_STATE_FILENAME,
                error_cls=CursorError,
            )
            enforce_private = bucket.enforce_private
        elif bucket is not None:
            self.bucket_root = assert_safe_storage_path(bucket, error_cls=CursorError)
            self.state_path = assert_safe_storage_path(
                self.bucket_root / "state" / CURSOR_STATE_FILENAME,
                error_cls=CursorError,
            )
        else:
            raise CursorError("CursorStore requires either bucket or state_path")
        self.enforce_private = enforce_private

    def load(self) -> dict[str, ScopeCursor]:
        assert_safe_storage_path(self.state_path, error_cls=CursorError)
        if not self.state_path.exists():
            return {}
        raw = read_regular_file_bytes(self.state_path, error_cls=CursorError)
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise CursorError(f"Invalid cursor state JSON in {self.state_path}: {exc}") from exc
        if not isinstance(payload, dict) or payload.get("schema") != CURSOR_SCHEMA:
            raise CursorError(f"Unsupported cursor state schema in {self.state_path}: {payload!r}")
        raw_scopes = payload.get("scopes")
        if not isinstance(raw_scopes, dict):
            raise CursorError(f"Invalid scopes map in {self.state_path}")
        cursors: dict[str, ScopeCursor] = {}
        for key, item in raw_scopes.items():
            if not isinstance(item, Mapping):
                raise CursorError(f"Invalid cursor entry {key!r} in {self.state_path}")
            cursor = ScopeCursor.from_dict(item)
            cursors[cursor.composite_key] = cursor
        return cursors

    def _write_all(self, cursors: Mapping[str, ScopeCursor], *, updated_at: str | None = None) -> None:
        assert_safe_storage_path(self.state_path, error_cls=CursorError)
        if self.enforce_private:
            ensure_private_directory(self.state_path.parent)
        self.state_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(self.state_path.parent, 0o700)
        payload = {
            "schema": CURSOR_SCHEMA,
            "updated_at": updated_at or utc_now_iso(),
            "scopes": {k: cursors[k].to_dict() for k in sorted(cursors.keys())},
        }
        write_private_bytes(self.state_path, canonical_json_bytes(payload))

    def get_cursor(self, connector: str, scope_key: str, *, profile: str = "default") -> ScopeCursor | None:
        cursors = self.load()
        return cursors.get(f"{profile}:{connector}:{scope_key}")

    def save_cursor(self, cursor: ScopeCursor, *, updated_at: str | None = None) -> ScopeCursor:
        cursors = self.load()
        cursors[cursor.composite_key] = cursor
        self._write_all(cursors, updated_at=updated_at or cursor.last_run_at)
        return cursor

    def commit_batch(
        self,
        connector: str,
        scope_key: str,
        *,
        profile: str = "default",
        observed_versions: Iterable[str | int | float | dt.datetime | None] = (),
        stored_receipts: Iterable[StoredReceipt] = (),
        skipped_count: int = 0,
        overlap_seconds: int = DEFAULT_OVERLAP_SECONDS,
        page_cursor: str | None = None,
        history_id: str | None = None,
        page_token: str | None = None,
        seen_ids: Iterable[str] = (),
        metadata: Mapping[str, Any] | None = None,
        now_iso: str | None = None,
        max_seen_ids: int = 500,
    ) -> ScopeCursor:
        """Atomically update cursor state after a batch finishes.

        Watermarks and pagination tokens advance only when every receipt in the batch
        has scan_completeness == 'complete'.
        """
        run_ts = normalize_watermark_iso(now_iso) or utc_now_iso()
        existing = self.get_cursor(connector, scope_key, profile=profile)
        receipts_list = list(stored_receipts)
        created_count = sum(1 for r in receipts_list if r.created)
        has_partial = any(r.receipt.get("scan_completeness") != "complete" for r in receipts_list)

        candidate_timestamps: list[dt.datetime] = []
        if existing and existing.watermark_updated_at:
            prev_dt = parse_upstream_timestamp(existing.watermark_updated_at)
            if prev_dt is not None:
                candidate_timestamps.append(prev_dt)

        if not has_partial:
            for val in observed_versions:
                dt_val = parse_upstream_timestamp(val)
                if dt_val is not None:
                    candidate_timestamps.append(dt_val)

        if has_partial:
            new_watermark = existing.watermark_updated_at if existing else None
            new_page_cursor = existing.page_cursor if existing else None
            new_history_id = existing.history_id if existing else None
            new_page_token = existing.page_token if existing else None
            status = "partial"
        else:
            if candidate_timestamps:
                new_watermark = max(candidate_timestamps).strftime("%Y-%m-%dT%H:%M:%SZ")
            else:
                new_watermark = existing.watermark_updated_at if existing else None
            new_page_cursor = page_cursor if page_cursor is not None else (existing.page_cursor if existing else None)
            new_history_id = history_id if history_id is not None else (existing.history_id if existing else None)
            new_page_token = page_token if page_token is not None else (existing.page_token if existing else None)
            status = "ok"

        merged_seen: list[str] = list(existing.seen_ids if existing else ())
        for sid in seen_ids:
            cleaned = str(sid).strip()
            if cleaned and cleaned not in merged_seen:
                merged_seen.append(cleaned)
        if not has_partial:
            for item in receipts_list:
                if item.receipt.get("scan_completeness") == "complete":
                    uid = str(item.receipt["origin"]["upstream_id"]).strip()
                    if uid and uid not in merged_seen:
                        merged_seen.append(uid)
        if len(merged_seen) > max_seen_ids:
            merged_seen = merged_seen[-max_seen_ids:]

        merged_meta = dict(existing.metadata if existing else {})
        if metadata:
            merged_meta.update(metadata)

        updated_cursor = ScopeCursor(
            profile=profile,
            connector=connector,
            scope_key=scope_key,
            watermark_updated_at=new_watermark,
            last_run_at=run_ts,
            overlap_seconds=overlap_seconds,
            page_cursor=new_page_cursor,
            history_id=new_history_id,
            page_token=new_page_token,
            seen_ids=merged_seen,
            last_batch_size=len(receipts_list),
            last_created_count=created_count,
            last_skipped_count=skipped_count,
            status=status,
            metadata=merged_meta,
        )
        return self.save_cursor(updated_cursor, updated_at=run_ts)

    def status_report(
        self,
        *,
        profile: str | None = None,
        connector: str | None = None,
        now_iso: str | None = None,
    ) -> dict[str, Any]:
        """Build a status report with per-scope watermarks, effective overlap windows, and lag."""
        now_str = normalize_watermark_iso(now_iso) or utc_now_iso()
        now_dt = parse_upstream_timestamp(now_str)
        assert now_dt is not None
        cursors = self.load()

        rows: list[dict[str, Any]] = []
        for key in sorted(cursors.keys()):
            cur = cursors[key]
            if profile is not None and cur.profile != profile:
                continue
            if connector is not None and cur.connector != connector:
                continue
            wm_dt = parse_upstream_timestamp(cur.watermark_updated_at)
            run_dt = parse_upstream_timestamp(cur.last_run_at)
            wm_lag = max(0, int((now_dt - wm_dt).total_seconds())) if wm_dt is not None else None
            run_lag = max(0, int((now_dt - run_dt).total_seconds())) if run_dt is not None else None
            effective_wm = compute_effective_watermark(
                cur.watermark_updated_at,
                overlap_seconds=cur.overlap_seconds,
            )
            entry = cur.to_dict()
            entry["effective_watermark"] = effective_wm
            entry["watermark_lag_seconds"] = wm_lag
            entry["run_lag_seconds"] = run_lag
            entry["lag_seconds"] = wm_lag if wm_lag is not None else run_lag
            rows.append(entry)

        return {
            "bucket": str(self.bucket_root) if self.bucket_root else None,
            "state_path": str(self.state_path),
            "observed_at": now_str,
            "total_scopes": len(rows),
            "scopes": rows,
        }


def _extract_ticket_comment_ids(bucket: CollectorBucket, receipt: Mapping[str, Any]) -> list[str] | None:
    for rend in receipt.get("renditions") or []:
        if rend.get("role") == "normalized-ticket":
            try:
                raw = bucket.read_blob(rend)
                parsed = json.loads(raw.decode("utf-8"))
                comments = parsed.get("comments")
                if isinstance(comments, list):
                    return [str(c.get("id") or "") for c in comments if isinstance(c, Mapping)]
            except Exception:
                return None
    return None


def preflight_upstream_version(
    bucket: CollectorBucket,
    *,
    connector: str,
    system: str,
    instance: str | None,
    upstream_id: str,
    upstream_version: str | None = None,
    allow_unversioned_immutable: bool = False,
    expected_attachment_ids: Iterable[str] | None = None,
    expected_comment_ids: Iterable[str] | None = None,
    expected_artifact_sha256: str | None = None,
    require_attachments_collected: bool = False,
    explicit_cui: bool = False,
    explicit_markings: Iterable[str] = (),
    source_scope: str | None = None,
) -> StoredReceipt | None:
    """Check index/by-upstream/<key>.json for an existing complete receipt matching upstream_version.

    Returns a StoredReceipt(..., created=False) if the item is already completely retained,
    or None if the item needs to be fetched/updated.
    """
    if upstream_version is None and expected_artifact_sha256 is None and not allow_unversioned_immutable:
        return None

    key = compute_upstream_key(
        {
            "connector": connector,
            "system": system,
            "instance": instance,
            "upstream_id": str(upstream_id),
        }
    )
    index_path = bucket.upstream_index_dir / f"{key}.json"
    if not index_path.exists():
        return None
    assert_safe_storage_path(index_path)
    try:
        entry = json.loads(index_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None

    candidate_ids: list[str] = []
    latest_id = entry.get("latest_receipt_id")
    if isinstance(latest_id, str) and latest_id:
        candidate_ids.append(latest_id)
    for hist in reversed(entry.get("history") or []):
        if isinstance(hist, Mapping):
            rid = hist.get("receipt_id")
            if isinstance(rid, str) and rid and rid not in candidate_ids:
                candidate_ids.append(rid)

    req_markings = {str(m).strip() for m in explicit_markings if str(m).strip()}
    expected_att_sorted = (
        sorted(str(a) for a in expected_attachment_ids) if expected_attachment_ids is not None else None
    )
    expected_comm_list = [str(c) for c in expected_comment_ids] if expected_comment_ids is not None else None

    for rid in candidate_ids:
        try:
            receipt = bucket.get_receipt(rid)
        except BucketError:
            continue
        if receipt.get("scan_completeness") != "complete":
            continue
        if require_attachments_collected and receipt.get("metadata", {}).get("attachments_skipped"):
            continue
        if upstream_version is not None and receipt["origin"].get("upstream_version") != str(upstream_version):
            continue
        if expected_artifact_sha256 is not None and receipt["artifact"].get("sha256") != expected_artifact_sha256:
            continue
        if explicit_cui and not receipt["handling"].get("cui"):
            continue
        if req_markings and not req_markings.issubset(set(receipt["handling"].get("markings") or [])):
            continue
        if source_scope is not None:
            stored_scope = str(receipt["handling"].get("source_scope") or "restricted")
            if SOURCE_SCOPE_RANK.get(stored_scope, 0) < SOURCE_SCOPE_RANK.get(source_scope, 0):
                continue
        if expected_att_sorted is not None:
            actual_att_sorted = sorted(str(a.get("attachment_id") or "") for a in receipt.get("attachments") or [])
            if actual_att_sorted != expected_att_sorted:
                continue
        if expected_comm_list is not None:
            actual_comm_list = _extract_ticket_comment_ids(bucket, receipt)
            if actual_comm_list is None or actual_comm_list != expected_comm_list:
                continue

        if rid != latest_id:
            bucket._update_upstream_index(receipt)
        receipt_path = bucket.receipts_dir / f"{rid}.json"
        return StoredReceipt(receipt=receipt, receipt_path=receipt_path, created=False)

    return None


def preflight_drive_item(
    bucket: CollectorBucket,
    *,
    connector: str = "human-dropbox",
    system: str = "gdrive",
    instance: str | None,
    file_id: str,
    modified_time: str | None = None,
    md5_checksum: str | None = None,
    version: str | int | None = None,
    upstream_version: str | None = None,
    explicit_cui: bool = False,
    explicit_markings: Iterable[str] = (),
    source_scope: str | None = None,
) -> StoredReceipt | None:
    """Preflight a Google Drive item using upstream_version or metadata (modifiedTime + md5Checksum/version)."""
    candidate = preflight_upstream_version(
        bucket,
        connector=connector,
        system=system,
        instance=instance,
        upstream_id=file_id,
        upstream_version=upstream_version,
        allow_unversioned_immutable=True,
        explicit_cui=explicit_cui,
        explicit_markings=explicit_markings,
        source_scope=source_scope,
    )
    if candidate is None:
        return None
    meta = candidate.receipt.get("metadata") or {}
    if modified_time is not None and meta.get("modifiedTime") != str(modified_time):
        return None
    if md5_checksum is not None and meta.get("md5Checksum") != str(md5_checksum):
        return None
    if version is not None:
        stored_ver = meta.get("version")
        if stored_ver is None or str(stored_ver) != str(version):
            return None
    if upstream_version is None and modified_time is None and md5_checksum is None and version is None:
        return None
    return candidate
