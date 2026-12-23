"""Collect Google Drive files into the bucket (read-only: folder traversal, binary download, native export).

Scope is explicit: callers pass root folder or shared-drive IDs, and the traversal never leaves those roots.
Each file becomes one `collector.receipt/v1` receipt keyed on the durable Drive file ID. Binary files keep their
exact bytes; Google Docs, Sheets and Slides are exported to an explicit Office MIME type (plus a plain-text
companion where Drive offers one). Unchanged items are recognized from their upstream version before any bytes
are fetched, and nothing here ever writes to, moves, or deletes anything in Drive.
"""

from __future__ import annotations

import hashlib
import mimetypes
from collections.abc import Iterable, Mapping, Sequence
from pathlib import PurePosixPath
from typing import Any

from collector.bucket import CollectorBucket, RenditionInput, StoredReceipt, utc_now_iso
from collector.connectors.gdrive import (
    DriveClient,
    DriveError,
    DriveExportTooLarge,
    PathResolver,
    is_folder,
    is_shortcut,
)
from collector.constants import (
    GDRIVE_CONNECTOR,
    GDRIVE_DEFAULT_COLLECT_LIMIT,
    GDRIVE_ID_RE,
    GDRIVE_INSTANCE,
    GDRIVE_MAX_DOWNLOAD_BYTES,
    GDRIVE_MAX_FOLDER_DEPTH,
    GDRIVE_NATIVE_EXPORTS,
    GDRIVE_NATIVE_MIME_PREFIX,
    GDRIVE_OBSERVED_FILENAME,
    GDRIVE_OBSERVED_SCHEMA,
    GDRIVE_OMISSIONS_FILENAME,
    GDRIVE_OMISSIONS_SCHEMA,
    GDRIVE_SHARED_WITH_ME_ROOT,
    GDRIVE_STALE_TOKEN_STATUSES,
    GDRIVE_TEXT_EXPORT_MIME,
    GDRIVE_TEXT_EXPORTS,
)
from collector.cursors import CursorStore, ScopeCursor, build_scope_key, preflight_upstream_version
from collector.handling import HandlingFloor, detect_handling, guess_mime, sanitize_filename
from collector.meet_scope import SharedWithMeSelector
from collector.versions import VersionError, gdrive_binary_upstream_version, gdrive_native_upstream_version

_LOST_STATUSES = {403, 404}
_OMISSION_REASON = "export-size-limit"


class DriveCollectError(DriveError):
    """Raised when a collection request is invalid or a root cannot be read."""


def validate_collect_roots(roots: Iterable[str], *, allowed: Sequence[str] | None) -> list[str]:
    """Check root IDs. A profile allowlist is enforced fail-closed; whole My Drive (`root`) is never a root."""
    cleaned = list(dict.fromkeys(r.strip() for r in roots if r.strip()))
    for root in cleaned:
        if not GDRIVE_ID_RE.fullmatch(root):
            raise DriveCollectError(f"Invalid Drive folder or shared-drive ID: {root!r}")
    if allowed is not None:
        if not cleaned:
            cleaned = list(allowed)
        blocked = sorted(set(cleaned) - set(allowed))
        if blocked:
            raise DriveCollectError(f"Drive root(s) not allowed by this profile: {', '.join(blocked)}")
    if not cleaned:
        raise DriveCollectError(
            "No Drive root requested; use --folder or --drive-id, or list profile gdrive.collect_roots"
        )
    return cleaned


def _approved_roots(
    roots: Iterable[str], allowed: Sequence[str] | None, selector: SharedWithMeSelector | None
) -> list[str]:
    """Approved roots; a profile with only a shared-with-me selector legitimately has none."""
    requested = [r for r in roots if r.strip()]
    if selector and not requested and not allowed:
        return []
    return validate_collect_roots(requested, allowed=allowed)


def _filename(name: str, mime: str, *, native_ext: str | None = None) -> str:
    safe = sanitize_filename(name)
    suffix = PurePosixPath(safe).suffix.lower()
    if native_ext is not None:
        stem = safe[: -len(suffix)] if suffix == native_ext else safe
        return f"{stem}{native_ext}"
    if not suffix:
        guessed = mimetypes.guess_extension(mime) if mime else None
        if guessed:
            return f"{safe}{guessed}"
    return safe


def _locator(meta: Mapping[str, Any]) -> str:
    link = meta.get("webViewLink")
    return str(link) if link else f"{GDRIVE_INSTANCE}/file/d/{meta['id']}/view"


def _file_metadata(meta: Mapping[str, Any], *, path: str, root: str) -> dict[str, Any]:
    shortcut = meta.get("shortcutDetails") or {}
    data: dict[str, Any] = {
        "file_id": str(meta["id"]),
        "name": str(meta.get("name") or meta["id"]),
        "path": path,
        "collect_root": root,
        "drive_id": meta.get("driveId"),
        "parents": [str(p) for p in meta.get("parents") or []],
        "source_mime": meta.get("mimeType"),
        "modifiedTime": meta.get("modifiedTime"),
        "md5Checksum": meta.get("md5Checksum"),
        "headRevisionId": meta.get("headRevisionId"),
        "version": meta.get("version"),
        "trashed": bool(meta.get("trashed")),
    }
    if shortcut.get("targetId"):
        data["shortcut_target"] = str(shortcut["targetId"])
    return {k: v for k, v in data.items() if v is not None}


def _same_revision(before: Mapping[str, Any], after: Mapping[str, Any]) -> bool:
    keys = ("version", "headRevisionId", "md5Checksum", "modifiedTime", "trashed")
    return all(before.get(k) == after.get(k) for k in keys)


def _load_omissions(bucket: CollectorBucket) -> dict[str, dict[str, Any]]:
    """Files whose current version Drive refused to export for size: rebuildable private state, no content."""
    with bucket.lock():
        raw = bucket.load_observed_state(GDRIVE_OMISSIONS_FILENAME).get("files")
    if not isinstance(raw, dict):
        return {}
    return {str(k): dict(v) for k, v in raw.items() if isinstance(v, dict)}


def _save_omissions(bucket: CollectorBucket, omissions: Mapping[str, Mapping[str, Any]]) -> None:
    with bucket.lock():
        bucket.save_observed_state(
            GDRIVE_OMISSIONS_FILENAME,
            {"schema": GDRIVE_OMISSIONS_SCHEMA, "files": {k: dict(v) for k, v in sorted(omissions.items())}},
        )


class _OmissionLedger:
    """Export-size omissions: the persisted entries plus this run's retry bookkeeping and report events.

    The entries are the rebuildable `gdrive-export-omissions.json` state. Every change is saved at once, before any
    cursor can advance past the change that caused it.
    """

    def __init__(self, bucket: CollectorBucket, *, retry_requested: bool) -> None:
        self.bucket = bucket
        self.entries = _load_omissions(bucket)
        self.retry_requested = retry_requested
        self.retried: set[str] = set()  # files whose recorded omission was retried this run (once each)
        self.events: dict[str, dict[str, Any]] = {}  # omissions met this run, by file ID

    @property
    def outstanding(self) -> int:
        return len(self.entries)

    def already_refused(self, meta: Mapping[str, Any], version: str | None, *, path: str) -> bool:
        """True when this exact version was already refused for size and no retry was requested.

        Such a version is reported again but never requested again, so an idle feed does not repeat a refusal that
        cannot change. A new version, or a requested retry, requests the export.
        """
        file_id = str(meta["id"])
        entry = self.entries.get(file_id)
        if entry is None or entry.get("upstream_version") != version:
            return False
        if self.retry_requested and file_id not in self.retried:
            self.retried.add(file_id)
            return False
        self._report(meta, entry, status="known", path=path)
        return True

    def record(self, meta: Mapping[str, Any], version: str | None, *, path: str, root: str) -> None:
        file_id = str(meta["id"])
        previous = self.entries.get(file_id)
        same = previous is not None and previous.get("upstream_version") == version
        entry = {
            "name": str(meta.get("name") or file_id),
            "path": path,
            "root": root,
            "reason": _OMISSION_REASON,
            "upstream_version": version,
            "first_observed_at": previous["first_observed_at"] if same and previous else utc_now_iso(),
        }
        self.entries[file_id] = entry
        _save_omissions(self.bucket, self.entries)  # before any cursor can advance past this change
        self._report(meta, entry, status="known" if same else "new", path=path)

    def forget(self, file_id: str) -> None:
        if self.entries.pop(file_id, None) is not None:
            _save_omissions(self.bucket, self.entries)

    def report(self) -> list[dict[str, Any]]:
        return [self.events[k] for k in sorted(self.events) if k in self.entries]

    def _report(self, meta: Mapping[str, Any], entry: Mapping[str, Any], *, status: str, path: str) -> None:
        file_id = str(meta["id"])
        event: dict[str, Any] = {
            "file_id": file_id,
            "name": entry["name"],
            "path": path,
            "reason": entry["reason"],
            "upstream_version": entry["upstream_version"],
            "status": status,
            "first_observed_at": entry["first_observed_at"],
        }
        index = self.bucket.get_upstream_index(
            {"connector": GDRIVE_CONNECTOR, "system": "gdrive", "instance": GDRIVE_INSTANCE, "upstream_id": file_id}
        )
        if index and index.get("latest_receipt_id"):
            event["retained_receipt_id"] = index["latest_receipt_id"]  # earlier bytes and provenance stay as they are
        self.events[file_id] = event


class _Collector:
    def __init__(
        self,
        bucket: CollectorBucket,
        client: DriveClient,
        *,
        floor: HandlingFloor,
        limit: int,
        selector: SharedWithMeSelector | None = None,
        retry_omitted: bool = False,
    ) -> None:
        self.bucket = bucket
        self.client = client
        self.floor = floor
        self.limit = limit
        self.selector = selector or SharedWithMeSelector(())
        self.shared_selected = 0
        self.annotations: dict[str, dict[str, str]] = {}  # file ID -> organizer ID and meeting role
        self.created: list[str] = []
        self.unchanged: list[str] = []
        self.skipped: list[dict[str, str]] = []
        self.errors: list[str] = []
        self.visited: set[str] = set()
        self.seen_by_root: dict[str, set[str]] = {}
        self.truncated = False
        self.fetches = 0
        self.omissions = _OmissionLedger(bucket, retry_requested=retry_omitted)

    # -- traversal ---------------------------------------------------------------

    def walk(self, folder_id: str, path: str, root: str, depth: int = 0) -> None:
        if folder_id in self.visited:
            return
        self.visited.add(folder_id)
        if depth > GDRIVE_MAX_FOLDER_DEPTH:
            self.errors.append(f"folder depth limit reached at {path}")
            return
        try:
            children = self.client.list_children(folder_id)
        except DriveError as exc:
            self.errors.append(f"listing folder {folder_id} failed: {exc}")
            return
        for child in sorted(children, key=lambda m: (str(m.get("name") or ""), str(m["id"]))):
            name = str(child.get("name") or child["id"])
            if is_folder(child):
                self.walk(str(child["id"]), f"{path}/{name}", root, depth + 1)
            elif is_shortcut(child):
                self.skip(child, "shortcut")
            else:
                self.seen_by_root.setdefault(root, set()).add(str(child["id"]))
                self.collect_file(child, path=path, root=root)

    def skip(self, meta: Mapping[str, Any], reason: str) -> None:
        self.skipped.append({"file_id": str(meta["id"]), "name": str(meta.get("name") or ""), "reason": reason})

    # -- shared-with-me (Meet files other people organize) -----------------------

    def collect_shared(self, meta: Mapping[str, Any]) -> bool:
        """Collect a file when the organizer allowlist selects it; return whether it did. Never selects by default."""
        chosen = self.selector.classify(meta)
        if chosen is None:
            return False
        self.shared_selected += 1
        self.seen_by_root.setdefault(GDRIVE_SHARED_WITH_ME_ROOT, set()).add(str(meta["id"]))
        self.collect_file(meta, path=GDRIVE_SHARED_WITH_ME_ROOT, root=GDRIVE_SHARED_WITH_ME_ROOT)
        return True

    def list_shared(self) -> int:
        """One bounded `files.list` per organizer; returns how many files the allowlist selected."""
        self.seen_by_root.setdefault(GDRIVE_SHARED_WITH_ME_ROOT, set())
        before = self.shared_selected
        for query in self.selector.list_queries():
            try:
                for meta in self.client.list_files(query=query, corpora="user"):
                    self.collect_shared(meta)
            except DriveError as exc:
                self.errors.append(f"shared-with-me listing failed: {exc}")
        return self.shared_selected - before

    # -- one file ----------------------------------------------------------------

    def collect_file(self, meta: Mapping[str, Any], *, path: str, root: str) -> None:
        file_id = str(meta["id"])
        mime = str(meta.get("mimeType") or "")
        chosen = self.selector.classify(meta)  # a Meet file under an approved folder is annotated on first sight
        if chosen is not None:
            self.annotations[file_id] = {"organizer": chosen.organizer, "meeting_role": chosen.role}
        try:
            if mime.startswith(GDRIVE_NATIVE_MIME_PREFIX):
                self._collect_native(meta, mime, path=path, root=root)
            else:
                self._collect_binary(meta, mime, path=path, root=root)
        except (DriveError, VersionError) as exc:
            self.errors.append(f"{file_id}: {exc}")

    def _budget_left(self) -> bool:
        """Only fetches spend the budget, so unchanged items never starve later files on reruns."""
        if self.fetches >= self.limit:
            self.truncated = True
            return False
        self.fetches += 1
        return True

    def _hit(self, meta: Mapping[str, Any], upstream_version: str | None) -> StoredReceipt | None:
        if upstream_version is None:
            return None
        return preflight_upstream_version(
            self.bucket,
            connector=GDRIVE_CONNECTOR,
            system="gdrive",
            instance=GDRIVE_INSTANCE,
            upstream_id=str(meta["id"]),
            upstream_version=upstream_version,
            floor=self.floor,
        )

    def _record(
        self,
        meta: Mapping[str, Any],
        *,
        upstream_version: str | None,
        artifact: bytes,
        filename: str,
        mime: str,
        renditions: list[RenditionInput],
        handling_bytes: bytes,
        handling_mime: str,
        metadata: dict[str, Any],
        errors: list[str],
    ) -> None:
        handling = detect_handling(
            handling_bytes,
            mime=handling_mime,
            floor=self.floor,
        )
        if errors:
            metadata["errors"] = errors
        metadata.update(self.annotations.get(str(meta["id"]), {}))
        stored = self.bucket.record(
            connector=GDRIVE_CONNECTOR,
            origin_kind="declared-remote",
            system="gdrive",
            instance=GDRIVE_INSTANCE,
            upstream_id=str(meta["id"]),
            upstream_version=upstream_version,
            locator=_locator(meta),
            artifact_bytes=artifact,
            artifact_filename=filename,
            artifact_mime=mime,
            renditions=renditions,
            attachments=[],
            handling=handling,
            metadata=metadata,
            scan_completeness="partial" if errors else "complete",
        )
        (self.created if stored.created else self.unchanged).append(stored.receipt["receipt_id"])
        self.omissions.forget(str(meta["id"]))
        if errors:
            self.errors.extend(f"{meta['id']}: {e}" for e in errors)

    # -- export size omissions ---------------------------------------------------

    def retry_recorded_omissions(self, roots: Mapping[str, str]) -> None:
        """Retry each recorded omission by file ID (one metadata request each), without walking any folder.

        The file's current ancestry is resolved against the approved `roots` again, so a file that moved out of
        scope is dropped from the list, never collected. A file Drive no longer finds is dropped too.
        """
        if not self.omissions.retry_requested:
            return
        resolver = PathResolver(self.client, roots=roots, max_depth=GDRIVE_MAX_FOLDER_DEPTH + 1)
        for file_id, entry in sorted(self.omissions.entries.items()):
            recorded = entry.get("root")
            shared = recorded == GDRIVE_SHARED_WITH_ME_ROOT and bool(self.selector)
            if file_id in self.omissions.retried or not (recorded in roots or shared):
                continue
            try:
                meta = self.client.get_file_meta(file_id)
            except DriveError as exc:
                if exc.status == 404:
                    self.omissions.forget(file_id)  # Drive hides removed files; nothing is left to collect
                else:
                    self.errors.append(f"{file_id}: retrying an export omission failed: {exc}")
                continue
            if meta.get("trashed") or is_folder(meta) or is_shortcut(meta):
                self.omissions.forget(file_id)
                continue
            try:
                found = resolver.find_root([str(p) for p in meta.get("parents") or []])
            except DriveError as exc:
                self.errors.append(f"{file_id}: {exc}")
                continue
            if found is not None:
                self.seen_by_root.setdefault(found[0], set()).add(file_id)
                self.collect_file(meta, path=found[1], root=found[0])
            elif not (self.selector and self.collect_shared(meta)):
                self.omissions.forget(file_id)  # no longer under an approved root or an allowlisted organizer

    def _collect_binary(self, meta: Mapping[str, Any], mime: str, *, path: str, root: str) -> None:
        size = meta.get("size")
        if isinstance(size, (int, str)) and str(size).isdigit() and int(size) > GDRIVE_MAX_DOWNLOAD_BYTES:
            self.skip(meta, "too-large")
            return
        try:
            version = gdrive_binary_upstream_version(
                head_revision_id=meta.get("headRevisionId"), md5_checksum=meta.get("md5Checksum")
            )
        except VersionError:
            version = None  # Drive gave no revision: never invent one; identical bytes still dedupe by content.
        hit = self._hit(meta, version)
        if hit is not None:
            self.unchanged.append(hit.receipt["receipt_id"])
            return
        if not self._budget_left():
            return
        data = self.client.download(str(meta["id"]))
        expected_md5 = meta.get("md5Checksum")
        if expected_md5 and hashlib.md5(data, usedforsecurity=False).hexdigest() != str(expected_md5).lower():
            raise DriveError("downloaded bytes do not match Drive's md5Checksum; the file changed or was corrupted")
        self._record(
            meta,
            upstream_version=version,
            artifact=data,
            filename=_filename(str(meta.get("name") or meta["id"]), mime),
            mime=mime or guess_mime(str(meta.get("name") or "")),
            renditions=[],
            handling_bytes=data,
            handling_mime=mime,
            metadata=_file_metadata(meta, path=path, root=root),
            errors=[],
        )

    def _collect_native(self, meta: Mapping[str, Any], mime: str, *, path: str, root: str) -> None:
        target = GDRIVE_NATIVE_EXPORTS.get(mime)
        if target is None:
            self.skip(meta, "unsupported-native-type")
            return
        export_mime, ext = target
        try:
            version: str | None = gdrive_native_upstream_version(version=meta.get("version"), export_mime=export_mime)
        except VersionError:
            version = None
        hit = self._hit(meta, version)
        if hit is not None:
            self.unchanged.append(hit.receipt["receipt_id"])
            self.omissions.forget(str(meta["id"]))
            return
        file_id = str(meta["id"])
        if self.omissions.already_refused(meta, version, path=path):
            return
        if not self._budget_left():
            return
        try:
            data = self.client.export(file_id, export_mime)
        except DriveExportTooLarge:
            self.omissions.record(meta, version, path=path, root=root)
            return
        errors: list[str] = []
        renditions: list[RenditionInput] = []
        text = b""
        name = str(meta.get("name") or file_id)
        if mime in GDRIVE_TEXT_EXPORTS:
            try:
                text = self.client.export(file_id, GDRIVE_TEXT_EXPORT_MIME)
                renditions.append(
                    RenditionInput(
                        role="plain-text",
                        data=text,
                        filename=_filename(name, GDRIVE_TEXT_EXPORT_MIME, native_ext=".txt"),
                        mime=GDRIVE_TEXT_EXPORT_MIME,
                    )
                )
            except DriveError as exc:
                errors.append(f"text export failed: {exc}")
        after = self.client.get_file_meta(file_id)
        if not _same_revision(meta, after):
            raise DriveError("file changed while it was being exported; it will be collected on the next run")
        metadata = _file_metadata(meta, path=path, root=root)
        metadata["export_mime"] = export_mime
        if renditions:
            metadata["text_export_mime"] = GDRIVE_TEXT_EXPORT_MIME
        self._record(
            meta,
            upstream_version=version,
            artifact=data,
            filename=_filename(name, export_mime, native_ext=ext),
            mime=export_mime,
            renditions=renditions,
            handling_bytes=text,
            handling_mime=GDRIVE_TEXT_EXPORT_MIME,
            metadata=metadata,
            errors=errors,
        )


def collect_gdrive(
    bucket: CollectorBucket,
    client: DriveClient,
    *,
    roots: Iterable[str],
    allowed_roots: Sequence[str] | None = None,
    floor: HandlingFloor,
    limit: int = GDRIVE_DEFAULT_COLLECT_LIMIT,
    shared_with_me: SharedWithMeSelector | None = None,
    retry_omitted: bool = False,
) -> dict[str, Any]:
    """Collect every non-trashed file under each root folder or shared drive into the bucket.

    With `shared_with_me`, also collect the Meet transcripts and Gemini notes that the allowlisted organizers
    shared with the caller (see `collector.meet_scope`); nothing else in shared-with-me is read.
    """
    root_ids = _approved_roots(roots, allowed_roots, shared_with_me)
    bucket.initialize()
    state = _Collector(bucket, client, floor=floor, limit=limit, selector=shared_with_me, retry_omitted=retry_omitted)
    reports: list[dict[str, Any]] = []
    for root in root_ids:
        try:
            name = _root_name(client, root)
        except DriveError as exc:
            state.errors.append(f"root {root}: {exc}")
            continue
        state.seen_by_root.setdefault(root, set())
        state.walk(root, name, root)
        reports.append({"root": root, "name": name})
    shared = state.list_shared() if state.selector else None
    state.retry_recorded_omissions({r["root"]: r["name"] for r in reports})
    complete = not state.errors and not state.truncated
    unobserved = _reconcile(bucket, state.seen_by_root, complete=complete)
    return {
        "roots": reports,
        **({"shared_with_me": {"selected": shared}} if shared is not None else {}),
        **_run_outcome(state, unobserved, complete=complete),
    }


def _run_outcome(state: _Collector, unobserved: list[dict[str, str]], *, complete: bool) -> dict[str, Any]:
    """The report fields both collection modes share, in report order."""
    return {
        "created_receipts": state.created,
        "unchanged_receipts": state.unchanged,
        "skipped": state.skipped,
        "export_omissions": state.omissions.report(),
        "export_omissions_outstanding": state.omissions.outstanding,
        "errors": state.errors,
        "unobserved": unobserved,
        "truncated": state.truncated,
        "scan_completeness": "complete" if complete else "partial",
    }


def _reconcile(
    bucket: CollectorBucket, seen_by_root: Mapping[str, set[str]], *, complete: bool
) -> list[dict[str, str]]:
    """Update the per-root observation state and report retained items a complete run no longer sees.

    Membership lives in rebuildable state (`state/gdrive-observed.json`), not in receipts, so an unchanged file
    that moves between approved roots keeps its receipt and is tracked under its new root. Drive hides trashed,
    removed and access-revoked files alike, so this reports "not observed", never "deleted". Receipts and blobs
    stay untouched. A partial run only adds observations, so it can never cause a false report.
    """
    with bucket.lock():
        try:
            raw = bucket.load_observed_state(GDRIVE_OBSERVED_FILENAME).get("roots", {})
            previous = {str(r): {str(i) for i in ids} for r, ids in raw.items()}
        except AttributeError:
            previous = {}  # unreadable state is rebuilt by the next complete run
        current = {root: set(ids) for root, ids in previous.items()}
        moved_in = set().union(*seen_by_root.values()) if seen_by_root else set()
        for root, ids in seen_by_root.items():
            current[root] = ids if complete else current.get(root, set()) | ids
        for root in current:
            if root not in seen_by_root:
                current[root] -= moved_in  # seen under another root now
        missing: list[dict[str, str]] = []
        if complete:
            latest = {
                str(r["origin"]["upstream_id"]): r
                for r in bucket.iter_receipts(connector=GDRIVE_CONNECTOR, latest_only=True)
            }
            held = set().union(*current.values()) if current else set()
            for root in seen_by_root:
                for file_id in sorted((previous.get(root, set()) - seen_by_root[root]) - held):
                    receipt = latest.get(file_id)
                    if receipt is not None:
                        name = str(receipt["metadata"].get("name", ""))
                        missing.append({"file_id": file_id, "receipt_id": receipt["receipt_id"], "name": name})
        payload = {"schema": GDRIVE_OBSERVED_SCHEMA, "roots": {r: sorted(ids) for r, ids in sorted(current.items())}}
        bucket.save_observed_state(GDRIVE_OBSERVED_FILENAME, payload)
    return sorted(missing, key=lambda m: m["file_id"])


def _resolve_root(client: DriveClient, root: str) -> tuple[str, str | None]:
    """Resolve a root (folder ID or shared-drive ID) to its display name and shared-drive ID (None in My Drive)."""
    try:
        meta = client.get_file(root, fields="id,name,mimeType,driveId")
        if not is_folder(meta):
            raise DriveCollectError(f"Drive root {root} is not a folder")
        return str(meta.get("name") or root), (str(meta["driveId"]) if meta.get("driveId") else None)
    except DriveError as exc:
        if isinstance(exc, DriveCollectError) or exc.status not in _LOST_STATUSES:
            raise
    try:
        return str(client.get_drive(root).get("name") or root), root
    except DriveError as exc:
        if exc.status in _LOST_STATUSES:
            raise DriveCollectError(f"Drive root {root} was not found or is not readable") from exc
        raise


def _root_name(client: DriveClient, root: str) -> str:
    """Resolve a root to its display name, accepting a folder ID or a shared-drive ID."""
    return _resolve_root(client, root)[0]


# -- incremental collection from the changes feed ---------------------------------------


def _feed_scope(drive_id: str | None) -> str:
    return f"changes:drive:{drive_id}" if drive_id else "changes:user"


def _feed_key(drive_id: str | None) -> str:
    return build_scope_key(GDRIVE_CONNECTOR, instance=GDRIVE_INSTANCE, drive_scope=_feed_scope(drive_id))


def _known_roots(store: CursorStore, profile: str) -> dict[str, tuple[str | None, str]]:
    """Roots a saved feed cursor already resolved: root ID -> (shared-drive ID or None, display name).

    Reusing them keeps an idle poll at one `changes.list` call per feed instead of re-resolving every root.
    """
    known: dict[str, tuple[str | None, str]] = {}
    for cursor in store.load().values():
        feed_cursor = cursor.connector == GDRIVE_CONNECTOR and "|drive:changes:" in cursor.scope_key
        if cursor.profile != profile or not feed_cursor:
            continue
        drive_id = cursor.metadata.get("drive_id")
        for root, name in (cursor.metadata.get("roots") or {}).items():
            known[str(root)] = (str(drive_id) if drive_id else None, str(name))
    return known


def _release_roots(store: CursorStore, profile: str, keep_key: str, root_map: Mapping[str, str]) -> None:
    """Drop roots from every other feed cursor, so a root that moved to another feed has one owner."""
    for cursor in store.load().values():
        stale = set(cursor.metadata.get("roots") or {}) & set(root_map)
        ours = cursor.profile == profile and cursor.connector == GDRIVE_CONNECTOR and cursor.scope_key != keep_key
        if not ours or not stale:
            continue
        roots = {r: n for r, n in cursor.metadata["roots"].items() if r not in stale}
        store.save_cursor(ScopeCursor.from_dict({**cursor.to_dict(), "metadata": {**cursor.metadata, "roots": roots}}))


class _StaleToken(Exception):
    """The saved changes token is expired or invalid; the feed needs a full listing."""


class _RootsChanged(Exception):
    """A change touched an approved root itself (moved, renamed, re-homed); resolve its feed and name again."""

    def __init__(self, roots: set[str]) -> None:
        super().__init__(", ".join(sorted(roots)))
        self.roots = roots


def _shared_roots(state: _Collector, drive_id: str | None) -> tuple[str, ...]:
    """The synthetic shared-with-me root, tracked only on the user feed and only with an organizer allowlist."""
    return (GDRIVE_SHARED_WITH_ME_ROOT,) if state.selector and drive_id is None else ()


def _scope_stamp(state: _Collector, drive_id: str | None) -> str | None:
    """Fingerprint of the organizer allowlist saved in the user-feed cursor; a change relists shared-with-me."""
    return state.selector.fingerprint() if _shared_roots(state, drive_id) else None


def _poll_feed(
    state: _Collector,
    drive_id: str | None,
    token: str,
    roots: Mapping[str, str],
    seen: dict[str, set[str]],
    counts: dict[str, int],
    resolved: set[str],
) -> str | None:
    """Collect the files a feed reports under `roots`; return the token to resume from, or None on a feed error."""
    try:
        changes, next_token = state.client.list_changes(token, drive_id=drive_id)
    except DriveError as exc:
        if exc.status in GDRIVE_STALE_TOKEN_STATUSES:
            raise _StaleToken from exc
        state.errors.append(f"changes feed {_feed_scope(drive_id)} failed: {exc}")
        return None
    counts["changes_seen"] = len(changes)
    latest = {str(c.get("fileId") or ""): c for c in changes}  # the last change of a file is the current state
    latest.pop("", None)
    drive_changes = {str(c.get("driveId")) for c in latest.values() if c.get("changeType") == "drive"}
    touched_roots = {root for root in roots if root not in resolved and (root in latest or root in drive_changes)}
    if touched_roots:
        raise _RootsChanged(touched_roots)
    resolver = PathResolver(state.client, roots=roots, max_depth=GDRIVE_MAX_FOLDER_DEPTH + 1)
    for change in latest.values():
        if isinstance(change.get("file"), dict):
            resolver.remember(change["file"])  # folders first, so path lookups need no API call
    for change in latest.values():
        meta = change.get("file")
        if change.get("changeType") == "drive" or change.get("removed") or not meta or meta.get("trashed"):
            counts["ignored"] += 1  # removed, trashed or access lost: Drive hides these, never "deleted"
            if meta is None or meta.get("trashed") or change.get("removed"):
                state.omissions.forget(str(change.get("fileId") or ""))
            continue
        try:
            # An approved folder keeps its real root and path; with no roots there is nothing to look up.
            found = resolver.find_root([str(p) for p in meta.get("parents") or []]) if roots else None
        except DriveError as exc:
            state.errors.append(f"{meta['id']}: {exc}")
            continue
        if found is None:
            if drive_id is None and state.collect_shared(meta):
                continue  # a Meet file an allowlisted organizer shared with us, outside every approved root
            counts["out_of_scope"] += 1
            state.omissions.forget(str(meta["id"]))  # moved out of every approved root: nothing to collect
            continue
        root, path = found
        name = str(meta.get("name") or meta["id"])
        if is_folder(meta):
            # A folder moved or renamed into scope brings descendants whose own metadata did not change.
            state.walk(str(meta["id"]), f"{path}/{name}", root)
        elif is_shortcut(meta):
            state.skip(meta, "shortcut")
        else:
            state.seen_by_root.setdefault(root, set()).add(str(meta["id"]))
            state.collect_file(meta, path=path, root=root)
    for root in (*roots, *_shared_roots(state, drive_id)):
        seen.setdefault(root, set()).update(state.seen_by_root.get(root, set()))
    return next_token


def collect_gdrive_changes(
    bucket: CollectorBucket,
    client: DriveClient,
    *,
    roots: Iterable[str],
    allowed_roots: Sequence[str] | None = None,
    floor: HandlingFloor,
    limit: int = GDRIVE_DEFAULT_COLLECT_LIMIT,
    profile: str = "default",
    cursor_store: CursorStore | None = None,
    full_rescan: bool = False,
    shared_with_me: SharedWithMeSelector | None = None,
    retry_omitted: bool = False,
) -> dict[str, Any]:
    """Collect only what the Drive changes feed reports under the approved roots.

    One `collector.cursors/v1` page token is kept per feed (My Drive, or one shared drive), so an idle poll costs
    one `changes.list` call per feed. A feed without a usable token (first run, expired or invalid token, a changed
    root set, or `full_rescan`) gets one full listing of its roots; its start token is read before the listing so
    changes made meanwhile are replayed, and replays of unchanged files cost no download and write no receipt. A
    token is saved only after every change of its feed was collected. A moved or renamed folder is walked, and a
    change to an approved root itself resolves that root again (it may now belong to another feed).

    With `shared_with_me`, the same user-feed poll also selects the Meet transcripts and Gemini notes that the
    allowlisted organizers shared with the caller, at no extra call. Its fallback listing is one bounded
    `files.list` per organizer, and a changed allowlist triggers it.
    """
    root_ids = _approved_roots(roots, allowed_roots, shared_with_me)
    bucket.initialize()
    store = cursor_store or CursorStore(bucket)
    state = _Collector(bucket, client, floor=floor, limit=limit, selector=shared_with_me, retry_omitted=retry_omitted)
    calls_before = client.api_calls
    full_seen: dict[str, set[str]] = {}
    incremental_seen: dict[str, set[str]] = {}
    feed_reports: list[dict[str, Any]] = []
    done: set[tuple[str | None, tuple[str, ...]]] = set()
    resolved: set[str] = set()  # roots looked up through the API this run (not taken from a saved cursor)
    refresh: set[str] = set()
    feeds: dict[str | None, dict[str, str]] = {}
    for _ in range(len(root_ids) + 1):
        known = {} if full_rescan else _known_roots(store, profile)
        feeds = {}
        for root in root_ids:
            try:
                if root in known and root not in refresh:
                    drive_id, name = known[root]
                else:
                    drive_id, name = _swap(_resolve_root(client, root))
                    resolved.add(root)
            except DriveError as exc:
                state.errors.append(f"root {root}: {exc}")
                continue
            feeds.setdefault(drive_id, {})[root] = name
        if state.selector:
            feeds.setdefault(None, {})
        try:
            options = (profile, full_rescan, resolved)
            _run_feeds(state, store, client, feeds, options, done, feed_reports, full_seen, incremental_seen)
            break
        except _RootsChanged as exc:
            refresh |= exc.roots
    state.retry_recorded_omissions({r: n for m in feeds.values() for r, n in m.items()})
    complete = not state.errors and not state.truncated
    # Additions first: a file that moved between roots must not be reported as unobserved by the other root's listing.
    if incremental_seen:
        _reconcile(bucket, incremental_seen, complete=False)  # a change feed proves no absence
    unobserved = _reconcile(bucket, full_seen, complete=complete) if full_seen else []
    return {
        "roots": [{"root": r, "name": n} for m in feeds.values() for r, n in m.items()],
        **({"shared_with_me": {"selected": state.shared_selected}} if state.selector else {}),
        **_run_outcome(state, unobserved, complete=complete),
        "changes": {
            "feeds": feed_reports,
            "seen": sum(f["changes_seen"] for f in feed_reports),
            "collected": len(state.created),
            "out_of_scope": sum(f["out_of_scope"] for f in feed_reports),
            "api_calls": client.api_calls - calls_before,
        },
    }


def _run_feeds(
    state: _Collector,
    store: CursorStore,
    client: DriveClient,
    feeds: Mapping[str | None, Mapping[str, str]],
    options: tuple[str, bool, set[str]],
    done: set[tuple[str | None, tuple[str, ...]]],
    feed_reports: list[dict[str, Any]],
    full_seen: dict[str, set[str]],
    incremental_seen: dict[str, set[str]],
) -> None:
    profile = options[0]
    for drive_id, root_map in feeds.items():
        if (drive_id, tuple(sorted(root_map))) in done:
            continue
        key = _feed_key(drive_id)
        prior = store.get_cursor(GDRIVE_CONNECTOR, key, profile=profile)
        counts = {"changes_seen": 0, "out_of_scope": 0, "ignored": 0}
        before = (len(state.created), len(state.unchanged), len(state.errors))
        resume, mode, reason = _resume_feed(state, drive_id, prior, root_map, options, incremental_seen, counts)
        if mode == "full":
            resume = _bootstrap_feed(state, client, drive_id, root_map, full_seen)
        # A token is saved only when every change of this feed was collected.
        saved = bool(resume) and len(state.errors) == before[2] and not state.truncated
        if saved:
            _commit_feed(store, state, profile, drive_id, root_map, prior, resume)
        done.add((drive_id, tuple(sorted(root_map))))
        feed_reports.append(_feed_report(state, drive_id, root_map, (mode, reason), counts, before, saved))


def _resume_feed(
    state: _Collector,
    drive_id: str | None,
    prior: ScopeCursor | None,
    root_map: Mapping[str, str],
    options: tuple[str, bool, set[str]],
    incremental_seen: dict[str, set[str]],
    counts: dict[str, int],
) -> tuple[str | None, str, str]:
    """Poll a feed from its saved token when that is valid: (token to resume from, mode, reason)."""
    _profile, full_rescan, resolved = options
    if full_rescan:
        return None, "full", "full-rescan"
    if prior is None or not prior.page_token:
        return None, "full", "no-token"
    stale = _full_listing_reason(state, drive_id, prior, root_map)
    if stale is not None:
        return None, "full", stale
    try:
        resume = _poll_feed(state, drive_id, prior.page_token, root_map, incremental_seen, counts, resolved)
    except _StaleToken:
        return None, "full", "stale-token"
    return resume, "incremental", "token"


def _full_listing_reason(
    state: _Collector, drive_id: str | None, prior: ScopeCursor, root_map: Mapping[str, str]
) -> str | None:
    """Why a saved token cannot be resumed (changed roots or organizer allowlist), or None when it can."""
    if prior.metadata.get("roots") != dict(root_map):
        return "roots-changed"
    if prior.metadata.get("organizers") != _scope_stamp(state, drive_id):
        return "organizers-changed"
    return None


def _bootstrap_feed(
    state: _Collector,
    client: DriveClient,
    drive_id: str | None,
    root_map: Mapping[str, str],
    full_seen: dict[str, set[str]],
) -> str | None:
    """List every root of a feed once; return the token to resume from, or None when none could be read."""
    try:
        resume = client.start_page_token(drive_id=drive_id)  # before listing, so later changes are replayed
    except DriveError as exc:
        state.errors.append(f"changes token {_feed_scope(drive_id)}: {exc}")
        return None
    for root, name in root_map.items():
        state.seen_by_root.setdefault(root, set())
        state.walk(root, name, root)
        full_seen[root] = state.seen_by_root[root]
    if _shared_roots(state, drive_id):
        state.list_shared()
        full_seen[GDRIVE_SHARED_WITH_ME_ROOT] = state.seen_by_root[GDRIVE_SHARED_WITH_ME_ROOT]
    return resume


def _commit_feed(
    store: CursorStore,
    state: _Collector,
    profile: str,
    drive_id: str | None,
    root_map: Mapping[str, str],
    prior: ScopeCursor | None,
    resume: str | None,
) -> None:
    """Save the feed's token and roots, and release those roots from every other feed."""
    key = _feed_key(drive_id)
    run_ts = utc_now_iso()
    base = prior or ScopeCursor(profile=profile, connector=GDRIVE_CONNECTOR, scope_key=key)
    store.save_cursor(
        ScopeCursor.from_dict(
            {
                **base.to_dict(),
                "page_token": resume,
                "last_run_at": run_ts,
                "status": "ok",
                "metadata": {
                    **base.metadata,
                    "drive_id": drive_id,
                    "roots": dict(root_map),
                    "organizers": _scope_stamp(state, drive_id),
                },
            }
        ),
        updated_at=run_ts,
    )
    _release_roots(store, profile, key, root_map)


def _feed_report(
    state: _Collector,
    drive_id: str | None,
    root_map: Mapping[str, str],
    how: tuple[str, str],
    counts: Mapping[str, int],
    before: tuple[int, int, int],
    saved: bool,
) -> dict[str, Any]:
    mode, reason = how
    return {
        "feed": drive_id or "user",
        "mode": mode,
        "reason": reason,
        "roots": sorted(root_map),
        "changes_seen": counts["changes_seen"],
        "collected": len(state.created) - before[0],
        "unchanged": len(state.unchanged) - before[1],
        "out_of_scope": counts["out_of_scope"],
        "ignored": counts["ignored"],
        "cursor_saved": saved,
    }


def _swap(resolved: tuple[str, str | None]) -> tuple[str | None, str]:
    return resolved[1], resolved[0]


__all__ = ["DriveCollectError", "collect_gdrive", "collect_gdrive_changes", "validate_collect_roots"]
