"""Scan upstream platforms into the inventory (read-only, metadata only)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from collector.bucket import CollectorBucket, utc_now_iso
from collector.connectors.gdrive import DriveClient, DriveError, drive_revision, is_folder, is_shortcut
from collector.constants import (
    DEFAULT_OVERLAP_SECONDS,
    GDRIVE_COLLECTION_DRIVE,
    GDRIVE_COLLECTION_USER,
    GDRIVE_COLLECTIONS,
    GDRIVE_ID_RE,
    GDRIVE_INSTANCE,
    INVENTORY_CURSOR_PREFIX,
)
from collector.cursors import CursorStore, ScopeCursor, build_scope_key
from collector.inventory import InventoryError, InventoryStore, ScanSession, make_item

MAX_PATH_DEPTH = 64
_LOST_STATUSES = {403, 404}
_STALE_TOKEN_STATUSES = {400, 410}


class PathResolver:
    """Resolve a file's folder path from parent IDs, caching folders seen in listings and API lookups."""

    def __init__(self, client: DriveClient, *, roots: Mapping[str, str] | None = None) -> None:
        self._client = client
        self._roots = dict(roots or {})
        self._folders: dict[str, dict[str, Any] | None] = {}

    def remember(self, meta: Mapping[str, Any]) -> None:
        if is_folder(meta):
            self._folders[str(meta["id"])] = dict(meta)

    def _lookup(self, folder_id: str) -> dict[str, Any] | None:
        if folder_id not in self._folders:
            try:
                self._folders[folder_id] = self._client.get_file(folder_id)
            except DriveError as exc:
                if exc.status not in _LOST_STATUSES:
                    raise
                self._folders[folder_id] = None
        return self._folders[folder_id]

    def resolve(self, parents: Sequence[str]) -> tuple[str | None, bool]:
        """Return (folder path, complete). The path excludes the My Drive root and names shared drives by ID."""
        if not parents:
            return None, False
        names: list[str] = []
        current = parents[0]
        for _ in range(MAX_PATH_DEPTH):
            if current in self._roots:
                names.append(self._roots[current])
                return "/".join(reversed(names)), True
            meta = self._lookup(current)
            if meta is None:
                return ("/".join(reversed(names)) or None), False
            grand = meta.get("parents") or []
            if not grand:  # My Drive root
                return "/".join(reversed(names)), True
            names.append(str(meta.get("name") or current))
            current = grand[0]
        return "/".join(reversed(names)), False


def _owner(meta: Mapping[str, Any]) -> str | None:
    owners = meta.get("owners") or []
    if not owners:
        return None
    first = owners[0]
    return str(first.get("displayName") or first.get("emailAddress") or "") or None


def _size(meta: Mapping[str, Any]) -> int | None:
    raw = meta.get("size")
    return int(raw) if isinstance(raw, (str, int)) and str(raw).isdigit() else None


def _in_scope(kind: str, drive_id: str | None, meta: Mapping[str, Any]) -> bool:
    if kind == GDRIVE_COLLECTION_DRIVE:
        return meta.get("driveId") == drive_id
    if meta.get("driveId"):
        return False
    owned = bool(meta.get("ownedByMe", True))
    return owned if kind == "my-drive" else not owned


def _drive_item(
    meta: Mapping[str, Any],
    *,
    collection: str,
    resolver: PathResolver,
    handling: Mapping[str, Any],
    profile: str | None,
    drive_name: str | None,
) -> dict[str, Any]:
    parents = [str(p) for p in meta.get("parents") or []]
    path, complete = resolver.resolve(parents)
    shortcut = meta.get("shortcutDetails") or {}
    return make_item(
        platform="gdrive",
        item_id=str(meta["id"]),
        instance=GDRIVE_INSTANCE,
        name=str(meta.get("name") or meta["id"]),
        path=path,
        location={
            "parents": parents,
            "drive_id": meta.get("driveId"),
            "drive_name": drive_name,
            "path_complete": complete,
        },
        collection=collection,
        container=meta.get("driveId"),
        web_url=meta.get("webViewLink"),
        mime=meta.get("mimeType"),
        size=_size(meta),
        modified_time=meta.get("modifiedTime"),
        revision=drive_revision(meta),
        owner=_owner(meta),
        trashed=bool(meta.get("trashed")),
        shortcut_target=str(shortcut["targetId"]) if is_shortcut(meta) and shortcut.get("targetId") else None,
        profile=profile,
        cui=bool(handling["cui"]),
        markings=handling["markings"],
        source_scope=handling["source_scope"],
        join_system="gdrive",
        join_id=str(meta["id"]),
    )


def _refresh_descendants(session: ScanSession, folder_id: str, folder_path: str, seen: set[str]) -> None:
    if folder_id in seen:
        return
    seen.add(folder_id)
    for row in session.children(folder_id):
        session.set_path(row["item_id"], folder_path)
        _refresh_descendants(session, row["item_id"], f"{folder_path}/{row['name']}", seen)


def validate_gdrive_request(
    collections: Iterable[str], drive_ids: Iterable[str], *, allow_drives: Sequence[str] | None
) -> tuple[list[str], list[str]]:
    """Check requested collections and shared-drive IDs; a profile allowlist is enforced fail-closed."""
    cols = list(dict.fromkeys(collections))
    for col in cols:
        if col not in GDRIVE_COLLECTIONS:
            raise InventoryError(f"Unsupported Drive collection {col!r}; choose from {list(GDRIVE_COLLECTIONS)}")
    drives = list(dict.fromkeys(d.strip() for d in drive_ids))
    for drive_id in drives:
        if not GDRIVE_ID_RE.fullmatch(drive_id):
            raise InventoryError(f"Invalid shared-drive ID: {drive_id!r}")
    if allow_drives is not None:
        if not drives:
            drives = list(allow_drives)
        blocked = sorted(set(drives) - set(allow_drives))
        if blocked:
            raise InventoryError(f"Shared drive(s) not allowed by this profile: {', '.join(blocked)}")
    if "shared-drive" in cols and not drives:
        raise InventoryError("Shared drives need explicit IDs (--drive-id) or a profile gdrive.allow_drives list")
    if drives and "shared-drive" not in cols:
        cols.append("shared-drive")
    if not cols:
        raise InventoryError("No Drive collection requested; use --collection or a profile gdrive.collections list")
    return cols, drives


def scan_gdrive(
    bucket: CollectorBucket,
    client: DriveClient,
    *,
    collections: Iterable[str],
    drive_ids: Iterable[str] = (),
    allow_drives: Sequence[str] | None = None,
    handling: Mapping[str, Any],
    profile: str | None = None,
    full_rescan: bool = False,
    overlap_seconds: int = DEFAULT_OVERLAP_SECONDS,
    cursor_store: CursorStore | None = None,
) -> list[dict[str, Any]]:
    """Inventory Google Drive scopes. Incremental scans use the Drive changes feed through collector.cursors/v1."""
    cols, drives = validate_gdrive_request(collections, drive_ids, allow_drives=allow_drives)
    store = InventoryStore(bucket)
    cursors = cursor_store or CursorStore(bucket)
    results: list[dict[str, Any]] = []
    for col in cols:
        if col == "shared-drive":
            for drive_id in drives:
                results.append(
                    _scan_scope(
                        store,
                        cursors,
                        client,
                        kind=GDRIVE_COLLECTION_DRIVE,
                        collection=col,
                        drive_id=drive_id,
                        handling=handling,
                        profile=profile,
                        full_rescan=full_rescan,
                        overlap_seconds=overlap_seconds,
                    )
                )
        else:
            results.append(
                _scan_scope(
                    store,
                    cursors,
                    client,
                    kind=col,
                    collection=col,
                    drive_id=None,
                    handling=handling,
                    profile=profile,
                    full_rescan=full_rescan,
                    overlap_seconds=overlap_seconds,
                )
            )
    return results


def _scope_name(kind: str, drive_id: str | None) -> str:
    return f"gdrive:drive:{drive_id}" if kind == GDRIVE_COLLECTION_DRIVE else f"gdrive:{kind}"


def _scan_scope(
    store: InventoryStore,
    cursors: CursorStore,
    client: DriveClient,
    *,
    kind: str,
    collection: str,
    drive_id: str | None,
    handling: Mapping[str, Any],
    profile: str | None,
    full_rescan: bool,
    overlap_seconds: int,
) -> dict[str, Any]:
    scope = _scope_name(kind, drive_id)
    cursor_key = build_scope_key("gdrive", instance=GDRIVE_INSTANCE, drive_scope=scope)
    cursor_profile = profile or "default"
    cursor_connector = f"{INVENTORY_CURSOR_PREFIX}gdrive"
    prior = cursors.get_cursor(cursor_connector, cursor_key, profile=cursor_profile)
    use_incremental = bool(not full_rescan and prior is not None and prior.page_token and store.has_baseline(scope))

    def save(token: str | None, status: str) -> None:
        base = prior or ScopeCursor(profile=cursor_profile, connector=cursor_connector, scope_key=cursor_key)
        run_ts = utc_now_iso()
        cursors.save_cursor(
            ScopeCursor.from_dict(
                {
                    **base.to_dict(),
                    "page_token": token if token is not None else base.page_token,
                    "last_run_at": run_ts,
                    "overlap_seconds": overlap_seconds,
                    "status": status,
                }
            ),
            updated_at=run_ts,
        )

    if use_incremental:
        assert prior is not None and prior.page_token
        try:
            summary, new_token = _incremental(
                store,
                client,
                kind=kind,
                collection=collection,
                drive_id=drive_id,
                scope=scope,
                token=prior.page_token,
                handling=handling,
                profile=profile,
            )
        except _NeedsFullScan:
            summary, new_token = None, None
        else:
            if summary["scan_completeness"] == "complete" and new_token:
                save(new_token, "ok")
            else:
                save(None, "partial")
            return {**summary, "collection": collection, "drive_id": drive_id}
    summary, new_token = _full(
        store,
        client,
        kind=kind,
        collection=collection,
        drive_id=drive_id,
        scope=scope,
        handling=handling,
        profile=profile,
    )
    if summary["scan_completeness"] == "complete" and new_token:
        save(new_token, "ok")
    elif summary["scan_completeness"] != "complete":
        save(None, "partial")
    return {**summary, "collection": collection, "drive_id": drive_id}


def save_inventory_cursor(
    cursors: CursorStore,
    connector: str,
    scope_key: str,
    *,
    profile: str,
    watermark: str | None = None,
    page_token: str | None = None,
    overlap: int = DEFAULT_OVERLAP_SECONDS,
    metadata: Mapping[str, Any] | None = None,
) -> ScopeCursor:
    """Persist an inventory cursor in collector.cursors/v1; the watermark never moves backward."""
    prior = cursors.get_cursor(connector, scope_key, profile=profile)
    base = prior or ScopeCursor(profile=profile, connector=connector, scope_key=scope_key)
    run_ts = utc_now_iso()
    old = base.watermark_updated_at
    new = max([w for w in (old, watermark) if w], default=None)
    return cursors.save_cursor(
        ScopeCursor.from_dict(
            {
                **base.to_dict(),
                "watermark_updated_at": new,
                "page_token": page_token if page_token is not None else base.page_token,
                "last_run_at": run_ts,
                "overlap_seconds": overlap,
                "status": "ok",
                "metadata": {**base.metadata, **(metadata or {})},
            }
        ),
        updated_at=run_ts,
    )


class _NeedsFullScan(Exception):
    pass


def _list_query(kind: str) -> tuple[str | None, str]:
    if kind == GDRIVE_COLLECTION_DRIVE:
        return None, "drive"
    if kind == "shared-with-me":
        return "sharedWithMe = true", GDRIVE_COLLECTION_USER
    return "'me' in owners", GDRIVE_COLLECTION_USER


def _full(
    store: InventoryStore,
    client: DriveClient,
    *,
    kind: str,
    collection: str,
    drive_id: str | None,
    scope: str,
    handling: Mapping[str, Any],
    profile: str | None,
) -> tuple[dict[str, Any], str | None]:
    drive_name: str | None = None
    roots: dict[str, str] = {}
    lost = False
    if drive_id is not None:
        try:
            drive_name = str(client.get_drive(drive_id).get("name") or drive_id)
            roots[drive_id] = drive_name
        except DriveError as exc:
            if exc.status not in _LOST_STATUSES:
                return _failed(store, scope, profile, f"shared drive {drive_id}: {exc}"), None
            lost = True  # access lost: nothing is observed, so existing items become unobserved (not deleted)
    resolver = PathResolver(client, roots=roots)
    session_summary: dict[str, Any]
    token: str | None = None
    files: list[dict[str, Any]] = []
    errors: list[str] = []
    if not lost:
        try:
            token = client.start_page_token(drive_id=drive_id)  # before listing, so later changes are replayed
            query, corpora = _list_query(kind)
            for meta in client.list_files(query=query, corpora=corpora, drive_id=drive_id):
                resolver.remember(meta)
                files.append(meta)
        except DriveError as exc:
            errors.append(f"listing failed after {len(files)} files: {exc}")
    with store.session("gdrive", scope, mode="full", profile=profile) as session:
        for meta in files:
            if not _in_scope(kind, drive_id, meta):
                continue
            try:
                session.upsert(
                    _drive_item(
                        meta,
                        collection=collection,
                        resolver=resolver,
                        handling=handling,
                        profile=profile,
                        drive_name=drive_name,
                    )
                )
            except DriveError as exc:
                errors.append(f"path lookup failed for {meta['id']}: {exc}")
        for message in errors:
            session.error(message)
        session.sweep()
        session_summary = session.summary()
    session_summary["access_lost"] = lost
    return session_summary, token


def _failed(store: InventoryStore, scope: str, profile: str | None, message: str) -> dict[str, Any]:
    with store.session("gdrive", scope, mode="full", profile=profile) as session:
        session.error(message)
        return {**session.summary(), "access_lost": False}


def _incremental(
    store: InventoryStore,
    client: DriveClient,
    *,
    kind: str,
    collection: str,
    drive_id: str | None,
    scope: str,
    token: str,
    handling: Mapping[str, Any],
    profile: str | None,
) -> tuple[dict[str, Any], str | None]:
    drive_name: str | None = None
    roots: dict[str, str] = {}
    try:
        if drive_id is not None:
            drive_name = str(client.get_drive(drive_id).get("name") or drive_id)
            roots[drive_id] = drive_name
        changes, new_token = client.list_changes(token, drive_id=drive_id)
    except DriveError as exc:
        if exc.status in _STALE_TOKEN_STATUSES | _LOST_STATUSES:
            raise _NeedsFullScan from exc  # expired token or lost scope: a full pass settles which
        return _failed(store, scope, profile, f"changes feed failed: {exc}"), None
    if any(c.get("changeType") == "drive" for c in changes):
        raise _NeedsFullScan
    resolver = PathResolver(client, roots=roots)
    with store.session("gdrive", scope, mode="incremental", profile=profile) as session:
        touched_folders: dict[str, dict[str, Any]] = {}
        for change in changes:
            file_id = str(change.get("fileId") or "")
            meta = change.get("file")
            if not file_id:
                continue
            if change.get("removed") or not meta:
                session.unobserve([file_id])  # access lost or removed upstream: unobserved, never "deleted"
                continue
            if not _in_scope(kind, drive_id, meta):
                session.unobserve([file_id])
                continue
            resolver.remember(meta)
            try:
                session.upsert(
                    _drive_item(
                        meta,
                        collection=collection,
                        resolver=resolver,
                        handling=handling,
                        profile=profile,
                        drive_name=drive_name,
                    )
                )
            except DriveError as exc:
                session.error(f"path lookup failed for {file_id}: {exc}")
            if is_folder(meta):
                touched_folders[file_id] = meta
        seen: set[str] = set()
        for folder_id, meta in touched_folders.items():
            path, _complete = resolver.resolve([str(p) for p in meta.get("parents") or []])
            full = f"{path}/{meta.get('name')}" if path else str(meta.get("name") or folder_id)
            _refresh_descendants(session, folder_id, full, seen)
        return {**session.summary(), "access_lost": False}, new_token
