"""Inventory scanners for Gmail, Jira, Confluence, the local dropbox, and peer collectors (read-only, metadata only)."""

from __future__ import annotations

import os
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

from collector.bucket import CollectorBucket, assert_safe_storage_path
from collector.connectors.atlassian import AtlassianClient, AtlassianError
from collector.connectors.dropbox import is_ignored_dropbox_entry
from collector.connectors.email import EmailConnectorError, GmailWebAppClient
from collector.constants import (
    DEFAULT_OVERLAP_SECONDS,
    INVENTORY_PEER_SCOPE_PREFIX,
    INVENTORY_PLATFORMS,
    INVENTORY_SOURCE_COLLECTION,
)
from collector.cursors import (
    CursorStore,
    build_incremental_cql,
    build_incremental_jql,
    normalize_watermark_iso,
    parse_upstream_timestamp,
)
from collector.federation import PeerRegistry, PeerState, merge_item_handling, validate_peers
from collector.handling import guess_mime
from collector.instance import (
    HandlingFloor,
    ProfileConfig,
    assert_confluence_space_allowed,
    assert_jira_key_allowed,
    scope_confluence_cql,
)
from collector.inventory import (
    InventoryError,
    InventoryStore,
    ScanSession,
    make_item,
    read_peer_items,
)
from collector.inventory_scan import save_inventory_cursor

ATTACHMENT_FIELDS = "project,updated,attachment"


def _handling_kwargs(handling: Mapping[str, Any]) -> dict[str, Any]:
    return {"cui": bool(handling["cui"]), "markings": handling["markings"], "source_scope": handling["source_scope"]}


def _max_watermark(current: str | None, candidate: str | None) -> str | None:
    cand = normalize_watermark_iso(candidate)
    if cand is None:
        return current
    if current is None:
        return cand
    return max(current, cand)


def _scope_report(session: ScanSession, **extra: Any) -> dict[str, Any]:
    return {**session.summary(), **extra}


def _incremental_mode(
    store: InventoryStore,
    cursors: CursorStore,
    *,
    connector: str,
    scope: str,
    key: str,
    profile: str,
    full_rescan: bool,
) -> tuple[bool, str | None]:
    """Incremental only after a complete full scan of this scope and with a stored watermark."""
    prior = cursors.get_cursor(connector, key, profile=profile)
    if full_rescan or prior is None or not prior.watermark_updated_at or not store.has_baseline(scope):
        return False, None
    return True, prior.watermark_updated_at


# --- Gmail attachments ----------------------------------------------------------------------


def scan_gmail(
    bucket: CollectorBucket,
    client: GmailWebAppClient,
    *,
    queries: Sequence[str],
    allowed_queries: Sequence[str] | None,
    handling: Mapping[str, Any],
    profile: str | None,
    full_rescan: bool = False,
    max_messages: int = 500,
    overlap_seconds: int = DEFAULT_OVERLAP_SECONDS,
    cursor_store: CursorStore | None = None,
) -> list[dict[str, Any]]:
    """Inventory attachment names, types and sizes of messages matching each query. Bodies are never stored.

    Message IDs are immutable, so a known message is not refetched. A full scan marks attachments of messages
    that no longer match as unobserved; an incremental scan only adds messages newer than the watermark.
    """
    wanted = list(dict.fromkeys(q.strip() for q in queries if q.strip()))
    if allowed_queries is not None:
        blocked = [q for q in wanted if q not in allowed_queries]
        if blocked:
            raise InventoryError(f"Gmail query not allowed by this profile: {blocked[0]!r}")
        wanted = wanted or list(allowed_queries)
    if not wanted:
        raise InventoryError("No Gmail query: pass --email-query or set email.queries in the profile")
    store = InventoryStore(bucket)
    cursors = cursor_store or CursorStore(bucket)
    try:
        mailbox = str(client.whoami().get("emailAddress") or "") or None
    except EmailConnectorError:
        mailbox = None
    cursor_profile = profile or "default"
    reports: list[dict[str, Any]] = []
    for query in wanted:
        scope = f"gmail:{query}"
        incremental, watermark = _incremental_mode(
            store,
            cursors,
            connector="inventory:gmail",
            scope=scope,
            key=scope,
            profile=cursor_profile,
            full_rescan=full_rescan,
        )
        effective = query
        if incremental and watermark:
            after = parse_upstream_timestamp(watermark)
            assert after is not None
            effective = f"({query}) after:{int(after.timestamp()) - overlap_seconds}"
        listed: list[dict[str, Any]] = []
        errors: list[str] = []
        try:
            listed = client.search_messages(f"({effective}) has:attachment", max_results=max_messages)
        except EmailConnectorError as exc:
            errors.append(f"Gmail listing failed: {exc}")
        newest: str | None = None
        with store.session("gmail", scope, mode="incremental" if incremental else "full", profile=profile) as session:
            for ref in listed:
                mid = str(ref["id"])
                if session.has_parent(mid):
                    session.reclaim_parent(mid)
                    continue
                try:
                    msg = client.get_message(mid)
                except EmailConnectorError as exc:
                    errors.append(f"message {mid}: {exc}")
                    continue
                attachments = msg.get("attachments") or []
                for idx, att in enumerate(attachments, start=1):
                    att_id = str(att.get("att") or f"att-{idx}")
                    name = str(att.get("name") or f"attachment-{idx}.bin")
                    session.upsert(
                        make_item(
                            platform="gmail",
                            item_id=f"{mid}/{att_id}",
                            instance=mailbox,
                            name=name,
                            location={"message_id": mid, "thread_id": msg.get("thread"), "attachment_id": att_id},
                            collection=INVENTORY_SOURCE_COLLECTION,
                            container=mailbox,
                            mime=att.get("mime"),
                            size=int(att["size"]) if str(att.get("size", "")).isdigit() else None,
                            modified_time=normalize_watermark_iso(msg.get("internalDate")),
                            profile=profile,
                            join_system="gmail",
                            join_id=mid,
                            join_att=att_id,
                            parent_key=mid,
                            **_handling_kwargs(handling),
                        )
                    )
                newest = _max_watermark(newest, msg.get("internalDate"))
            if listed and len(listed) >= max_messages:
                errors.append(f"listing truncated at {max_messages} messages; raise --max-messages for a full pass")
            for message in errors:
                session.error(message)
            session.sweep()
            summary = _scope_report(session, query=query)
        if summary["scan_completeness"] == "complete":
            save_inventory_cursor(
                cursors, "inventory:gmail", scope, profile=cursor_profile, watermark=newest, overlap=overlap_seconds
            )
        reports.append(summary)
    return reports


# --- Jira attachments -----------------------------------------------------------------------


def resolve_allowed(requested: Iterable[str], allowed: Sequence[str] | None, *, label: str) -> list[str]:
    """Explicit selections must lie inside a profile allowlist; with a profile and none given, use the allowlist."""
    chosen = list(dict.fromkeys(r.strip() for r in requested if r.strip()))
    if allowed is None:
        if not chosen:
            raise InventoryError(f"No {label} selected: pass --{label.split()[0].lower()} or use a profile")
        return chosen
    if not allowed:
        raise InventoryError(f"Profile does not allow any {label}s (fail-closed)")
    if not chosen:
        return list(allowed)
    allowed_upper = {a.upper(): a for a in allowed}
    unknown = [c for c in chosen if c.upper() not in allowed_upper]
    if unknown:
        raise InventoryError(f"{label} {unknown[0]!r} is not allowed by this profile")
    return [allowed_upper[c.upper()] for c in chosen]


def scan_jira(
    bucket: CollectorBucket,
    client: AtlassianClient,
    *,
    projects: Sequence[str],
    handling: Mapping[str, Any],
    profile: str | None,
    full_rescan: bool = False,
    overlap_seconds: int = DEFAULT_OVERLAP_SECONDS,
    cursor_store: CursorStore | None = None,
) -> list[dict[str, Any]]:
    """Inventory attachments (never content) of issues in the allowed projects."""
    keys = [p.upper() for p in projects]
    store = InventoryStore(bucket)
    cursors = cursor_store or CursorStore(bucket)
    cursor_profile = profile or "default"
    reports: list[dict[str, Any]] = []
    for project in keys:
        scope = f"jira:{project}"
        incremental, watermark = _incremental_mode(
            store,
            cursors,
            connector="inventory:jira",
            scope=scope,
            key=scope,
            profile=cursor_profile,
            full_rescan=full_rescan,
        )
        jql = build_incremental_jql(
            f"project = {project}", watermark if incremental else None, overlap_seconds=overlap_seconds
        )
        errors: list[str] = []
        newest: str | None = None
        with store.session("jira", scope, mode="incremental" if incremental else "full", profile=profile) as session:
            for issue in client.inventory_jira_issues(jql, fields=ATTACHMENT_FIELDS, errors=errors):
                key = str(issue.get("key") or "")
                fields = issue.get("fields") or {}
                try:
                    assert_jira_key_allowed(key, keys, error_cls=AtlassianError)
                except AtlassianError as exc:
                    errors.append(str(exc))
                    continue
                kept: list[str] = []
                for att in fields.get("attachment") or []:
                    att_id = str(att.get("id") or "")
                    if not att_id:
                        continue
                    kept.append(att_id)
                    author = (att.get("author") or {}).get("displayName")
                    size = att.get("size")
                    session.upsert(
                        make_item(
                            platform="jira",
                            item_id=att_id,
                            instance=client.base_url,
                            name=str(att.get("filename") or att_id),
                            location={"issue_key": key, "project": project},
                            collection=INVENTORY_SOURCE_COLLECTION,
                            container=project,
                            web_url=att.get("content"),
                            mime=att.get("mimeType"),
                            size=size if type(size) is int and size >= 0 else None,
                            modified_time=normalize_watermark_iso(att.get("created")),
                            owner=str(author) if author else None,
                            profile=profile,
                            join_system="jira",
                            join_id=key,
                            join_att=att_id,
                            parent_key=key,
                            **_handling_kwargs(handling),
                        )
                    )
                session.reconcile_parent(key, kept)  # attachments removed from this issue
                newest = _max_watermark(newest, fields.get("updated"))
            for message in errors:
                session.error(message)
            session.sweep()
            summary = _scope_report(session, project=project)
        if summary["scan_completeness"] == "complete":
            save_inventory_cursor(
                cursors, "inventory:jira", scope, profile=cursor_profile, watermark=newest, overlap=overlap_seconds
            )
        reports.append(summary)
    return reports


# --- Confluence pages and attachments -------------------------------------------------------

_CONF_EXPAND = "version,space,ancestors,history,container,extensions"


def _confluence_path(page: Mapping[str, Any]) -> str | None:
    names = [str(a.get("title") or "") for a in page.get("ancestors") or []]
    return "/".join(n for n in names if n) or None


def scan_confluence(
    bucket: CollectorBucket,
    client: AtlassianClient,
    *,
    spaces: Sequence[str],
    handling: Mapping[str, Any],
    profile: str | None,
    full_rescan: bool = False,
    overlap_seconds: int = DEFAULT_OVERLAP_SECONDS,
    cursor_store: CursorStore | None = None,
) -> list[dict[str, Any]]:
    """Inventory pages and attachments in the allowed spaces; incremental scans use a `lastModified` watermark."""
    store = InventoryStore(bucket)
    cursors = cursor_store or CursorStore(bucket)
    cursor_profile = profile or "default"
    reports: list[dict[str, Any]] = []
    for space in spaces:
        assert_confluence_space_allowed(space, [space], error_cls=InventoryError)
        scope = f"confluence:{space}"
        incremental, watermark = _incremental_mode(
            store,
            cursors,
            connector="inventory:confluence",
            scope=scope,
            key=scope,
            profile=cursor_profile,
            full_rescan=full_rescan,
        )
        errors: list[str] = []
        newest: str | None = None
        rows: list[tuple[str, dict[str, Any]]] = []
        for kind in ("page", "attachment"):
            base = scope_confluence_cql(f"type = {kind}", [space], error_cls=InventoryError)
            cql = build_incremental_cql(base, watermark if incremental else None, overlap_seconds=overlap_seconds)
            rows.extend(
                (kind, row) for row in client.inventory_confluence_content(cql, expand=_CONF_EXPAND, errors=errors)
            )
        with store.session(
            "confluence", scope, mode="incremental" if incremental else "full", profile=profile
        ) as session:
            for kind, row in rows:
                content_id = str(row.get("id") or "")
                row_space = str((row.get("space") or {}).get("key") or "")
                if not content_id:
                    continue
                if row_space and row_space.upper() != space.upper():
                    errors.append(f"content {content_id} is in space {row_space!r}, not allowed scope {space!r}")
                    continue
                version = row.get("version") or {}
                when = normalize_watermark_iso(version.get("when"))
                link = (row.get("_links") or {}).get("download" if kind == "attachment" else "webui")
                web_url = None
                if link:
                    web_url = (
                        link if str(link).startswith("http") else f"{client.confluence_base}/{str(link).lstrip('/')}"
                    )
                created_by = ((row.get("history") or {}).get("createdBy") or {}).get("displayName")
                container = row.get("container") or {}
                ext = row.get("extensions") or {}
                size = ext.get("fileSize")
                session.upsert(
                    make_item(
                        platform="confluence",
                        item_id=content_id,
                        instance=client.confluence_base,
                        name=str(row.get("title") or content_id),
                        path=_confluence_path(row),
                        location={
                            "space": space,
                            "type": kind,
                            "ancestors": [str(a.get("id")) for a in row.get("ancestors") or []],
                            "page_id": str(container.get("id"))
                            if kind == "attachment" and container.get("id")
                            else None,
                        },
                        collection="page" if kind == "page" else INVENTORY_SOURCE_COLLECTION,
                        container=space,
                        web_url=web_url,
                        mime=ext.get("mediaType") if kind == "attachment" else None,
                        size=size if type(size) is int and size >= 0 else None,
                        modified_time=when,
                        revision=str(version["number"]) if version.get("number") is not None else None,
                        owner=str(created_by) if created_by else None,
                        profile=profile,
                        join_system="confluence",
                        join_id=content_id
                        if kind == "page"
                        else (str(container["id"]) if container.get("id") else None),
                        join_att=content_id if kind == "attachment" else None,
                        parent_key=str(container["id"]) if kind == "attachment" and container.get("id") else None,
                        **_handling_kwargs(handling),
                    )
                )
                newest = _max_watermark(newest, version.get("when"))
            for message in errors:
                session.error(message)
            session.sweep()
            summary = _scope_report(session, space=space)
        if summary["scan_completeness"] == "complete":
            save_inventory_cursor(
                cursors,
                "inventory:confluence",
                scope,
                profile=cursor_profile,
                watermark=newest,
                overlap=overlap_seconds,
            )
        reports.append(summary)
    return reports


# --- Local dropbox --------------------------------------------------------------------------


def scan_dropbox_inventory(
    bucket: CollectorBucket,
    roots: Sequence[Path | str],
    *,
    system: str,
    handling: Mapping[str, Any],
    profile: str | None,
) -> list[dict[str, Any]]:
    """Inventory local files by relative path (names, sizes, mtimes). File bytes are never read."""
    store = InventoryStore(bucket)
    reports: list[dict[str, Any]] = []
    for index, raw_root in enumerate(roots):
        root = assert_safe_storage_path(raw_root, error_cls=InventoryError)
        if not root.is_dir():
            raise InventoryError(f"Dropbox directory does not exist: {root}")
        found: list[tuple[str, os.stat_result]] = []
        skipped_links: list[str] = []

        def walk(current: Path, root: Path = root, found: list = found, skipped_links: list = skipped_links) -> None:
            with os.scandir(current) as entries:
                ordered = sorted(entries, key=lambda e: e.name)
            for entry in ordered:
                rel = Path(entry.path).relative_to(root).as_posix()
                if entry.is_symlink():
                    skipped_links.append(rel)
                elif is_ignored_dropbox_entry(entry.name):
                    continue
                elif entry.is_dir(follow_symlinks=False):
                    walk(Path(entry.path))
                elif entry.is_file(follow_symlinks=False):
                    found.append((rel, entry.stat(follow_symlinks=False)))

        walk(root)
        with store.session("dropbox", f"dropbox:{system}:{index}", mode="full", profile=profile) as session:
            for rel, st in found:
                name = Path(rel).name
                parent = Path(rel).parent.as_posix()
                session.upsert(
                    make_item(
                        platform="dropbox",
                        item_id=rel,
                        name=name,
                        path=None if parent == "." else parent,
                        location={"relative_path": rel},
                        collection="local-path",
                        container=system,
                        mime=guess_mime(name),
                        size=st.st_size,
                        modified_time=normalize_watermark_iso(int(st.st_mtime)),
                        profile=profile,
                        join_system=system,
                        join_id=rel,
                        **_handling_kwargs(handling),
                    )
                )
            session.sweep()
            reports.append(_scope_report(session, root_index=index, skipped_symlinks=sorted(skipped_links)))
    return reports


# --- Peer collectors (preload) --------------------------------------------------------------


def _peer_item(row: dict[str, Any], peer_id: str, floor: HandlingFloor, profile: str | None) -> dict[str, Any]:
    via = list(dict.fromkeys([peer_id, *row["via"]]))
    merged = merge_item_handling(
        floor,
        {
            "cui": row["cui"],
            "markings": row["markings"],
            "source_scope": row["source_scope"],
            "detected_banner": None,
        },
    )
    item_id, join_system = row["item_id"], row["join_system"]
    if row["instance"] is None:
        # A local path means something only on the collector that holds it: qualify it by that holder.
        item_id, join_system = f"{via[-1]}:{item_id}", None
    return make_item(
        platform=row["platform"],
        item_id=item_id,
        instance=row["instance"],
        name=row["name"],
        path=row["path"],
        location={**row["location"], "holder": via[-1]},
        collection=row["collection"],
        container=row["container"],
        web_url=row["web_url"],
        mime=row["mime"],
        size=row["size"],
        modified_time=row["modified_time"],
        revision=row["revision"],
        owner=row["owner"],
        trashed=row["trashed"],
        shortcut_target=row["shortcut_target"],
        profile=profile,
        cui=merged["cui"],
        markings=merged["markings"],
        source_scope=merged["source_scope"],
        join_system=join_system,
        join_id=row["join_id"] if join_system else None,
        join_att=row["join_att"] if join_system else None,
        parent_key=row["parent_key"],
        via=via,
    )


def scan_peers(
    bucket: CollectorBucket,
    profile: ProfileConfig,
    registry: PeerRegistry,
    *,
    full_rescan: bool = False,
    cursor_store: CursorStore | None = None,
) -> list[dict[str, Any]]:
    """Preload the inventory from peer collectors, read-only. Run this before live platform scans.

    Each peer's `index/inventory.sqlite` is read without writing to the peer. Peers are validated first
    (identity, handling floor, audience, cycles, depth). A peer whose inventory is unchanged since the
    last complete preload is skipped. Peers without an inventory are reported so an operator can run
    `collector inventory scan` there.
    """
    states: list[PeerState] = validate_peers(profile, registry, bucket.collector_id())
    store = InventoryStore(bucket)
    cursors = cursor_store or CursorStore(bucket)
    reports: list[dict[str, Any]] = []
    for state in states:
        peer_id = state.peer.collector_id
        prefix = f"{INVENTORY_PEER_SCOPE_PREFIX}{peer_id}:"
        peer_store = InventoryStore(state.bucket)
        fingerprint = peer_store.fingerprint()
        report: dict[str, Any] = {"peer": state.peer.name, "collector_id": peer_id, "platforms": []}
        if fingerprint is None:
            report["status"] = "peer_has_no_inventory"
            reports.append(report)
            continue
        prior = cursors.get_cursor("inventory:collector", f"{prefix}*", profile=profile.name)
        previous_platforms = list(prior.metadata.get("platforms", [])) if prior else []
        if (
            not full_rescan
            and prior is not None
            and prior.page_token == fingerprint
            and previous_platforms
            and all(store.has_baseline(f"{prefix}{p}") for p in previous_platforms)
        ):
            report["status"] = "unchanged"
            reports.append(report)
            continue
        by_platform: dict[str, list[dict[str, Any]]] = {p: [] for p in sorted(INVENTORY_PLATFORMS)}
        for row in read_peer_items(state.bucket):
            by_platform.setdefault(row["platform"], []).append(row)
        complete = True
        used: list[str] = []
        for platform, rows in by_platform.items():
            scope = f"{prefix}{platform}"
            if not rows and scope not in store.known_scopes(platform, prefix):
                continue
            used.append(platform)
            with store.session(platform, scope, mode="full", profile=profile.name) as session:
                for row in rows:
                    session.upsert(_peer_item(row, peer_id, profile.handling, profile.name))
                session.sweep()
                summary = session.summary()
            complete = complete and summary["scan_completeness"] == "complete"
            report["platforms"].append(summary)
        report["status"] = "scanned" if complete else "partial"
        if complete:
            save_inventory_cursor(
                cursors,
                "inventory:collector",
                f"{prefix}*",
                profile=profile.name,
                page_token=fingerprint,
                metadata={"platforms": used},
            )
        reports.append(report)
    return reports
