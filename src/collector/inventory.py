"""Read-only inventory of upstream files and their locations (metadata only, never content bytes).

The inventory is a derived, rebuildable SQLite index (`index/inventory.sqlite`) beside the lookup
catalog. `blobs/`, `receipts/` and `index/by-upstream/` stay the only source of truth, and deleting
the file loses nothing: the next full scan rebuilds it. It is excluded from backups.

Rules the store enforces:

* Identity is the durable upstream ID. A rename or move updates the location of the same row.
* Losing access is *unobserved*, never deleted. Only a complete full scan of a scope marks the
  items it did not see as unobserved, and an item stays observed while any other scope still sees it.
* Each scan is a snapshot row with `scan_completeness`; a partial scan never marks anything unobserved.
* Items carry handling markings. CUI items (including items whose collected receipt is CUI) are only
  returned to callers that set `include_cui=True`.
"""

from __future__ import annotations

import contextlib
import json
import os
import secrets
import sqlite3
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from collector.bucket import BucketError, assert_safe_storage_path, utc_now_iso
from collector.catalog import Catalog
from collector.constants import (
    CATALOG_RELATIVE,
    INVENTORY_DEFAULT_LIMIT,
    INVENTORY_MAX_LIMIT,
    INVENTORY_PLATFORMS,
    INVENTORY_RELATIVE,
    INVENTORY_SCHEMA,
    INVENTORY_STATES,
    SOURCE_SCOPES,
)
from collector.handling import sanitize_filename

if TYPE_CHECKING:
    from collector.bucket import CollectorBucket

_DDL = """
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE items (
    platform TEXT NOT NULL,
    item_id TEXT NOT NULL,
    instance TEXT,
    name TEXT NOT NULL,
    path TEXT,
    location TEXT NOT NULL,
    collection TEXT,
    container TEXT,
    web_url TEXT,
    mime TEXT,
    size INTEGER,
    modified_time TEXT,
    revision TEXT,
    owner TEXT,
    trashed INTEGER NOT NULL,
    shortcut_target TEXT,
    profile TEXT,
    cui INTEGER NOT NULL,
    markings TEXT NOT NULL,
    source_scope TEXT NOT NULL,
    join_system TEXT,
    join_id TEXT,
    join_att TEXT,
    parent_key TEXT,
    via TEXT NOT NULL,
    state TEXT NOT NULL,
    first_observed_at TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    unobserved_at TEXT,
    scan_id TEXT NOT NULL,
    PRIMARY KEY (platform, item_id)
) WITHOUT ROWID;
CREATE INDEX items_state ON items (state, platform);
CREATE INDEX items_join ON items (join_system, join_id);
CREATE INDEX items_parent ON items (platform, parent_key);
CREATE TABLE memberships (
    platform TEXT NOT NULL,
    item_id TEXT NOT NULL,
    scope TEXT NOT NULL,
    scan_id TEXT NOT NULL,
    PRIMARY KEY (platform, item_id, scope)
) WITHOUT ROWID;
CREATE INDEX memberships_scope ON memberships (platform, scope, scan_id);
CREATE TABLE scans (
    scan_id TEXT PRIMARY KEY,
    platform TEXT NOT NULL,
    scope TEXT NOT NULL,
    mode TEXT NOT NULL,
    profile TEXT,
    started_at TEXT NOT NULL,
    finished_at TEXT NOT NULL,
    scan_completeness TEXT NOT NULL,
    items_seen INTEGER NOT NULL,
    items_unobserved INTEGER NOT NULL,
    errors TEXT NOT NULL
) WITHOUT ROWID;
CREATE INDEX scans_scope ON scans (platform, scope, finished_at);
"""

_ITEM_COLUMNS = (
    "platform",
    "item_id",
    "instance",
    "name",
    "path",
    "location",
    "collection",
    "container",
    "web_url",
    "mime",
    "size",
    "modified_time",
    "revision",
    "owner",
    "trashed",
    "shortcut_target",
    "profile",
    "cui",
    "markings",
    "source_scope",
    "join_system",
    "join_id",
    "join_att",
    "parent_key",
    "via",
)
_SEARCH_COLUMNS = ("name", "path", "item_id", "container", "owner")
_FILTER_TRISTATE = ("trashed", "collected")


class InventoryError(BucketError):
    """Raised when the inventory is missing, unusable, or asked for something invalid."""


class InventoryNotReady(InventoryError):
    """The inventory file is missing or unusable. `public` is safe to show to remote-style callers (no paths)."""

    public = "inventory is not ready; run `collector inventory scan`"


def make_item(
    *,
    platform: str,
    item_id: str,
    name: str,
    instance: str | None = None,
    path: str | None = None,
    location: Mapping[str, Any] | None = None,
    collection: str | None = None,
    container: str | None = None,
    web_url: str | None = None,
    mime: str | None = None,
    size: int | None = None,
    modified_time: str | None = None,
    revision: str | None = None,
    owner: str | None = None,
    trashed: bool = False,
    shortcut_target: str | None = None,
    profile: str | None = None,
    cui: bool = False,
    markings: Iterable[str] = (),
    source_scope: str = "restricted",
    join_system: str | None = None,
    join_id: str | None = None,
    join_att: str | None = None,
    parent_key: str | None = None,
    via: Iterable[str] = (),
) -> dict[str, Any]:
    """Build one validated inventory item. `join_system`/`join_id` locate its receipt, when collected.

    For attachments, `join_id` names the parent's receipt and `join_att` the attachment inside it: an
    attachment counts as collected only when that receipt retains it.

    `via` lists the collector IDs that reported the item, nearest peer first. It is empty for an item
    observed directly upstream. Peer-reported items keep their original platform and identity.
    """
    if platform not in INVENTORY_PLATFORMS:
        raise InventoryError(f"Unsupported inventory platform: {platform!r}")
    if not isinstance(item_id, str) or not item_id.strip():
        raise InventoryError("Inventory items need a durable upstream ID")
    if source_scope not in SOURCE_SCOPES:
        raise InventoryError(f"Unsupported source_scope: {source_scope!r}")
    if size is not None and (type(size) is not int or size < 0):
        raise InventoryError(f"Invalid size for {item_id!r}: {size!r}")
    return {
        "platform": platform,
        "item_id": item_id,
        "instance": instance,
        "name": name if isinstance(name, str) and name else item_id,
        "path": path,
        "location": dict(location or {}),
        "collection": collection,
        "container": container,
        "web_url": web_url,
        "mime": mime,
        "size": size,
        "modified_time": modified_time,
        "revision": revision,
        "owner": owner,
        "trashed": bool(trashed),
        "shortcut_target": shortcut_target,
        "profile": profile,
        "cui": bool(cui),
        "markings": sorted({m.strip() for m in markings if m and m.strip()}),
        "source_scope": source_scope,
        "join_system": join_system,
        "join_id": join_id,
        "join_att": join_att,
        "parent_key": parent_key,
        "via": list(dict.fromkeys(via)),
    }


def _item_params(item: Mapping[str, Any]) -> tuple[Any, ...]:
    values = dict(item)
    values["location"] = json.dumps(item["location"], sort_keys=True, separators=(",", ":"))
    values["markings"] = json.dumps(item["markings"], separators=(",", ":"))
    values["via"] = json.dumps(item["via"], separators=(",", ":"))
    values["trashed"] = 1 if item["trashed"] else 0
    values["cui"] = 1 if item["cui"] else 0
    return tuple(values[c] for c in _ITEM_COLUMNS)


@dataclass
class ScanSession:
    """One scan of one scope. Writes happen in a single transaction committed when the session closes."""

    conn: sqlite3.Connection
    scan_id: str
    platform: str
    scope: str
    mode: str
    profile: str | None
    started_at: str
    items_seen: int = 0
    items_unobserved: int = 0
    errors: list[str] = field(default_factory=list)

    def upsert(self, item: Mapping[str, Any]) -> None:
        if item["platform"] != self.platform:
            raise InventoryError(f"Item platform {item['platform']!r} does not match scan platform {self.platform!r}")
        now = utc_now_iso()
        known = self.conn.execute(
            "SELECT instance FROM items WHERE platform = ? AND item_id = ?", (self.platform, item["item_id"])
        ).fetchone()
        if known and known[0] and item["instance"] and known[0] != item["instance"]:
            # One bucket inventories one site per platform; never merge two sites' identical IDs.
            self.error(f"identity collision for {item['item_id']!r}: {known[0]} vs {item['instance']}")
            return
        if item["via"] and self._directly_observed(item["item_id"]):
            # A peer preload never overwrites fresher direct data; it only adds its own claim.
            self._claim(item["item_id"])
            self.items_seen += 1
            return
        cols = ", ".join(_ITEM_COLUMNS)
        marks = ", ".join("?" * len(_ITEM_COLUMNS))
        updates = ", ".join(f"{c} = excluded.{c}" for c in _ITEM_COLUMNS if c not in ("platform", "item_id"))
        self.conn.execute(
            f"INSERT INTO items ({cols}, state, first_observed_at, observed_at, unobserved_at, scan_id) "  # noqa: S608
            f"VALUES ({marks}, 'observed', ?, ?, NULL, ?) "
            f"ON CONFLICT (platform, item_id) DO UPDATE SET {updates}, state = 'observed', "
            "observed_at = excluded.observed_at, unobserved_at = NULL, scan_id = excluded.scan_id",
            (*_item_params(item), now, now, self.scan_id),
        )
        self._claim(item["item_id"])
        self.items_seen += 1

    def _claim(self, item_id: str) -> None:
        self.conn.execute(
            "INSERT OR REPLACE INTO memberships (platform, item_id, scope, scan_id) VALUES (?, ?, ?, ?)",
            (self.platform, item_id, self.scope, self.scan_id),
        )

    def _directly_observed(self, item_id: str) -> bool:
        row = self.conn.execute(
            "SELECT 1 FROM items WHERE platform = ? AND item_id = ? AND via = '[]' AND state = 'observed'",
            (self.platform, item_id),
        ).fetchone()
        return row is not None

    def reclaim_parent(self, parent_key: str) -> int:
        """Keep a known parent's items observed in this scope without refetching it (immutable parents)."""
        rows = self.conn.execute(
            "SELECT item_id FROM items WHERE platform = ? AND parent_key = ? AND state = 'observed'",
            (self.platform, parent_key),
        ).fetchall()
        for (item_id,) in rows:
            self._claim(item_id)
        self.items_seen += len(rows)
        return len(rows)

    def has_parent(self, parent_key: str) -> bool:
        row = self.conn.execute(
            "SELECT 1 FROM items WHERE platform = ? AND parent_key = ? AND state = 'observed' LIMIT 1",
            (self.platform, parent_key),
        ).fetchone()
        return row is not None

    def reconcile_parent(self, parent_key: str, keep_ids: Iterable[str]) -> int:
        """After rereading one parent (issue, page, message), unobserve its items this scope no longer sees."""
        keep = set(keep_ids)
        stale = [
            row[0]
            for row in self.conn.execute(
                "SELECT i.item_id FROM items i JOIN memberships m ON m.platform = i.platform AND m.item_id = i.item_id "
                "WHERE i.platform = ? AND m.scope = ? AND i.parent_key = ?",
                (self.platform, self.scope, parent_key),
            )
            if row[0] not in keep
        ]
        return self._drop_memberships(stale)

    def children(self, parent_id: str) -> list[sqlite3.Row]:
        """Items whose recorded parents include `parent_id` (used to refresh paths below a renamed folder)."""
        self.conn.row_factory = sqlite3.Row
        try:
            return self.conn.execute(
                "SELECT item_id, name, location FROM items WHERE platform = ? AND state = 'observed' "
                "AND EXISTS (SELECT 1 FROM json_each(json_extract(items.location, '$.parents')) WHERE value = ?)",
                (self.platform, parent_id),
            ).fetchall()
        finally:
            self.conn.row_factory = None

    def set_path(self, item_id: str, path: str | None) -> None:
        self.conn.execute(
            "UPDATE items SET path = ? WHERE platform = ? AND item_id = ?", (path, self.platform, item_id)
        )

    def error(self, message: str) -> None:
        self.errors.append(message)

    def _drop_memberships(self, ids: Sequence[str]) -> int:
        affected: list[str] = []
        for item_id in ids:
            cur = self.conn.execute(
                "DELETE FROM memberships WHERE platform = ? AND item_id = ? AND scope = ?",
                (self.platform, item_id, self.scope),
            )
            if cur.rowcount:
                affected.append(item_id)
        return self._unobserve_orphans(affected)

    def _unobserve_orphans(self, ids: Sequence[str]) -> int:
        changed = 0
        now = utc_now_iso()
        for item_id in ids:
            cur = self.conn.execute(
                "UPDATE items SET state = 'unobserved', unobserved_at = ? "
                "WHERE platform = ? AND item_id = ? AND state = 'observed' "
                "AND NOT EXISTS (SELECT 1 FROM memberships m WHERE m.platform = items.platform "
                "AND m.item_id = items.item_id)",
                (now, self.platform, item_id),
            )
            changed += cur.rowcount
        self.items_unobserved += changed
        return changed

    def unobserve(self, ids: Iterable[str]) -> int:
        """Mark items this scope no longer sees (for example a change-feed removal) as unobserved."""
        return self._drop_memberships(list(dict.fromkeys(ids)))

    def sweep(self) -> int:
        """After a complete full scan, mark items this scope did not see as unobserved. No-op otherwise."""
        if self.mode != "full" or self.errors:
            return 0
        stale = [
            row[0]
            for row in self.conn.execute(
                "SELECT item_id FROM memberships WHERE platform = ? AND scope = ? AND scan_id != ?",
                (self.platform, self.scope, self.scan_id),
            )
        ]
        return self._drop_memberships(stale)

    @property
    def completeness(self) -> str:
        return "partial" if self.errors else "complete"

    def summary(self) -> dict[str, Any]:
        return {
            "scan_id": self.scan_id,
            "platform": self.platform,
            "scope": self.scope,
            "mode": self.mode,
            "scan_completeness": self.completeness,
            "items_seen": self.items_seen,
            "items_unobserved": self.items_unobserved,
            "errors": list(self.errors),
        }


class InventoryStore:
    """Private SQLite inventory beside the lookup catalog."""

    def __init__(self, bucket: CollectorBucket) -> None:
        self.bucket = bucket

    @property
    def path(self) -> Path:
        return self.bucket.root / INVENTORY_RELATIVE

    # -- file lifecycle ---------------------------------------------------------

    def _safe_path(self) -> Path:
        return assert_safe_storage_path(self.path)

    def exists(self) -> bool:
        return self._safe_path().exists()

    def _create(self, target: Path) -> None:
        target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(target.parent, 0o700)
        tmp = target.with_name(f".{target.name}.tmp.{os.getpid()}")
        tmp.unlink(missing_ok=True)
        os.close(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600))
        try:
            with contextlib.closing(sqlite3.connect(tmp)) as conn, conn:
                conn.executescript(_DDL)
                conn.executemany(
                    "INSERT INTO meta (key, value) VALUES (?, ?)",
                    [("schema", INVENTORY_SCHEMA), ("created_at", utc_now_iso())],
                )
            os.chmod(tmp, 0o600)
            if target.is_symlink():
                raise BucketError(f"Refusing to overwrite symlinked inventory path: {target}")
            os.replace(tmp, target)
        finally:
            tmp.unlink(missing_ok=True)

    def _usable(self, target: Path) -> bool:
        try:
            with contextlib.closing(sqlite3.connect(f"{target.as_uri()}?mode=ro", uri=True)) as conn:
                meta = dict(conn.execute("SELECT key, value FROM meta").fetchall())
                conn.execute("SELECT 1 FROM items LIMIT 1").fetchall()
                conn.execute("SELECT 1 FROM memberships LIMIT 1").fetchall()
                conn.execute("SELECT 1 FROM scans LIMIT 1").fetchall()
        except sqlite3.Error:
            return False
        return meta.get("schema") == INVENTORY_SCHEMA

    def ensure(self) -> Path:
        """Create the inventory if it is missing or unusable (it is derived data, so a rescan rebuilds it)."""
        target = self._safe_path()
        if target.exists() and not self._usable(target):
            if target.is_symlink() or not target.is_file():
                raise InventoryError(f"Refusing non-regular inventory path: {target}")
            target.unlink()
        if not target.exists():
            self._create(target)
        return target

    # -- scans ------------------------------------------------------------------

    @contextlib.contextmanager
    def session(
        self, platform: str, scope: str, *, mode: str = "full", profile: str | None = None
    ) -> Iterator[ScanSession]:
        if platform not in INVENTORY_PLATFORMS:
            raise InventoryError(f"Unsupported inventory platform: {platform!r}")
        if mode not in {"full", "incremental"}:
            raise InventoryError(f"Unsupported scan mode: {mode!r}")
        target = self.ensure()
        conn = sqlite3.connect(target, timeout=30, isolation_level=None)
        started = utc_now_iso()
        session = ScanSession(
            conn=conn,
            scan_id=f"scan-{started.replace('-', '').replace(':', '')}-{secrets.token_hex(4)}",
            platform=platform,
            scope=scope,
            mode=mode,
            profile=profile,
            started_at=started,
        )
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield session
            conn.execute(
                "INSERT INTO scans (scan_id, platform, scope, mode, profile, started_at, finished_at, "
                "scan_completeness, items_seen, items_unobserved, errors) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    session.scan_id,
                    platform,
                    scope,
                    mode,
                    profile,
                    started,
                    utc_now_iso(),
                    session.completeness,
                    session.items_seen,
                    session.items_unobserved,
                    json.dumps(session.errors),
                ),
            )
            conn.execute(
                "INSERT INTO meta (key, value) VALUES ('generation', '1') "
                "ON CONFLICT (key) DO UPDATE SET value = CAST(value AS INTEGER) + 1"
            )
            conn.execute("COMMIT")
            os.chmod(target, 0o600)
        except BaseException:
            with contextlib.suppress(sqlite3.Error):
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def known_scopes(self, platform: str, prefix: str) -> list[str]:
        """Scopes of a platform that completed a full scan and start with `prefix` (to notice lost scopes)."""
        target = self._safe_path()
        if not target.exists() or not self._usable(target):
            return []
        with contextlib.closing(sqlite3.connect(f"{target.as_uri()}?mode=ro", uri=True)) as conn:
            rows = conn.execute(
                "SELECT DISTINCT scope FROM scans WHERE platform = ? AND mode = 'full' "
                "AND scan_completeness = 'complete' AND substr(scope, 1, ?) = ? ORDER BY scope",
                (platform, len(prefix), prefix),
            ).fetchall()
        return [r[0] for r in rows]

    def retire_scope(self, platform: str, scope: str) -> int:
        """Forget a scope that is no longer wanted or reachable: items only it saw become unobserved.

        Its scan history is dropped, so the scope has no baseline and a later scan starts with a full pass.
        """
        target = self.ensure()
        changed = 0
        now = utc_now_iso()
        with contextlib.closing(sqlite3.connect(target, timeout=30, isolation_level=None)) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                ids = [
                    r[0]
                    for r in conn.execute(
                        "SELECT item_id FROM memberships WHERE platform = ? AND scope = ?", (platform, scope)
                    )
                ]
                conn.execute("DELETE FROM memberships WHERE platform = ? AND scope = ?", (platform, scope))
                for item_id in ids:
                    changed += conn.execute(
                        "UPDATE items SET state = 'unobserved', unobserved_at = ? "
                        "WHERE platform = ? AND item_id = ? AND state = 'observed' "
                        "AND NOT EXISTS (SELECT 1 FROM memberships m WHERE m.platform = items.platform "
                        "AND m.item_id = items.item_id)",
                        (now, platform, item_id),
                    ).rowcount
                conn.execute("DELETE FROM scans WHERE platform = ? AND scope = ?", (platform, scope))
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
        return changed

    def fingerprint(self) -> str | None:
        """`<created_at>:<generation>`; changes with every committed scan, so peers can skip an unchanged inventory."""
        target = self._safe_path()
        if not target.exists() or not self._usable(target):
            return None
        with contextlib.closing(sqlite3.connect(f"{target.as_uri()}?mode=ro", uri=True)) as conn:
            meta = dict(conn.execute("SELECT key, value FROM meta").fetchall())
        return f"{meta.get('created_at', '')}:{meta.get('generation', '0')}"

    def last_full_scan_at(self, scope: str) -> str | None:
        """When the last complete full scan of this scope finished (UTC ISO-8601), or None."""
        target = self._safe_path()
        if not target.exists() or not self._usable(target):
            return None
        with contextlib.closing(sqlite3.connect(f"{target.as_uri()}?mode=ro", uri=True)) as conn:
            row = conn.execute(
                "SELECT MAX(finished_at) FROM scans "
                "WHERE scope = ? AND mode = 'full' AND scan_completeness = 'complete'",
                (scope,),
            ).fetchone()
        return row[0] if row else None

    def has_baseline(self, scope: str) -> bool:
        """True when a complete full scan of this scope is recorded (required before trusting a cursor)."""
        target = self._safe_path()
        if not target.exists() or not self._usable(target):
            return False
        with contextlib.closing(sqlite3.connect(f"{target.as_uri()}?mode=ro", uri=True)) as conn:
            row = conn.execute(
                "SELECT 1 FROM scans WHERE scope = ? AND mode = 'full' AND scan_completeness = 'complete' LIMIT 1",
                (scope,),
            ).fetchone()
        return row is not None


# -- queries --------------------------------------------------------------------


def _escape_like(text: str) -> str:
    return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def read_peer_items(bucket: CollectorBucket) -> Iterator[dict[str, Any]]:
    """Read another collector's inventory rows read-only, without touching its catalog or any of its files.

    Yields observed, metadata-only rows in stable order. An absent or unusable inventory yields nothing.
    """
    store = InventoryStore(bucket)
    path = store._safe_path()
    if not path.exists() or not store._usable(path):
        return
    with contextlib.closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True)) as conn:
        conn.row_factory = sqlite3.Row
        for row in conn.execute("SELECT * FROM items WHERE state = 'observed' ORDER BY platform, item_id"):
            yield {
                **{c: row[c] for c in _ITEM_COLUMNS if c not in ("location", "markings", "via", "trashed", "cui")},
                "location": json.loads(row["location"]),
                "markings": json.loads(row["markings"]),
                "via": json.loads(row["via"]),
                "trashed": bool(row["trashed"]),
                "cui": bool(row["cui"]),
            }


def _validate_paging(limit: int, offset: int) -> None:
    if type(limit) is not int or not 1 <= limit <= INVENTORY_MAX_LIMIT:
        raise InventoryError(f"limit must be an integer between 1 and {INVENTORY_MAX_LIMIT}")
    if type(offset) is not int or offset < 0:
        raise InventoryError("offset must be a non-negative integer")


@contextlib.contextmanager
def _open_for_query(bucket: CollectorBucket) -> Iterator[sqlite3.Connection]:
    store = InventoryStore(bucket)
    path = store._safe_path()
    if not path.exists():
        raise InventoryNotReady(f"No inventory at {path}; run `collector inventory scan` first")
    if not store._usable(path):
        raise InventoryNotReady(f"Inventory at {path} is unusable; run `collector inventory scan --full-rescan`")
    catalog = Catalog(bucket)
    if catalog.status()["state"] != "current":
        catalog.reindex()
    catalog_path = assert_safe_storage_path(bucket.root / CATALOG_RELATIVE)
    conn = sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("ATTACH DATABASE ? AS cat", (f"{catalog_path.as_uri()}?mode=ro",))
        yield conn
    finally:
        conn.close()


_SELECT = """
SELECT i.*, r.receipt_id AS collected, COALESCE(r.cui, 0) AS receipt_cui, s.scan_completeness AS scan_completeness
FROM items i
LEFT JOIN (
    SELECT system, upstream_id, MAX(receipt_id) AS receipt_id, MAX(cui) AS cui
    FROM cat.receipts WHERE is_latest = 1 GROUP BY system, upstream_id
) r ON r.system = i.join_system AND r.upstream_id = i.join_id
LEFT JOIN scans s ON s.scan_id = i.scan_id
"""  # noqa: S608 - fixed text, no interpolated input


def _row_to_item(row: sqlite3.Row, collected: str | None) -> dict[str, Any]:
    cui = bool(row["cui"]) or bool(row["receipt_cui"])
    return {
        "platform": row["platform"],
        "item_id": row["item_id"],
        "instance": row["instance"],
        "name": row["name"],
        "path": row["path"],
        "location": json.loads(row["location"]),
        "collection": row["collection"],
        "container": row["container"],
        "web_url": row["web_url"],
        "mime": row["mime"],
        "size": row["size"],
        "modified_time": row["modified_time"],
        "revision": row["revision"],
        "owner": row["owner"],
        "trashed": bool(row["trashed"]),
        "shortcut_target": row["shortcut_target"],
        "profile": row["profile"],
        "handling": {
            "cui": cui,
            "markings": json.loads(row["markings"]),
            "source_scope": row["source_scope"],
        },
        "via": json.loads(row["via"]),
        "state": row["state"],
        "observed_at": row["observed_at"],
        "first_observed_at": row["first_observed_at"],
        "unobserved_at": row["unobserved_at"],
        "parent_key": row["parent_key"],
        "scan_id": row["scan_id"],
        "scan_completeness": row["scan_completeness"],
        "collected": collected,
    }


class _CollectedResolver:
    """Decide which receipt covers an item; attachments count only when the parent receipt retains them."""

    def __init__(self, bucket: CollectorBucket) -> None:
        self._bucket = bucket
        self._attachments: dict[str, list[dict[str, Any]]] = {}

    def __call__(self, row: sqlite3.Row) -> str | None:
        receipt_id = row["collected"]
        if receipt_id is None or row["join_att"] is None:
            return receipt_id
        if receipt_id not in self._attachments:
            try:
                self._attachments[receipt_id] = self._bucket.get_receipt(receipt_id)["attachments"]
            except BucketError:
                self._attachments[receipt_id] = []
        safe = sanitize_filename(row["name"])
        for att in self._attachments[receipt_id]:
            if att["attachment_id"] == row["join_att"]:
                return receipt_id
            if row["size"] is not None and att["filename"] == safe and att["byte_length"] == row["size"]:
                return receipt_id
        return None


def list_items(
    bucket: CollectorBucket,
    *,
    platform: str | None = None,
    q: str | None = None,
    collection: str | None = None,
    container: str | None = None,
    mime: str | None = None,
    state: str | None = None,
    profile: str | None = None,
    trashed: bool | None = None,
    collected: bool | None = None,
    limit: int = INVENTORY_DEFAULT_LIMIT,
    offset: int = 0,
    include_cui: bool = False,
) -> dict[str, Any]:
    """Return one page of inventory items. CUI items are hidden unless `include_cui` is set."""
    _validate_paging(limit, offset)
    if platform is not None and platform not in INVENTORY_PLATFORMS:
        raise InventoryError(f"Unsupported platform filter: {platform!r}")
    if state is not None and state not in INVENTORY_STATES:
        raise InventoryError(f"state must be one of {sorted(INVENTORY_STATES)}")
    clauses: list[str] = []
    params: list[Any] = []
    for column, value in (
        ("i.platform", platform),
        ("i.collection", collection),
        ("i.container", container),
        ("i.mime", mime),
        ("i.state", state),
        ("i.profile", profile),
    ):
        if value is not None:
            clauses.append(f"{column} = ?")
            params.append(value)
    if trashed is not None:
        clauses.append("i.trashed = ?")
        params.append(1 if trashed else 0)
    if collected:
        clauses.append("r.receipt_id IS NOT NULL")
    if q is not None and q.strip():
        needle = f"%{_escape_like(q.strip())}%"
        clauses.append("(" + " OR ".join(f"i.{c} LIKE ? ESCAPE '\\'" for c in _SEARCH_COLUMNS) + ")")
        params.extend([needle] * len(_SEARCH_COLUMNS))
    if not include_cui:
        clauses.append("i.cui = 0 AND COALESCE(r.cui, 0) = 0")
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    order = "ORDER BY i.platform, i.name COLLATE NOCASE, i.item_id"
    resolve = _CollectedResolver(bucket)
    with _open_for_query(bucket) as conn:
        if collected is None:
            total = conn.execute(f"SELECT COUNT(*) FROM ({_SELECT} {where})", params).fetchone()[0]  # noqa: S608
            rows = conn.execute(f"{_SELECT} {where} {order} LIMIT ? OFFSET ?", [*params, limit, offset]).fetchall()  # noqa: S608
            items = [_row_to_item(r, resolve(r)) for r in rows]
        else:  # attachment coverage is decided per row, so filter before paging
            everything = conn.execute(f"{_SELECT} {where} {order}", params).fetchall()  # noqa: S608
            matched = [(r, resolve(r)) for r in everything]
            matched = [(r, c) for r, c in matched if (c is not None) == collected]
            total = len(matched)
            items = [_row_to_item(r, c) for r, c in matched[offset : offset + limit]]
    return {
        "schema": INVENTORY_SCHEMA,
        "total": total,
        "limit": limit,
        "offset": offset,
        "next_offset": offset + limit if offset + limit < total else None,
        "items": items,
    }


def get_item(
    bucket: CollectorBucket, platform: str, item_id: str, *, include_cui: bool = False
) -> dict[str, Any] | None:
    """Return one item by durable ID, or None (also when it is CUI and the caller may not see it)."""
    if platform not in INVENTORY_PLATFORMS:
        raise InventoryError(f"Unsupported platform: {platform!r}")
    with _open_for_query(bucket) as conn:
        row = conn.execute(f"{_SELECT} WHERE i.platform = ? AND i.item_id = ?", (platform, item_id)).fetchone()  # noqa: S608
    if row is None:
        return None
    item = _row_to_item(row, _CollectedResolver(bucket)(row))
    if item["handling"]["cui"] and not include_cui:
        return None
    return item


def format_item_line(item: Mapping[str, Any]) -> str:
    """One human-readable line shared by the CLI and other text surfaces."""
    flags = [item["state"]]
    if item["trashed"]:
        flags.append("trashed")
    if item["handling"]["cui"]:
        flags.append("cui")
    if item["via"]:
        flags.append("via=" + ",".join(item["via"]))
    where = item["path"] or item["container"] or "-"
    return "\t".join(
        [
            f"{item['platform']}:{item['item_id']}",
            item["name"],
            where,
            item["mime"] or "-",
            str(item["size"]) if item["size"] is not None else "-",
            item["modified_time"] or "-",
            item["collected"] or "-",
            ",".join(flags),
        ]
    )
