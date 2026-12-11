"""Federation: peer registry, self-description manifest, and read-only sync from other collector instances.

A collector can record items held by other collectors (its peers) without re-collecting every upstream.
Peers are read, never written: the parent keeps its own cursor and never touches a peer's bucket or state.
"""

from __future__ import annotations

import dataclasses
import json
import stat
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from collector.bucket import (
    BucketError,
    CollectorBucket,
    StoredReceipt,
    assert_safe_storage_path,
    blob_is_retained,
    canonical_json_bytes,
    ensure_private_directory,
    federated_item_key,
    read_regular_file_bytes,
    receipt_is_retained,
    receipt_upstream_key,
    utc_now_iso,
    validate_via_chain,
    write_private_bytes,
)
from collector.changes import read_all_changes
from collector.config import ConfigError
from collector.constants import (
    COLLECTOR_ID_RE,
    DEFAULT_FEDERATION_MAX_DEPTH,
    FEDERATION_CONNECTOR,
    FEDERATION_CURSOR_SCOPE_PREFIX,
    MANIFEST_SCHEMA,
    MAX_FEDERATION_DEPTH_LIMIT,
    PEER_MODES,
    PEERS_LOCAL_TEMPLATE,
    PEERS_SCHEMA,
    PROFILE_NAME_RE,
    SOURCE_SCOPE_RANK,
    SOURCE_SCOPES,
)
from collector.cursors import CursorStore, ScopeCursor
from collector.instance import HandlingFloor, ProfileConfig, read_private_json_file, resolve_profile_path


class FederationError(ConfigError):
    """Raised when a peer registry, manifest, or federated item violates the federation contract."""


@dataclass(frozen=True)
class PeerConfig:
    name: str
    collector_id: str
    locator: Path
    mode: str


@dataclass(frozen=True)
class PeerRegistry:
    path: Path | None
    peers: tuple[PeerConfig, ...]
    max_depth: int = DEFAULT_FEDERATION_MAX_DEPTH
    accept_audiences: tuple[str, ...] = ()


@dataclass(frozen=True)
class PeerState:
    peer: PeerConfig
    bucket: CollectorBucket
    manifest: dict[str, Any]


def peers_config_path(profile: ProfileConfig) -> Path:
    if profile.instance_root is None:
        raise FederationError(f"Profile {profile.name!r} has no instance root")
    return profile.instance_root / PEERS_LOCAL_TEMPLATE.format(profile=profile.name)


def _paths_overlap(a: Path, b: Path) -> bool:
    return a == b or a in b.parents or b in a.parents


def check_peer_locator(root: Path, *, own_paths: tuple[Path, ...] = ()) -> None:
    """Apply the bucket safety checks (symlink, traversal, permission, Git tracking) to a peer bucket path."""
    for own in own_paths:
        if _paths_overlap(root, own):
            raise FederationError(f"Peer locator {root} overlaps this collector's own storage ({own})")
    try:
        st = root.stat(follow_symlinks=False)
    except OSError as exc:
        raise FederationError(f"Peer locator {root} is not readable: {exc}") from exc
    if not stat.S_ISDIR(st.st_mode):
        raise FederationError(f"Peer locator {root} must be a directory (symlinks are refused)")
    if st.st_mode & (stat.S_IRWXG | stat.S_IRWXO):
        raise FederationError(f"Peer locator {root} must have 0700 permissions (run: chmod 700 {root})")
    try:
        ensure_private_directory(root)
    except BucketError as exc:
        raise FederationError(str(exc)) from exc
    marker = root / "collector-bucket.json"
    if marker.is_symlink() or not marker.is_file():
        raise FederationError(f"Peer locator {root} is not a collector bucket (collector-bucket.json missing)")


def _positive_int(value: Any, field_name: str) -> int:
    if type(value) is not int or not (1 <= value <= MAX_FEDERATION_DEPTH_LIMIT):
        raise FederationError(f"{field_name} must be an integer between 1 and {MAX_FEDERATION_DEPTH_LIMIT}")
    return value


def parse_peer_registry(payload: Mapping[str, Any], *, instance_root: Path, path: Path | None = None) -> PeerRegistry:
    if payload.get("schema") != PEERS_SCHEMA:
        raise FederationError(f"Unsupported peers schema: {payload.get('schema')!r} (expected {PEERS_SCHEMA})")
    raw_peers = payload.get("peers", {})
    if not isinstance(raw_peers, dict):
        raise FederationError("peers must be an object keyed by peer name")
    max_depth = _positive_int(payload.get("max_depth", DEFAULT_FEDERATION_MAX_DEPTH), "max_depth")
    raw_aud = payload.get("accept_audiences", [])
    if not isinstance(raw_aud, list) or not all(isinstance(a, str) and a.strip() for a in raw_aud):
        raise FederationError("accept_audiences must be a list of non-empty strings")
    peers: list[PeerConfig] = []
    seen_ids: set[str] = set()
    seen_paths: list[Path] = []
    for name, spec in raw_peers.items():
        if not isinstance(name, str) or not PROFILE_NAME_RE.fullmatch(name):
            raise FederationError(f"Invalid peer name: {name!r}")
        if not isinstance(spec, dict):
            raise FederationError(f"Peer {name!r} must be an object")
        cid = spec.get("collector_id")
        if not isinstance(cid, str) or not COLLECTOR_ID_RE.fullmatch(cid):
            raise FederationError(f"Peer {name!r} collector_id is invalid: {cid!r}")
        mode = spec.get("mode", "reference")
        if mode not in PEER_MODES:
            raise FederationError(f"Peer {name!r} mode must be one of {sorted(PEER_MODES)}")
        if cid in seen_ids:
            raise FederationError(f"Peer {name!r} duplicates collector_id {cid}")
        seen_ids.add(cid)
        try:
            locator = resolve_profile_path(
                instance_root, spec.get("locator"), field_name=f"peers.{name}.locator", enforce_private=False
            )
        except ConfigError as exc:
            raise FederationError(str(exc)) from exc
        for other in seen_paths:
            if _paths_overlap(locator, other):
                raise FederationError(f"Peer {name!r} locator overlaps another peer locator")
        seen_paths.append(locator)
        peers.append(PeerConfig(name=name, collector_id=cid, locator=locator, mode=str(mode)))
    return PeerRegistry(
        path=path,
        peers=tuple(sorted(peers, key=lambda p: p.name)),
        max_depth=max_depth,
        accept_audiences=tuple(dict.fromkeys(a.strip() for a in raw_aud)),
    )


def load_peer_registry(profile: ProfileConfig, *, explicit_path: Path | str | None = None) -> PeerRegistry:
    """Load config/peers.<profile>.local.json (0600); a missing file means no peers."""
    if profile.instance_root is None:
        raise FederationError(f"Profile {profile.name!r} has no instance root")
    path = assert_safe_storage_path(
        Path(explicit_path) if explicit_path is not None else peers_config_path(profile), error_cls=FederationError
    )
    if not path.exists() and not path.is_symlink():
        return PeerRegistry(path=path, peers=())
    payload = read_private_json_file(path)
    return parse_peer_registry(payload, instance_root=profile.instance_root, path=path)


# --- Manifest (collector.manifest/v1) ---

_MANIFEST_KEYS = {
    "schema",
    "collector_id",
    "generated_at",
    "profile",
    "audience",
    "handling",
    "scope",
    "bucket",
    "change_feed",
    "federation",
    "peers",
}


def _is_str_list(value: Any) -> bool:
    return isinstance(value, list) and all(isinstance(v, str) for v in value)


def validate_manifest(doc: Any) -> dict[str, Any]:
    """Validate a collector.manifest/v1 document against every contract invariant."""
    if not isinstance(doc, dict) or set(doc.keys()) != _MANIFEST_KEYS:
        raise FederationError("Manifest keys mismatch")
    if doc["schema"] != MANIFEST_SCHEMA:
        raise FederationError(f"Unsupported manifest schema: {doc['schema']!r}")
    if not isinstance(doc["collector_id"], str) or not COLLECTOR_ID_RE.fullmatch(doc["collector_id"]):
        raise FederationError(f"Invalid manifest collector_id: {doc['collector_id']!r}")
    for key in ("generated_at", "profile", "audience"):
        if not isinstance(doc[key], str) or not doc[key]:
            raise FederationError(f"Invalid manifest {key}")
    handling = doc["handling"]
    if (
        not isinstance(handling, dict)
        or set(handling) != {"source_scope", "cui", "markings"}
        or handling["source_scope"] not in SOURCE_SCOPES
        or type(handling["cui"]) is not bool
        or not _is_str_list(handling["markings"])
    ):
        raise FederationError("Invalid manifest handling")
    scope = doc["scope"]
    scope_keys = {"systems", "instances", "jira_allow_projects", "confluence_allow_spaces"}
    if not isinstance(scope, dict) or set(scope) != scope_keys or not all(_is_str_list(scope[k]) for k in scope_keys):
        raise FederationError("Invalid manifest scope")
    stats = doc["bucket"]
    stat_keys = {"receipts", "upstream_items", "reference_receipts", "blobs"}
    if not isinstance(stats, dict) or set(stats) != stat_keys or not all(
        type(stats[k]) is int and stats[k] >= 0 for k in stat_keys
    ):
        raise FederationError("Invalid manifest bucket stats")
    feed = doc["change_feed"]
    if not isinstance(feed, dict) or set(feed) != {"latest_seq"} or type(feed["latest_seq"]) is not int:
        raise FederationError("Invalid manifest change_feed")
    fed = doc["federation"]
    if (
        not isinstance(fed, dict)
        or set(fed) != {"depth", "reachable_collector_ids"}
        or type(fed["depth"]) is not int
        or fed["depth"] < 0
        or not _is_str_list(fed["reachable_collector_ids"])
        or not all(COLLECTOR_ID_RE.fullmatch(c) for c in fed["reachable_collector_ids"])
    ):
        raise FederationError("Invalid manifest federation block")
    if not isinstance(doc["peers"], list):
        raise FederationError("Invalid manifest peers")
    for peer in doc["peers"]:
        if (
            not isinstance(peer, dict)
            or not {"name", "collector_id", "mode"} <= set(peer)
            or set(peer) - {"name", "collector_id", "mode", "locator"}
            or not COLLECTOR_ID_RE.fullmatch(str(peer["collector_id"]))
            or peer["mode"] not in PEER_MODES
        ):
            raise FederationError(f"Invalid manifest peer entry: {peer!r}")
    return doc


def read_published_manifest(bucket: CollectorBucket) -> dict[str, Any]:
    path = bucket.published_manifest_path
    if not path.is_file():
        raise FederationError(
            f"Bucket {bucket.root} has not published a manifest; "
            "run `collector manifest` (or `collector sync`) for its profile"
        )
    try:
        raw = read_regular_file_bytes(path, error_cls=FederationError)
        return validate_manifest(json.loads(raw.decode("utf-8")))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise FederationError(f"Invalid published manifest in {path}: {exc}") from exc


def assert_handling_not_downgraded(parent: HandlingFloor, child: Mapping[str, Any], *, label: str) -> None:
    """Fail closed unless the parent's handling floor is at least as strict as the child's."""
    if SOURCE_SCOPE_RANK[parent.source_scope] < SOURCE_SCOPE_RANK[child["source_scope"]]:
        raise FederationError(
            f"{label}: source_scope {child['source_scope']!r} exceeds this profile's {parent.source_scope!r}"
        )
    if child["cui"] and not parent.cui:
        raise FederationError(f"{label}: CUI handling exceeds this profile's non-CUI declaration")
    missing = sorted(set(child["markings"]) - set(parent.markings))
    if missing:
        raise FederationError(f"{label}: markings not covered by this profile: {', '.join(missing)}")


def merge_item_handling(floor: HandlingFloor, item: Mapping[str, Any]) -> dict[str, Any]:
    """Combine an item's handling with this profile's floor, only ever toward stricter handling."""
    scope = max(floor.source_scope, item["source_scope"], key=lambda s: SOURCE_SCOPE_RANK[s])
    return {
        "cui": bool(floor.cui or item["cui"]),
        "markings": list(dict.fromkeys([*floor.markings, *item["markings"]])),
        "detected_banner": item["detected_banner"],
        "source_scope": scope,
    }


def open_peer(
    peer: PeerConfig, *, own_paths: tuple[Path, ...] = ()
) -> tuple[CollectorBucket, str]:
    """Open a peer bucket read-only (no initialize, no lock) after the locator checks; return it with its id."""
    check_peer_locator(peer.locator, own_paths=own_paths)
    bucket = CollectorBucket(peer.locator, enforce_private=False)
    try:
        actual = bucket.peek_collector_id()
    except BucketError as exc:
        raise FederationError(str(exc)) from exc
    if actual is None:
        raise FederationError(
            f"Peer {peer.name!r} bucket has no collector_id yet; "
            "run `collector manifest` (or `collector sync`) for its profile"
        )
    if actual != peer.collector_id:
        raise FederationError(
            f"Peer {peer.name!r} collector_id mismatch: registry {peer.collector_id}, bucket {actual}"
        )
    return bucket, actual


def _own_paths(profile: ProfileConfig) -> tuple[Path, ...]:
    return (profile.bucket_dir, profile.state_dir, profile.outbox_dir)


def validate_peers(profile: ProfileConfig, registry: PeerRegistry, own_id: str) -> list[PeerState]:
    """Validate every declared peer: locator safety, identity, handling/audience floor, cycles, and depth."""
    states: list[PeerState] = []
    for peer in registry.peers:
        if peer.collector_id == own_id:
            raise FederationError(f"Peer {peer.name!r} is this collector itself (cycle)")
        bucket, cid = open_peer(peer, own_paths=_own_paths(profile))
        manifest = read_published_manifest(bucket)
        if manifest["collector_id"] != cid:
            raise FederationError(f"Peer {peer.name!r} manifest collector_id does not match its bucket")
        label = f"Peer {peer.name!r}"
        assert_handling_not_downgraded(profile.handling, manifest["handling"], label=label)
        if manifest["audience"] != profile.audience and manifest["audience"] not in registry.accept_audiences:
            raise FederationError(
                f"{label}: audience {manifest['audience']!r} is not this profile's audience "
                f"({profile.audience!r}) or listed in accept_audiences"
            )
        downstream = {cid, *manifest["federation"]["reachable_collector_ids"]}
        if own_id in downstream or own_id in {p["collector_id"] for p in manifest["peers"]}:
            raise FederationError(f"{label}: peer graph cycle (peer already federates from this collector)")
        if manifest["federation"]["depth"] + 1 > registry.max_depth:
            raise FederationError(f"{label}: federation depth exceeds max_depth={registry.max_depth}")
        states.append(PeerState(peer=peer, bucket=bucket, manifest=manifest))
    return states


def build_manifest(
    bucket: CollectorBucket,
    profile: ProfileConfig,
    registry: PeerRegistry,
    *,
    include_locators: bool = False,
) -> dict[str, Any]:
    """Describe this collector: identity, handling floor, declared scope, stats, feed position, and peers."""
    own_id = bucket.collector_id()
    states = validate_peers(profile, registry, own_id)
    receipts = bucket.iter_receipts()
    latest = bucket.iter_receipts(latest_only=True)
    events = read_all_changes(bucket)
    blob_count = sum(1 for p in bucket.blobs_dir.glob("*/*") if p.is_file() and not p.is_symlink())
    reachable = sorted(
        {s.peer.collector_id for s in states}
        | {c for s in states for c in s.manifest["federation"]["reachable_collector_ids"]}
    )
    peers_doc: list[dict[str, Any]] = []
    for st in states:
        entry: dict[str, Any] = {"name": st.peer.name, "collector_id": st.peer.collector_id, "mode": st.peer.mode}
        if include_locators:
            entry["locator"] = str(st.peer.locator)
        peers_doc.append(entry)
    return validate_manifest(
        {
            "schema": MANIFEST_SCHEMA,
            "collector_id": own_id,
            "generated_at": utc_now_iso(),
            "profile": profile.name,
            "audience": profile.audience,
            "handling": profile.handling.to_dict(),
            "scope": {
                "systems": sorted({r["origin"]["system"] for r in latest}),
                "instances": sorted({r["origin"]["instance"] for r in latest if r["origin"]["instance"]}),
                "jira_allow_projects": list(profile.jira_allow_projects),
                "confluence_allow_spaces": list(profile.confluence_allow_spaces),
            },
            "bucket": {
                "receipts": len(receipts),
                "upstream_items": len(latest),
                "reference_receipts": sum(1 for r in receipts if not receipt_is_retained(r)),
                "blobs": blob_count,
            },
            "change_feed": {"latest_seq": events[-1]["seq"] if events else 0},
            "federation": {
                "depth": (1 + max(s.manifest["federation"]["depth"] for s in states)) if states else 0,
                "reachable_collector_ids": reachable,
            },
            "peers": peers_doc,
        }
    )


def publish_manifest(bucket: CollectorBucket, profile: ProfileConfig, registry: PeerRegistry) -> dict[str, Any]:
    """Write the manifest into this bucket (index/manifest.json) so parents can read it; returns the document.

    The in-bucket copy carries peer locators so a parent can follow reference chains; it stays inside the
    private (0700/0600) bucket. `collector manifest` prints it without locators unless asked.
    """
    doc = build_manifest(bucket, profile, registry, include_locators=True)
    write_private_bytes(bucket.published_manifest_path, canonical_json_bytes(doc))
    return doc


# --- Sync (origin.connector = "collector") ---


def _mirror_ref(peer_bucket: CollectorBucket, bucket: CollectorBucket, ref: Mapping[str, Any]) -> dict[str, Any]:
    if not blob_is_retained(ref):
        raise FederationError(
            "peer holds only a reference for this blob; use reference mode or peer the retaining collector"
        )
    data = peer_bucket.read_blob(dict(ref))  # verifies sha256 and length against the peer's receipt
    stored = bucket.store_blob_bytes(data, filename=ref["filename"], mime=ref["mime"])
    if stored["sha256"] != ref["sha256"]:
        raise FederationError(f"Mirrored blob digest mismatch for {ref['sha256']}")
    extras = {k: ref[k] for k in ("role", "attachment_id") if k in ref}
    return {**extras, **stored}


def _federated_refs(
    receipt: Mapping[str, Any], *, mode: str, peer_bucket: CollectorBucket, bucket: CollectorBucket
) -> tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]]]:
    def convert(ref: Mapping[str, Any]) -> dict[str, Any]:
        if mode == "mirror":
            return _mirror_ref(peer_bucket, bucket, ref)
        return {**ref, "retained": False}

    return (
        convert(receipt["artifact"]),
        [convert(r) for r in receipt["renditions"]],
        [convert(a) for a in receipt["attachments"]],
    )


def import_peer_receipt(
    bucket: CollectorBucket,
    profile: ProfileConfig,
    registry: PeerRegistry,
    state: PeerState,
    receipt: Mapping[str, Any],
    *,
    own_id: str,
    event: Mapping[str, Any],
) -> StoredReceipt:
    """Record one peer receipt as a federated receipt; origin is preserved and the via chain extended."""
    peer = state.peer
    peer_via = list(receipt.get("via", []))
    if own_id in {hop["collector_id"] for hop in peer_via}:
        raise FederationError(f"Receipt {receipt['receipt_id']} already passed through this collector (via cycle)")
    via = [{"collector_id": peer.collector_id, "receipt_id": receipt["receipt_id"]}, *peer_via]
    if len(via) > registry.max_depth:
        raise FederationError(f"via chain length {len(via)} exceeds max_depth={registry.max_depth}")
    try:
        validate_via_chain(via)
    except BucketError as exc:
        raise FederationError(str(exc)) from exc

    origin = dict(receipt["origin"])
    federated_source = origin["connector"] == FEDERATION_CONNECTOR
    origin_connector = receipt["federation"]["origin_connector"] if federated_source else origin["connector"]
    origin["connector"] = FEDERATION_CONNECTOR

    artifact, renditions, attachments = _federated_refs(
        receipt, mode=peer.mode, peer_bucket=state.bucket, bucket=bucket
    )
    metadata: dict[str, Any] = {"federated_from": {"collector_id": peer.collector_id, "seq": event["seq"]}}
    if peer.mode == "reference" and event["classification"] != "initial":
        # No local bytes to diff: carry the peer's own materiality classification forward.
        probe = {"origin": origin, "federation": {"origin_connector": origin_connector}, "via": via}
        if bucket.get_upstream_index(receipt_upstream_key(probe)) is not None:
            metadata["diff"] = {
                "classification": event["classification"],
                "changed_fields": event["changed_fields"],
                "changed_sections": event["changed_sections"],
            }
    return bucket.record_federated(
        origin=origin,
        federation={"mode": peer.mode, "origin_connector": origin_connector},
        via=via,
        artifact=artifact,
        renditions=renditions,
        attachments=attachments,
        handling=merge_item_handling(profile.handling, receipt["handling"]),
        metadata=metadata,
        scan_completeness=receipt["scan_completeness"],
        source_event=(peer.collector_id, event["seq"]),
    )


def _peer_scope_key(peer: PeerConfig) -> str:
    return f"{FEDERATION_CURSOR_SCOPE_PREFIX}{peer.collector_id}"


def sync_peer(
    bucket: CollectorBucket,
    profile: ProfileConfig,
    registry: PeerRegistry,
    state: PeerState,
    *,
    own_id: str,
) -> dict[str, Any]:
    """Pull one peer's change feed (read-only) from this collector's own cursor; stop at the first bad item."""
    peer = state.peer
    store = CursorStore(bucket)
    scope_key = _peer_scope_key(peer)
    cursor = store.get_cursor(FEDERATION_CONNECTOR, scope_key, profile=profile.name)
    since = int(cursor.page_cursor) if cursor is not None and cursor.page_cursor else 0
    events = read_all_changes(state.bucket)
    latest_seq = events[-1]["seq"] if events else 0
    if latest_seq < since:
        raise FederationError(
            f"Peer {peer.name!r} change feed regressed (latest seq {latest_seq} < cursor {since}); refusing to sync"
        )

    stored: list[StoredReceipt] = []
    errors: list[dict[str, Any]] = []
    last_ok = since
    for event in (e for e in events if e["seq"] > since):
        try:
            receipt = state.bucket.get_receipt(event["receipt_id"])
            stored.append(
                import_peer_receipt(bucket, profile, registry, state, receipt, own_id=own_id, event=event)
            )
        except (BucketError, FederationError) as exc:
            errors.append({"seq": event["seq"], "receipt_id": event["receipt_id"], "error": str(exc)})
            break
        last_ok = event["seq"]

    run_ts = utc_now_iso()
    base = cursor or ScopeCursor(profile=profile.name, connector=FEDERATION_CONNECTOR, scope_key=scope_key)
    store.save_cursor(
        dataclasses.replace(
            base,
            page_cursor=str(last_ok),
            last_run_at=run_ts,
            last_batch_size=len(stored),
            last_created_count=sum(1 for s in stored if s.created),
            status="partial" if errors else "ok",
        ),
        updated_at=run_ts,
    )
    return {
        "peer": peer.name,
        "collector_id": peer.collector_id,
        "mode": peer.mode,
        "from_seq": since,
        "through_seq": last_ok,
        "created_receipts": [s.receipt["receipt_id"] for s in stored if s.created],
        "unchanged_receipts": [s.receipt["receipt_id"] for s in stored if not s.created],
        "errors": errors,
    }


def sync_peers(
    bucket: CollectorBucket,
    profile: ProfileConfig,
    *,
    registry: PeerRegistry | None = None,
    peer_names: list[str] | None = None,
) -> dict[str, Any]:
    """Validate all peers (fail closed on cycles/handling), pull the selected ones, and republish the manifest."""
    active = registry or load_peer_registry(profile)
    bucket.initialize()
    own_id = bucket.collector_id()
    states = validate_peers(profile, active, own_id)
    if peer_names:
        unknown = sorted(set(peer_names) - {s.peer.name for s in states})
        if unknown:
            raise FederationError(f"Unknown peer(s): {', '.join(unknown)}")
    results = [
        sync_peer(bucket, profile, active, st, own_id=own_id)
        for st in states
        if not peer_names or st.peer.name in peer_names
    ]
    publish_manifest(bucket, profile, active)
    return {
        "collector_id": own_id,
        "peers": results,
        "error_count": sum(len(r["errors"]) for r in results),
    }


def probe_peers(bucket: CollectorBucket, profile: ProfileConfig, registry: PeerRegistry) -> list[dict[str, Any]]:
    """Report each peer's identity, feed position, and pending event count without pulling anything."""
    own_id = bucket.collector_id()
    store = CursorStore(bucket)
    rows: list[dict[str, Any]] = []
    for st in validate_peers(profile, registry, own_id):
        cursor = store.get_cursor(FEDERATION_CONNECTOR, _peer_scope_key(st.peer), profile=profile.name)
        since = int(cursor.page_cursor) if cursor is not None and cursor.page_cursor else 0
        latest = read_all_changes(st.bucket)
        latest_seq = latest[-1]["seq"] if latest else 0
        rows.append(
            {
                "peer": st.peer.name,
                "collector_id": st.peer.collector_id,
                "mode": st.peer.mode,
                "audience": st.manifest["audience"],
                "latest_seq": latest_seq,
                "cursor_seq": since,
                "pending_events": max(0, latest_seq - since),
            }
        )
    return rows



# --- Discovery and resolution ---


def _peer_buckets_of(bucket: CollectorBucket, registry: PeerRegistry | None) -> list[tuple[str, CollectorBucket]]:
    """Peers of a bucket as (collector_id, bucket): the registry for our own, the published manifest otherwise."""
    entries: list[tuple[str, Path]] = []
    if registry is not None:
        entries = [(p.collector_id, p.locator) for p in registry.peers]
    else:
        manifest = read_published_manifest(bucket)
        entries = [(p["collector_id"], Path(p["locator"])) for p in manifest["peers"] if "locator" in p]
    found: list[tuple[str, CollectorBucket]] = []
    for cid, locator in entries:
        check_peer_locator(assert_safe_storage_path(locator, error_cls=FederationError))
        peer_bucket = CollectorBucket(locator, enforce_private=False)
        if peer_bucket.peek_collector_id() != cid:
            raise FederationError(f"Peer at {locator} does not carry collector_id {cid}")
        found.append((cid, peer_bucket))
    return found


def item_key(holder_id: str, receipt: Mapping[str, Any]) -> str:
    """Key identifying an item across all collectors: same for the leaf receipt and every reference to it."""
    federation = receipt.get("federation")
    if federation:
        return federated_item_key(federation["origin_connector"], receipt["origin"], receipt["via"][-1]["collector_id"])
    return federated_item_key(receipt["origin"]["connector"], receipt["origin"], holder_id)


def _reference_row(holder_id: str, receipt: Mapping[str, Any], bucket_root: Path | None) -> dict[str, Any]:
    origin = receipt["origin"]
    federation = receipt.get("federation")
    return {
        "collector_id": holder_id,
        "receipt_id": receipt["receipt_id"],
        "retained": receipt_is_retained(receipt),
        "locator": str(bucket_root) if bucket_root is not None else None,
        "item_key": item_key(holder_id, receipt),
        "origin": {
            "connector": federation["origin_connector"] if federation else origin["connector"],
            "system": origin["system"],
            "instance": origin["instance"],
            "upstream_id": origin["upstream_id"],
            "upstream_version": origin["upstream_version"],
            "locator": origin["locator"],
        },
        "sha256": receipt["artifact"]["sha256"],
        "filename": receipt["artifact"]["filename"],
        "handling": receipt["handling"],
        "via": receipt.get("via", []),
    }


def _matches(holder_id: str, receipt: Mapping[str, Any], needle: str) -> bool:
    origin = receipt["origin"]
    if needle == item_key(holder_id, receipt) or needle == receipt["receipt_id"]:
        return True
    haystack = (
        origin["system"],
        origin["upstream_id"],
        origin["locator"],
        receipt["artifact"]["filename"],
        receipt["artifact"]["sha256"],
    )
    return any(needle.lower() in str(field).lower() for field in haystack)


def locate(
    bucket: CollectorBucket,
    profile: ProfileConfig,
    query: str,
    *,
    registry: PeerRegistry | None = None,
    max_depth: int | None = None,
) -> list[dict[str, Any]]:
    """Find references to items by upstream key, receipt id, SHA-256, or a text fragment, even when bytes are remote.

    Searches this bucket and walks every reachable peer (each visited once at its shortest distance, depth-limited).
    """
    needle = query.strip()
    if not needle:
        raise FederationError("locate requires a non-empty query")
    active = registry or load_peer_registry(profile)
    limit = max_depth if max_depth is not None else active.max_depth
    own_id = bucket.collector_id()
    results: list[dict[str, Any]] = []
    visited: set[str] = {own_id}
    # Breadth-first so each collector is reached by its shortest path and the depth limit never hides it.
    queue: list[tuple[str, CollectorBucket, int, PeerRegistry | None]] = [(own_id, bucket, 0, active)]
    while queue:
        holder_id, holder_bucket, depth, reg = queue.pop(0)
        root = None if holder_id == own_id else holder_bucket.root
        for receipt in holder_bucket.iter_receipts(latest_only=True):
            if _matches(holder_id, receipt, needle):
                results.append(_reference_row(holder_id, receipt, root))
        if depth >= limit:
            continue
        for peer_id, peer_bucket in _peer_buckets_of(holder_bucket, reg):
            if peer_id not in visited:
                visited.add(peer_id)
                queue.append((peer_id, peer_bucket, depth + 1, None))
    return sorted(results, key=lambda r: (r["item_key"], not r["retained"], r["collector_id"], r["receipt_id"]))


def resolve(
    bucket: CollectorBucket,
    profile: ProfileConfig,
    receipt_id: str,
    *,
    registry: PeerRegistry | None = None,
    max_depth: int | None = None,
) -> dict[str, Any]:
    """Walk a receipt's `via` chain to the nearest collector that retains the bytes."""
    active = registry or load_peer_registry(profile)
    limit = max_depth if max_depth is not None else active.max_depth
    own_id = bucket.collector_id()
    holder_id, holder_bucket, reg = own_id, bucket, active
    current_id = receipt_id
    hops: list[dict[str, str]] = []
    visited: set[str] = set()
    for _ in range(limit + 1):
        if holder_id in visited:
            raise FederationError(f"Resolution cycle at collector {holder_id}")
        visited.add(holder_id)
        receipt = holder_bucket.get_receipt(current_id)
        if receipt_is_retained(receipt):
            blob_path = holder_bucket.root / receipt["artifact"]["blob_path"]
            return {
                "collector_id": holder_id,
                "receipt_id": receipt["receipt_id"],
                "locator": str(holder_bucket.root) if holder_id != own_id else None,
                "blob_path": str(blob_path),
                "receipt": receipt,
                "hops": hops,
            }
        next_hop = receipt["via"][0]
        peers = dict(_peer_buckets_of(holder_bucket, reg))
        if next_hop["collector_id"] not in peers:
            raise FederationError(
                f"Collector {holder_id} no longer lists peer {next_hop['collector_id']} needed to resolve {current_id}"
            )
        hops.append({"collector_id": holder_id, "receipt_id": current_id})
        holder_id, holder_bucket, reg = next_hop["collector_id"], peers[next_hop["collector_id"]], None
        current_id = next_hop["receipt_id"]
    raise FederationError(f"Resolution exceeded max_depth={limit} for {receipt_id}")
