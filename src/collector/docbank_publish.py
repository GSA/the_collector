"""Publish retained collector items into a docbank vault through its public HTTP API (docs/docbank-publish.md).

The publisher is a generic plug-in, distinct from the Librarian drop. It keeps durable state per upstream key and
file, reconciles with the vault before every write, and never assumes the target is fresh: provenance that already
exists in the vault (from an earlier run, lost state, or another writer) is adopted instead of written again.
"""

from __future__ import annotations

import collections
import fcntl
import hashlib
import json
import os
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from collector.bucket import (
    BucketError,
    CollectorBucket,
    assert_safe_storage_path,
    blob_is_retained,
    canonical_json_bytes,
    receipt_is_retained,
    receipt_upstream_key,
    utc_now_iso,
    write_private_bytes,
)
from collector.changes import ack_consumer, load_consumer_state, read_all_changes, validate_consumer_name
from collector.constants import (
    DOCBANK_DEFAULT_POLICY_MODE,
    DOCBANK_DEFAULT_PRIMARY_MODE,
    DOCBANK_HOLD_REASONS,
    DOCBANK_HOLDS_DIRNAME,
    DOCBANK_HOLDS_SCHEMA,
    DOCBANK_MAX_PROVENANCE_BYTES,
    DOCBANK_PARENT_PATH_RE,
    DOCBANK_POLICY_MODES,
    DOCBANK_SOURCE_KIND,
    DOCBANK_STATE_CHECKPOINT_WRITES,
    DOCBANK_STATE_DIRNAME,
    DOCBANK_STATE_SCHEMA,
    SOURCE_SCOPE_RANK,
    UTC_ISO_RE,
)
from collector.docbank_client import DocbankClient, DocbankError, DocbankTransportError, Node, safe_mime
from collector.docbank_primary import select_primary, validate_primary_mode
from collector.evidence_batch import assert_bucket_matches_profile, floor_violations, resolve_window
from collector.export import safe_segment
from collector.handling import sanitize_filename
from collector.instance import HandlingFloor, ProfileConfig

_WRITE_RETRIES = 3
_IDENTITY_CONFLICT = (
    "conflicting primary-file identity; use a new --consumer and an empty target to change --primary-mode"
)


class PublishError(BucketError):
    """Raised when a publish run must stop (fails closed; completed files stay recorded)."""


@dataclass(frozen=True)
class FileSpec:
    receipt_id: str
    upstream_key: str
    tag: str
    ref: Mapping[str, Any]
    original_path: str
    item_dir: str
    path: str
    seq: int = 0

    @property
    def description(self) -> str:
        return f"{self.receipt_id}#{self.tag}"


@dataclass
class Report:
    created: int = 0
    revised: int = 0
    adopted: int = 0
    moved: int = 0
    unchanged: int = 0
    skipped_partial: int = 0
    skipped_unresolved_references: int = 0
    skipped_no_files: int = 0
    skipped_trashed: int = 0
    skipped_older: int = 0
    held: int = 0
    held_reasons: dict[str, int] = field(default_factory=dict)
    holds_released: int = 0
    holds_superseded: int = 0
    holds_outstanding: int = 0
    blocked: list[dict[str, str]] = field(default_factory=list)
    actions: list[dict[str, str]] = field(default_factory=list)


def _state_dir(bucket: CollectorBucket) -> Path:
    return assert_safe_storage_path(bucket.root / "state" / DOCBANK_STATE_DIRNAME)


def _state_path(bucket: CollectorBucket, consumer: str) -> Path:
    return assert_safe_storage_path(_state_dir(bucket) / f"{validate_consumer_name(consumer)}.json")


@contextmanager
def _run_lock(bucket: CollectorBucket, consumer: str) -> Iterator[None]:
    directory = _state_dir(bucket)
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(directory, 0o700)
    lock_path = assert_safe_storage_path(directory / f".{validate_consumer_name(consumer)}.lock")
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0), 0o600)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise PublishError(f"Another docbank publish run holds consumer {consumer!r}") from exc
        yield
    finally:
        os.close(fd)


def load_publish_state(bucket: CollectorBucket, consumer: str) -> dict[str, Any]:
    path = _state_path(bucket, consumer)
    if not path.exists():
        return {"schema": DOCBANK_STATE_SCHEMA, "consumer": consumer, "vault_id": None, "items": {}}
    if path.is_symlink() or not path.is_file():
        raise PublishError(f"Refusing non-regular publish state file: {path}")
    try:
        loaded = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise PublishError(f"Corrupt publish state {path}: {exc}") from exc
    if (
        not isinstance(loaded, dict)
        or loaded.get("schema") != DOCBANK_STATE_SCHEMA
        or loaded.get("consumer") != consumer
        or not isinstance(loaded.get("items"), dict)
    ):
        raise PublishError(f"Unsupported publish state in {path}")
    return loaded


def recorded_primary_mode(state: Mapping[str, Any]) -> str:
    """The primary mode a consumer's publish state was written under (`prose` when none is recorded)."""
    return state.get("primary_mode", DOCBANK_DEFAULT_PRIMARY_MODE)


def bind_primary_mode(state: dict[str, Any], consumer: str, primary_mode: str, *, existed: bool) -> None:
    """Pin the consumer's state to one primary mode; refuse to reuse state recorded under another.

    State written before the mode existed, and state of the default mode, carry no `primary_mode` key (so default
    state files are unchanged). A recorded or implied mode that differs from the requested one is a conflict, even
    when no file is recorded yet, because the cursor may already have moved past events chosen under that mode.
    """
    recorded = recorded_primary_mode(state)
    if existed and recorded != primary_mode:
        raise PublishError(
            f"Publish state for consumer {consumer!r} was written with --primary-mode {recorded}, not {primary_mode}; "
            "use a new --consumer and an empty target to change the primary mode"
        )
    if primary_mode == DOCBANK_DEFAULT_PRIMARY_MODE:
        state.pop("primary_mode", None)
    else:
        state["primary_mode"] = primary_mode


def save_publish_state(bucket: CollectorBucket, consumer: str, state: Mapping[str, Any]) -> None:
    write_private_bytes(_state_path(bucket, consumer), canonical_json_bytes(dict(state)))


# -- durable policy holds (docs/docbank-policy-holds.md) ----------------------------------------------------------
def _holds_path(bucket: CollectorBucket, consumer: str) -> Path:
    directory = assert_safe_storage_path(bucket.root / "state" / DOCBANK_HOLDS_DIRNAME)
    return assert_safe_storage_path(directory / f"{validate_consumer_name(consumer)}.json")


def policy_reasons(owner: str, floor: HandlingFloor, handling: Mapping[str, Any]) -> list[str]:
    """Reason codes (`<owner>-source-scope|cui|markings`) for how `handling` exceeds `floor`; carries no values.

    Mirrors `floor_violations`, which words the same comparisons for the refuse-mode error.
    """
    codes: list[str] = []
    if SOURCE_SCOPE_RANK[handling["source_scope"]] > SOURCE_SCOPE_RANK[floor.source_scope]:
        codes.append(f"{owner}-source-scope")
    if handling["cui"] and not floor.cui:
        codes.append(f"{owner}-cui")
    if set(handling["markings"]) - set(floor.markings):
        codes.append(f"{owner}-markings")
    return codes


def load_holds(bucket: CollectorBucket, consumer: str, events: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Read the consumer's hold records (upstream key -> {seq, receipt_id, reasons, held_at}); fail closed if invalid.

    Every record must name a change event of the same item and receipt, so a record never points at history the
    feed does not hold.
    """
    path = _holds_path(bucket, consumer)
    if not os.path.lexists(path):
        return {}
    if path.is_symlink() or not path.is_file():
        raise PublishError(f"Refusing non-regular hold state file: {path}")
    try:
        loaded = json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise PublishError(f"Corrupt hold state {path}: {exc}") from exc
    if (
        not isinstance(loaded, dict)
        or set(loaded) != {"schema", "consumer", "items"}
        or loaded["schema"] != DOCBANK_HOLDS_SCHEMA
        or loaded["consumer"] != consumer
        or not isinstance(loaded["items"], dict)
    ):
        raise PublishError(f"Unsupported hold state in {path}")
    by_seq = {event["seq"]: event for event in events}
    for key, record in loaded["items"].items():
        reasons = record.get("reasons") if isinstance(record, dict) else None
        event = by_seq.get(record.get("seq")) if isinstance(record, dict) else None
        if (
            not isinstance(record, dict)
            or set(record) != {"seq", "receipt_id", "reasons", "held_at"}
            or event is None
            or event["upstream_key"] != key
            or event["receipt_id"] != record["receipt_id"]
            or not isinstance(reasons, list)
            or not reasons
            or reasons != sorted(set(reasons))
            or not set(reasons) <= DOCBANK_HOLD_REASONS
            or not isinstance(record["held_at"], str)
            or not UTC_ISO_RE.fullmatch(record["held_at"])
        ):
            raise PublishError(f"Invalid hold record {key!r} in {path}; refusing to continue")
    return dict(loaded["items"])


def save_holds(bucket: CollectorBucket, consumer: str, holds: Mapping[str, Any]) -> None:
    payload = {"schema": DOCBANK_HOLDS_SCHEMA, "consumer": consumer, "items": dict(sorted(holds.items()))}
    write_private_bytes(_holds_path(bucket, consumer), canonical_json_bytes(payload))


def _count_held(report: Report, reasons: list[str]) -> None:
    report.held += 1
    for code in reasons:
        report.held_reasons[code] = report.held_reasons.get(code, 0) + 1


def normalize_parent_path(raw: str) -> str:
    parent = raw.rstrip("/") or "/"
    if not DOCBANK_PARENT_PATH_RE.fullmatch(parent) or any(seg in (".", "..") for seg in parent.split("/")):
        raise PublishError(f"--parent-path must be an absolute path without '.', '..' or empty segments: {raw!r}")
    return parent


def plan_files(
    receipt: Mapping[str, Any], parent_path: str, seq: int = 0, primary_mode: str = DOCBANK_DEFAULT_PRIMARY_MODE
) -> list[FileSpec]:
    """The files one receipt publishes at change-event `seq`: its primary (per `primary_mode`) plus attachments."""
    origin = receipt["origin"]
    key = receipt_upstream_key(receipt)
    leaf = f"{safe_segment(origin['upstream_id'])}--{key[:12]}"
    item_dir = f"{parent_path.rstrip('/')}/{safe_segment(origin['system'])}/{leaf}"
    specs: list[FileSpec] = []
    primary = select_primary(receipt, primary_mode)
    if primary is not None:
        specs.append(
            FileSpec(
                receipt["receipt_id"],
                key,
                "primary",
                primary,
                origin["locator"],
                item_dir,
                f"{item_dir}/{sanitize_filename(primary['filename'])}",
                seq,
            )
        )
    attachments = [att for att in receipt["attachments"] if blob_is_retained(att)]
    by_id = collections.Counter(att["attachment_id"] for att in attachments)
    by_name = collections.Counter((att["attachment_id"], att["filename"]) for att in attachments)
    for att in attachments:
        att_id, filename = att["attachment_id"], att["filename"]
        tag = f"att-{att_id}"
        leaf_tag = hashlib.sha256(att_id.encode("utf-8")).hexdigest()[:8]
        if by_id[att_id] > 1:
            # One attachment id carrying several files: filename (and, for equal names, the bytes) tell them apart.
            name_tag = hashlib.sha256(filename.encode("utf-8")).hexdigest()[:8]
            tag = f"{tag}~{name_tag}"
            leaf_tag = f"{leaf_tag}-{name_tag}"
            if by_name[(att_id, filename)] > 1:
                tag = f"{tag}~{att['sha256'][:8]}"
                leaf_tag = f"{leaf_tag}-{att['sha256'][:8]}"
        specs.append(
            FileSpec(
                receipt["receipt_id"],
                key,
                tag,
                att,
                f"{origin['locator']}#{tag}",
                item_dir,
                f"{item_dir}/attachments/{safe_segment(att_id)}-{leaf_tag}--{sanitize_filename(filename)}",
                seq,
            )
        )
    return specs


def _provenance(spec: FileSpec, supersedes: str | None) -> dict[str, str]:
    fact = {
        "source_kind": DOCBANK_SOURCE_KIND,
        "source_description": spec.description,
        "original_path": spec.original_path,
    }
    if supersedes is not None:
        fact["supersedes"] = supersedes
    if len(json.dumps(fact, separators=(",", ":"))) > DOCBANK_MAX_PROVENANCE_BYTES:
        raise DocbankError(422, "validation", f"provenance for {spec.description} exceeds the header limit")
    return fact


def _history_ids(bucket: CollectorBucket, upstream_key: str) -> list[str]:
    index = assert_safe_storage_path(bucket.upstream_index_dir / f"{upstream_key}.json")
    if not index.is_file():
        return []
    return [h["receipt_id"] for h in json.loads(index.read_text(encoding="utf-8")).get("history", [])]


def fact_parts(description: str) -> tuple[str, str]:
    """Split `<receipt_id>#<tag>` at the first `#` (a receipt id never contains one), so tags may contain `#`."""
    receipt_id, _, tag = description.partition("#")
    return receipt_id, tag


def _pick(versions: list[dict[str, Any]]) -> dict[str, Any]:
    return sorted(versions, key=lambda v: (v["active"], v["observed_at"]))[-1]


class _Publisher:
    def __init__(
        self,
        bucket: CollectorBucket,
        client: DocbankClient,
        consumer: str,
        state: dict[str, Any],
        *,
        dry_run: bool,
        last_seq: Mapping[str, int] | None = None,
        item_events: Mapping[str, list[tuple[int, str]]] | None = None,
        primary_mode: str = DOCBANK_DEFAULT_PRIMARY_MODE,
    ) -> None:
        self.primary_mode = primary_mode
        self.last_seq = last_seq or {}
        self.item_events = item_events or {}
        self.bucket = bucket
        self.client = client
        self.consumer = consumer
        self.state = state
        self.dry_run = dry_run
        self.report = Report()
        self._writes_since_save = 0

    # -- state -------------------------------------------------------------------------------------------------
    def _file_state(self, spec: FileSpec) -> dict[str, Any] | None:
        return self.state["items"].get(spec.upstream_key, {}).get("files", {}).get(spec.tag)

    def _record(self, spec: FileSpec, *, node_id: int, version_id: str, identity: str, sha256: str, path: str) -> None:
        if self.dry_run:
            return
        files = self.state["items"].setdefault(spec.upstream_key, {"files": {}})["files"]
        files[spec.tag] = {
            "receipt_id": spec.receipt_id,
            "node_id": node_id,
            "content_version_id": version_id,
            "fact_identity": identity,
            "sha256": sha256,
            "path": path,
        }
        self._touched()

    def _touched(self) -> None:
        """Count one state change and persist state once the checkpoint threshold is reached."""
        if self.dry_run:
            return
        self._writes_since_save += 1
        if self._writes_since_save >= DOCBANK_STATE_CHECKPOINT_WRITES:
            self.checkpoint()

    def checkpoint(self) -> None:
        if not self.dry_run:
            save_publish_state(self.bucket, self.consumer, self.state)
            self._writes_since_save = 0

    def _note(self, spec: FileSpec, action: str) -> None:
        if self.dry_run:
            row = {"receipt_id": spec.receipt_id, "tag": spec.tag, "action": action, "path": spec.path}
            self.report.actions.append(row)

    def _block(self, spec: FileSpec, reason: str) -> None:
        self.report.blocked.append({"receipt_id": spec.receipt_id, "tag": spec.tag, "reason": reason})

    # -- vault reads -------------------------------------------------------------------------------------------
    def _existing_fact(self, spec: FileSpec) -> dict[str, Any] | None:
        found = self.client.find_versions(DOCBANK_SOURCE_KIND, spec.description)
        return _pick(found) if found else None

    def _active_fact(self, node_id: int, tag: str) -> dict[str, Any] | None:
        """The newest active collector fact for exactly this file tag on the node: what a revision must supersede."""
        try:
            facts = self.client.node_facts(node_id)
        except DocbankError as exc:
            if exc.status == 404:
                return None
            raise
        for fact in facts:
            if (
                fact["source_kind"] == DOCBANK_SOURCE_KIND
                and fact["active"]
                and fact_parts(fact["source_description"])[1] == tag
            ):
                return fact
        return None

    def _order(self, spec: FileSpec, active: Mapping[str, Any]) -> str:
        """How this change event relates to the vault's active fact for the file, by change-feed order.

        `same`: the active fact is this receipt. `older`: the active fact's receipt was observed at a later event
        than this one, so publishing would roll the vault back. `newer`: this event follows the active fact, which
        includes a genuine reobservation of earlier content (the same receipt reused after a different one).
        """
        published = fact_parts(active["source_description"])[0]
        if published == spec.receipt_id:
            return "same"
        return "older" if self.last_seq.get(published, 0) > spec.seq else "newer"

    def _predecessor(self, spec: FileSpec) -> tuple[int, str] | str | None:
        """The (node_id, fact identity) this file's new revision supersedes.

        Returns None for a new item, or "older_than_published" when the vault already holds a later event.
        Recorded state and receipt-history lookups only locate candidate nodes; the identity to supersede and the
        ordering are always read back from the vault, because another writer or an earlier run may have revised the
        node since.
        """
        recorded = self._file_state(spec)
        node_ids: list[int] = [recorded["node_id"]] if recorded is not None else []
        for other in reversed(_history_ids(self.bucket, spec.upstream_key)):
            if other == spec.receipt_id:
                continue
            hit = self.client.find_versions(DOCBANK_SOURCE_KIND, f"{other}#{spec.tag}")
            if hit:
                node_id = _pick(hit)["node_id"]
                if node_id not in node_ids:
                    node_ids.append(node_id)
                break
        for node_id in node_ids:
            active = self._active_fact(node_id, spec.tag)
            if active is None:
                continue
            if self._order(spec, active) != "newer":
                return "older_than_published"
            return node_id, active["identity"]
        return None

    def _newer_event_published(self, spec: FileSpec) -> bool:
        """True when the vault already holds any file of a later event of this item (item-level change-feed order).

        A replayed old window must not create a file that a later event no longer has (a removed attachment), nor a
        second node for a file a later event renamed. Only receipts that differ from `spec`'s are consulted.
        """
        for seq, receipt_id in self.item_events.get(spec.upstream_key, ()):
            if seq <= spec.seq or receipt_id == spec.receipt_id:
                continue
            later = self.bucket.get_receipt(receipt_id)
            if not receipt_is_retained(later) or later["scan_completeness"] != "complete":
                continue
            for other in plan_files(later, "/", seq, self.primary_mode):
                if self.client.find_versions(DOCBANK_SOURCE_KIND, other.description):
                    return True
        return False

    def _lineage_conflict(self, spec: FileSpec, node_id: int) -> str | None:
        """A reason to refuse when the node's active fact holds bytes this run's selection would not have chosen.

        A revision continues the node's lineage. When the active fact's receipt is in this bucket and its file under
        the current primary mode has other bytes than the vault holds, an earlier run used a different selection:
        revising would silently switch the node's byte selection, so the file is blocked instead.
        """
        active = self._active_fact(node_id, spec.tag)
        if active is None:
            return None
        receipt_id = fact_parts(active["source_description"])[0]
        try:
            earlier = self.bucket.get_receipt(receipt_id)
        except BucketError:
            return None  # another writer's fact: nothing to compare against
        expected = next((f for f in plan_files(earlier, "/", 0, self.primary_mode) if f.tag == spec.tag), None)
        held = [v for v in self.client.find_versions(DOCBANK_SOURCE_KIND, active["source_description"])]
        held = [v for v in held if v["node_id"] == node_id and v["active"]]
        if not held or (expected is not None and all(v["blob_hash"] == expected.ref["sha256"] for v in held)):
            return None  # no active fact to compare, or the node holds exactly what this mode selects for it
        return _IDENTITY_CONFLICT + f" (node {node_id} was published under another primary mode)"

    # -- one file ----------------------------------------------------------------------------------------------
    def publish(self, spec: FileSpec) -> None:
        recorded = self._file_state(spec)
        if recorded is not None and recorded["receipt_id"] == spec.receipt_id:
            if recorded["sha256"] != spec.ref["sha256"]:
                self._block(spec, _IDENTITY_CONFLICT + " (recorded state holds other bytes for this file)")
                return
            active = self._active_fact(recorded["node_id"], spec.tag)
            if active is not None and active["source_description"] == spec.description:
                self._settle(spec, recorded)
                return
            # Recorded state is only a hint: another writer or an earlier failed run changed the vault since.
        found = self.client.find_versions(DOCBANK_SOURCE_KIND, spec.description)
        if any(v["blob_hash"] != spec.ref["sha256"] for v in found):
            self._block(spec, _IDENTITY_CONFLICT + " (the vault holds this fact with other bytes)")
            return
        existing = _pick(found) if found else None
        if existing is not None and existing["active"]:
            self._adopt(spec, existing)
            return
        if existing is not None:
            self._reobserved(spec, existing)
            return
        predecessor = self._predecessor(spec)
        if predecessor == "older_than_published":
            self.report.skipped_older += 1
            return
        if isinstance(predecessor, tuple):
            self._revise(spec, *predecessor)
            return
        if self._newer_event_published(spec):
            self.report.skipped_older += 1
            return
        self._create(spec)

    def _settle(self, spec: FileSpec, recorded: dict[str, Any]) -> None:
        """The file is already published at this receipt: only a changed destination path needs a move."""
        if recorded["path"] != spec.path:
            node = self.client.get_node(recorded["node_id"])
            if node is not None:
                placed = self._ensure_path(spec, node, owned_path=recorded["path"])
                if placed != recorded["path"]:
                    recorded["path"] = placed
                    self._touched()
                return
        self.report.unchanged += 1

    def _reobserved(self, spec: FileSpec, old: Mapping[str, Any]) -> None:
        """This receipt's fact exists but a later fact replaced it: replay of an older event, or a reversion.

        Change-feed order decides. A replay (the active fact's receipt has a later event) writes nothing. A genuine
        reobservation of this content (a later event than the active fact's) publishes it again as a new version that
        supersedes the active fact, even though the receipt ID is reused.
        """
        active = self._active_fact(old["node_id"], spec.tag)
        if active is None or self._order(spec, active) != "newer":
            self.report.skipped_older += 1
            return
        self._revise(spec, old["node_id"], active["identity"])

    def _adopt(self, spec: FileSpec, fact: Mapping[str, Any]) -> None:
        node = self.client.get_node(fact["node_id"])
        if node is None:
            self.report.skipped_trashed += 1
            return
        recorded = self._file_state(spec)
        path = self._ensure_path(spec, node, owned_path=recorded["path"] if recorded else None)
        self._record(
            spec,
            node_id=node.id,
            version_id=fact["content_version_id"],
            identity=fact["provenance_identity"],
            sha256=fact["blob_hash"],
            path=path,
        )
        self.report.adopted += 1
        self._note(spec, "adopt")

    def _create(self, spec: FileSpec) -> None:
        data = self.bucket.read_blob(dict(spec.ref))
        occupant = self.client.node_at(spec.path)
        if occupant is not None:
            if occupant.kind != "file":
                self._block(spec, f"a directory occupies {spec.path}")
                return
            latest = self._active_fact(occupant.id, spec.tag)
            if latest is not None:
                if self._order(spec, latest) != "newer":
                    self.report.skipped_older += 1
                    return
                self._revise(spec, occupant.id, latest["identity"])
                return
            if occupant.blob_hash != spec.ref["sha256"]:
                self._block(spec, f"{spec.path} holds other content with no collector provenance; not overwriting")
                return
            # Same bytes already stored there by another writer: the upload converges on that node and binds our fact.
        self._note(spec, "create")
        if self.dry_run:
            self.report.created += 1
            return
        parent = spec.path.rsplit("/", 1)[0]
        self.client.ensure_dir(parent)
        name = spec.path.rsplit("/", 1)[1]
        for attempt in range(2):
            try:
                _, node = self.client.upload(
                    parent, name, data, spec.ref["sha256"], safe_mime(spec.ref["mime"]), _provenance(spec, None)
                )
                break
            except DocbankTransportError:
                landed = self._existing_fact(spec)
                if landed is not None:
                    self._adopt(spec, landed)
                    return
                if attempt:
                    raise
        self._confirm(spec, node, created=True)

    def _landed(self, spec: FileSpec, node_id: int) -> bool:
        """True when the node's active fact is this receipt's: the write committed (also when the receipt is reused)."""
        active = self._active_fact(node_id, spec.tag)
        return active is not None and active["source_description"] == spec.description

    def _revise(self, spec: FileSpec, node_id: int, supersedes: str) -> None:
        node = self.client.get_node(node_id)
        if node is None:
            self.report.skipped_trashed += 1
            return
        if (conflict := self._lineage_conflict(spec, node_id)) is not None:
            self._block(spec, conflict)
            return
        self._note(spec, "revise")
        if self.dry_run:
            self.report.revised += 1
            return
        recorded = self._file_state(spec)
        owned = recorded["path"] if recorded is not None and recorded["node_id"] == node_id else None
        data = self.bucket.read_blob(dict(spec.ref))
        uncertain = 0
        for _ in range(_WRITE_RETRIES):
            try:
                node = self.client.replace_content(
                    node_id,
                    node.revision,
                    data,
                    spec.ref["sha256"],
                    safe_mime(spec.ref["mime"]),
                    _provenance(spec, supersedes),
                )
                break
            except (DocbankError, DocbankTransportError) as exc:
                if isinstance(exc, DocbankError) and exc.status != 412:
                    raise
                if isinstance(exc, DocbankTransportError):
                    uncertain += 1
                    if uncertain > 1 and not self._landed(spec, node_id):
                        raise
                # Stale revision or unknown outcome: reconcile with the vault before any retry.
                fresh = self.client.get_node(node_id)
                if fresh is None:
                    self.report.skipped_trashed += 1
                    return
                active = self._active_fact(node_id, spec.tag)
                if active is not None and active["source_description"] == spec.description:
                    found = [v for v in self.client.find_versions(DOCBANK_SOURCE_KIND, spec.description)]
                    self._adopt(spec, _pick([v for v in found if v["node_id"] == node_id]))
                    return
                if active is not None:
                    if self._order(spec, active) != "newer":
                        self.report.skipped_older += 1
                        return
                    supersedes = active["identity"]
                node = fresh
        else:
            raise PublishError(f"{spec.description}: node {node_id} kept changing; stopping")
        placed = self._ensure_path(spec, self.client.get_node(node_id) or node, owned_path=owned)
        self._confirm(spec, node, created=False, path=placed)

    def _confirm(self, spec: FileSpec, node: Node, *, created: bool, path: str | None = None) -> None:
        """Read back the fact the write bound, and record it as durable state."""
        found = self.client.find_versions(DOCBANK_SOURCE_KIND, spec.description)
        versions = [v for v in found if v["node_id"] == node.id]
        if not versions:
            raise PublishError(f"{spec.description}: the vault does not report the fact just written")
        bound = _pick(versions)
        self._record(
            spec,
            node_id=node.id,
            version_id=bound["content_version_id"],
            identity=bound["provenance_identity"],
            sha256=spec.ref["sha256"],
            path=path or spec.path,
        )
        if created:
            self.report.created += 1
        else:
            self.report.revised += 1

    def _ensure_path(self, spec: FileSpec, node: Node, *, owned_path: str | None = None) -> str:
        """Rename or move our own node to the item's current path; return the path this publisher owns for it.

        A node is ours when it sits where this publisher put it (`owned_path`) or inside the item's directory.
        Anything an operator moved elsewhere stays where they put it: the owned path then stays what it was, so a
        later layout change never drags the node out of the operator's place. A lost move response or a stale
        revision is reconciled by reading the node back; the move is never repeated once it landed.
        """
        current = node.path or spec.path
        if current == spec.path:
            return spec.path
        if current != owned_path and not current.startswith(spec.item_dir + "/"):
            return owned_path or spec.path
        self._note(spec, "move")
        if self.dry_run:
            self.report.moved += 1
            return spec.path
        self.client.ensure_dir(spec.path.rsplit("/", 1)[0])
        for attempt in range(2):
            try:
                self.client.move(node.id, node.revision, spec.path)
                break
            except DocbankError as exc:
                if exc.status == 409 and exc.code == "exists":
                    self._block(spec, f"cannot move {current} to {spec.path}: the destination exists")
                    return owned_path or current
                if exc.status != 412 or attempt:
                    raise
                fresh = self.client.get_node(node.id)
            except DocbankTransportError:
                if attempt:
                    raise
                fresh = self.client.get_node(node.id)
            if fresh is None:
                self.report.skipped_trashed += 1
                return owned_path or current
            if fresh.path == spec.path:
                break  # the lost or raced move had already landed
            node = fresh
        self.report.moved += 1
        return spec.path


def publish_to_docbank(
    bucket: CollectorBucket,
    client: DocbankClient,
    *,
    profile: ProfileConfig,
    consumer: str,
    target_floor: HandlingFloor,
    parent_path: str = "/",
    from_seq: int | None = None,
    to_seq: int | None = None,
    dry_run: bool = False,
    primary_mode: str = DOCBANK_DEFAULT_PRIMARY_MODE,
    on_policy_violation: str = DOCBANK_DEFAULT_POLICY_MODE,
) -> dict[str, Any]:
    """Publish the retained files of one change-feed window into a docbank vault, then acknowledge the window.

    With `on_policy_violation="refuse"` (the default) nothing is written when a selected receipt exceeds the profile
    floor or the declared target floor. With `"hold"` such items are withheld and recorded durably instead
    (docs/docbank-policy-holds.md), the rest publish, and every run reconsiders the recorded holds. The window
    is acknowledged for `consumer` only after every selected file is durable in the vault and in local state, and
    only for the default window (explicit `from_seq`/`to_seq` replays never move the cursor).
    """
    if on_policy_violation not in DOCBANK_POLICY_MODES:
        raise PublishError(f"--on-policy-violation must be one of {', '.join(DOCBANK_POLICY_MODES)}")
    consumer = validate_consumer_name(consumer)
    parent = normalize_parent_path(parent_path)
    primary_mode = validate_primary_mode(primary_mode)
    assert_bucket_matches_profile(bucket, profile)
    bucket.initialize()
    with _run_lock(bucket, consumer):
        return _publish_locked(
            bucket,
            client,
            profile=profile,
            consumer=consumer,
            target_floor=target_floor,
            parent=parent,
            from_seq=from_seq,
            to_seq=to_seq,
            dry_run=dry_run,
            primary_mode=primary_mode,
            policy_mode=on_policy_violation,
        )


def _publish_locked(
    bucket: CollectorBucket,
    client: DocbankClient,
    *,
    profile: ProfileConfig,
    consumer: str,
    target_floor: HandlingFloor,
    parent: str,
    from_seq: int | None,
    to_seq: int | None,
    dry_run: bool,
    primary_mode: str = DOCBANK_DEFAULT_PRIMARY_MODE,
    policy_mode: str,
) -> dict[str, Any]:
    """The body of one publish run. The caller holds the consumer's run lock from here to the acknowledgment."""
    shared = load_consumer_state(bucket, consumer)
    if shared["items"]:
        raise PublishError(f"Consumer {consumer!r} already tracks another export; use a dedicated --consumer")

    state = load_publish_state(bucket, consumer)
    bind_primary_mode(state, consumer, primary_mode, existed=_state_path(bucket, consumer).exists())

    events = read_all_changes(bucket)
    holds = load_holds(bucket, consumer, events)  # invalid hold state fails closed before anything else
    max_seq = events[-1]["seq"] if events else 0
    start, end = resolve_window(bucket, consumer, from_seq, to_seq, max_seq)
    replay = from_seq is not None or to_seq is not None
    base: dict[str, Any] = {"consumer": consumer, "profile": profile.name, "from_seq": start, "to_seq": end}
    if start > end and (replay or not holds):
        return {**base, "published": False, "events": 0, "dry_run": dry_run, "blocked": []}

    latest: dict[str, dict[str, Any]] = {}
    last_seq: dict[str, int] = {}  # receipt id -> its latest change event: the order every reconciliation uses
    item_events: dict[str, list[tuple[int, str]]] = {}  # upstream key -> its (seq, receipt id) events in order
    for event in events:
        last_seq[event["receipt_id"]] = event["seq"]
        item_events.setdefault(event["upstream_key"], []).append((event["seq"], event["receipt_id"]))
        if start <= event["seq"] <= end:
            latest[event["upstream_key"]] = event
    candidates = dict(latest)
    if not replay:  # held items are reconsidered on every run, with or without new events
        by_seq = {event["seq"]: event for event in events}
        for key in holds:
            # The item's newest event, so an older held receipt is never published once a later revision was observed.
            candidates.setdefault(key, by_seq[item_events[key][-1][0]])
    report = Report()
    planned: list[tuple[Mapping[str, Any], list[FileSpec]]] = []
    refused: list[str] = []
    kept = dict(holds)  # the hold records after this run's decisions
    cleared: dict[str, tuple[str, str]] = {}  # upstream key -> (receipt id, report field) once its files are durable

    def classify(event: Mapping[str, Any]) -> tuple[Mapping[str, Any], list[FileSpec]] | str:
        receipt = bucket.get_receipt(event["receipt_id"])
        if not receipt_is_retained(receipt):
            return "skipped_unresolved_references"
        if receipt["scan_completeness"] != "complete":
            return "skipped_partial"
        if not (specs := plan_files(receipt, parent, event["seq"], primary_mode)):
            return "skipped_no_files"
        return receipt, specs

    for key, event in candidates.items():
        record = holds.get(key)
        if record is not None and record["seq"] > event["seq"]:
            _count_held(report, record["reasons"])  # an older event waits behind the item's newer held event
            continue
        outcome = classify(event)
        if isinstance(outcome, str):  # this event publishes nothing (partial, unretained, no files)
            setattr(report, outcome, getattr(report, outcome) + 1)
            if record is not None and record["seq"] < event["seq"]:
                cleared[key] = ("", "holds_superseded")  # a newer revision was observed: the held one is obsolete
            continue
        receipt, specs = outcome
        if policy_mode == "hold":
            reasons = sorted(
                {
                    code
                    for owner, floor in (("profile", profile.handling), ("target", target_floor))
                    for code in policy_reasons(owner, floor, receipt["handling"])
                }
            )
            if reasons:
                same = record is not None and record["seq"] == event["seq"]
                kept[key] = {
                    "seq": event["seq"],
                    "receipt_id": event["receipt_id"],
                    "reasons": reasons,
                    "held_at": record["held_at"] if same else utc_now_iso(),
                }
                _count_held(report, reasons)
                continue
        else:
            refused.extend(
                f"{receipt['receipt_id']}: {problem}"
                for owner, floor in (("profile", profile.handling), ("target vault", target_floor))
                for problem in floor_violations(floor, receipt["handling"], owner=owner)
            )
        if record is not None:
            released = record["seq"] == event["seq"]
            cleared[key] = (event["receipt_id"], "holds_released" if released else "holds_superseded")
        planned.append((receipt, specs))
    if refused:
        raise PublishError("Refusing to publish (nothing written): " + "; ".join(refused))

    vault_id = client.vault_id()
    if state["vault_id"] not in (None, vault_id):
        raise PublishError(
            f"Publish state for consumer {consumer!r} belongs to vault {state['vault_id']}, not {vault_id}; "
            "use a new --consumer for another vault"
        )
    state["vault_id"] = vault_id
    publisher = _Publisher(
        bucket,
        client,
        consumer,
        state,
        dry_run=dry_run,
        last_seq=last_seq,
        item_events=item_events,
        primary_mode=primary_mode,
    )
    durable = not dry_run and not replay  # only a default-window run changes or acknowledges hold records
    if durable and kept != holds:
        save_holds(bucket, consumer, kept)  # before any write or the ack: no held event is passed unrecorded
        holds = dict(kept)
    publisher.report = report
    try:
        for _receipt, specs in planned:
            for spec in specs:
                try:
                    publisher.publish(spec)
                except DocbankError as exc:
                    if exc.status in (401, 403):
                        raise PublishError(str(exc)) from exc
                    publisher._block(spec, str(exc))
    finally:
        publisher.checkpoint()

    blocked_receipts = {row["receipt_id"] for row in report.blocked}
    done = {key: field_name for key, (rid, field_name) in cleared.items() if rid not in blocked_receipts}
    if durable and done:  # a hold ends only after its item is durable in the vault and in local state
        for key, field_name in done.items():
            kept.pop(key, None)
            setattr(report, field_name, getattr(report, field_name) + 1)
        save_holds(bucket, consumer, kept)
    report.holds_outstanding = len(kept)

    complete = not report.blocked
    acked: int | None = None
    if complete and durable and start <= end:
        acked = ack_consumer(bucket, consumer, end)["acked_seq"]
    result = {
        **base,
        "published": complete and not dry_run,
        "dry_run": dry_run,
        "vault_id": vault_id,
        "events": len(candidates),
        **{k: v for k, v in vars(report).items() if k != "actions"},
    }
    if primary_mode != DOCBANK_DEFAULT_PRIMARY_MODE:
        result["primary_mode"] = primary_mode
    if dry_run:
        result["actions"] = report.actions
    if acked is not None:
        result["acked_seq"] = acked
    return result
