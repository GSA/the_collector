"""Adopt a legacy publisher's checkpoint into a native docbank consumer (docs/docbank-legacy-adoption.md).

A legacy publisher recorded each file it placed in a vault in a SQLite checkpoint (`published` table). Adoption turns
those rows into native publish state *without writing to the vault*: every row is verified against the bucket and the
vault's public API first, and any mismatch stops the whole adoption. Nothing is uploaded, renamed or copied.
"""

from __future__ import annotations

import contextlib
import copy
import hashlib
import sqlite3
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from collector.bucket import BucketError, CollectorBucket, receipt_is_retained, receipt_upstream_key
from collector.changes import load_consumer_state, read_all_changes, validate_consumer_name
from collector.constants import (
    DOCBANK_DEFAULT_HISTORY_MODE,
    DOCBANK_DEFAULT_POLICY_MODE,
    DOCBANK_DEFAULT_PRIMARY_MODE,
    DOCBANK_LEGACY_COLUMNS,
    DOCBANK_LEGACY_SCHEMA,
    DOCBANK_LEGACY_TABLE,
    DOCBANK_SOURCE_KIND,
    SHA256_RE,
)
from collector.docbank_client import DocbankClient, DocbankError
from collector.docbank_primary import validate_primary_mode
from collector.docbank_publish import (
    FileSpec,
    PublishError,
    _publish_locked,
    _run_lock,
    _state_path,
    bind_primary_mode,
    fact_parts,
    linear_chain,
    load_legacy_marker,
    load_publish_state,
    normalize_parent_path,
    plan_files,
    recorded_history_mode,
    save_legacy_marker,
    save_publish_state,
)
from collector.evidence_batch import assert_bucket_matches_profile
from collector.handling import HandlingFloor
from collector.instance import ProfileConfig

_HEX64 = SHA256_RE


@dataclass(frozen=True)
class LegacyRow:
    index: int
    target_uid: Any
    receipt_id: Any
    origin: Any
    sha256: Any
    node_id: Any
    version_id: Any
    fact_id: Any


def read_checkpoint(path: Path | str) -> tuple[list[LegacyRow], str]:
    """Read the legacy checkpoint read-only. Returns (rows, SHA-256 of the file); refuses a file that changed."""
    file_path = Path(path).expanduser()
    if file_path.is_symlink() or not file_path.is_file():
        raise PublishError(f"Legacy checkpoint must be a regular file, not a symlink: {file_path}")
    before = hashlib.sha256(file_path.read_bytes()).hexdigest()
    try:
        with contextlib.closing(sqlite3.connect(f"{file_path.resolve().as_uri()}?mode=ro", uri=True)) as conn:
            columns = {row[1] for row in conn.execute(f"PRAGMA table_info({DOCBANK_LEGACY_TABLE})")}  # noqa: S608
            missing = [c for c in DOCBANK_LEGACY_COLUMNS if c not in columns]
            if missing:
                raise PublishError(
                    f"Legacy checkpoint has no usable {DOCBANK_LEGACY_TABLE!r} table (missing columns: {missing})"
                )
            selected = ", ".join(DOCBANK_LEGACY_COLUMNS)
            raw = conn.execute(  # noqa: S608 - fixed table and column names
                f"SELECT {selected} FROM {DOCBANK_LEGACY_TABLE} ORDER BY {selected}"
            ).fetchall()
    except sqlite3.Error as exc:
        raise PublishError(f"Cannot read legacy checkpoint {file_path}: {exc}") from exc
    if hashlib.sha256(file_path.read_bytes()).hexdigest() != before:
        raise PublishError(f"Legacy checkpoint {file_path} changed while it was read; pause the legacy writer")
    return [LegacyRow(i, *values) for i, values in enumerate(raw, start=1)], before


def _well_formed(row: LegacyRow) -> str | None:
    text = (row.target_uid, row.receipt_id, row.origin, row.version_id)
    if not all(isinstance(v, str) and v for v in text):
        return "malformed row (empty or non-text field)"
    if not (isinstance(row.node_id, int) and not isinstance(row.node_id, bool) and row.node_id >= 1):
        return "malformed row (node is not a positive integer)"
    if not (isinstance(row.sha256, str) and _HEX64.fullmatch(row.sha256)):
        return "malformed row (sha is not a SHA-256 hex digest)"
    if not (isinstance(row.fact_id, str) and _HEX64.fullmatch(row.fact_id)):
        return "malformed row (fact is not a 64-hex identity)"
    return None


def _split(receipt_id: str) -> tuple[str, str] | str:
    """(base receipt id, file tag) of a legacy row's receipt, or the reason it is not a legacy fact."""
    base, sep, tag = receipt_id.partition("#")
    if not sep:
        return base, "primary"  # a bare receipt id is the legacy primary
    if tag == "primary":
        return "a tagged primary is a native fact, not a legacy one"
    if not tag.startswith("att-"):
        return "unknown file tag"
    return base, tag


class _Verifier:
    def __init__(
        self,
        bucket: CollectorBucket,
        client: DocbankClient,
        *,
        parent: str,
        primary_mode: str,
        state: Mapping[str, Any],
    ) -> None:
        self.bucket, self.client, self.state = bucket, client, state
        self.parent, self.primary_mode = parent, primary_mode
        self.last_seq = {event["receipt_id"]: event["seq"] for event in read_all_changes(bucket)}
        self.mismatches: list[dict[str, Any]] = []
        self.adoptable: list[tuple[str, str, dict[str, Any]]] = []  # (upstream key, tag, state entry)
        self.off_layout = 0  # adopted nodes that sit somewhere other than the native layout (kept where they are)

    def _bad(self, row: LegacyRow, reason: str) -> None:
        self.mismatches.append({"row": row.index, "receipt_id": row.receipt_id, "reason": reason})

    def run(self, rows: list[LegacyRow]) -> None:
        valid: list[LegacyRow] = []
        for row in rows:
            problem = _well_formed(row)
            if problem:
                self._bad(row, problem)
            else:
                valid.append(row)
        self._collisions(valid)
        flagged = {m["row"] for m in self.mismatches}
        for row in valid:
            if row.index not in flagged:
                self._verify(row)

    def _collisions(self, rows: list[LegacyRow]) -> None:
        for label, field in (("receipt file", "receipt_id"), ("node", "node_id"), ("fact", "fact_id")):
            seen: dict[Any, LegacyRow] = {}
            for row in rows:
                first = seen.setdefault(getattr(row, field), row)
                if first is not row:
                    self._bad(row, f"collision: the same {label} appears in rows {first.index} and {row.index}")
                    self._bad(first, f"collision: the same {label} appears in rows {first.index} and {row.index}")
        # Two receipts of one upstream file both claiming to be the published head.
        heads: dict[tuple[str, str], LegacyRow] = {}
        for row in rows:
            parts = _split(row.receipt_id)
            if isinstance(parts, str):
                continue
            try:
                key = receipt_upstream_key(self.bucket.get_receipt(parts[0]))
            except BucketError:
                continue
            first = heads.setdefault((key, parts[1]), row)
            if first is not row and first.receipt_id != row.receipt_id:
                reason = f"collision: rows {first.index} and {row.index} are two heads of one upstream file"
                self._bad(row, reason)
                self._bad(first, reason)

    def _spec(self, row: LegacyRow, base: str, tag: str) -> tuple[FileSpec, str] | str:
        if base not in self.last_seq:
            return "the receipt is not in this bucket's change feed"
        try:
            receipt = self.bucket.get_receipt(base)
        except BucketError:
            return "the receipt is not in this bucket"
        if not receipt_is_retained(receipt) or receipt["scan_completeness"] != "complete":
            return "the receipt is not eligible (partial scan or unretained data)"
        specs = plan_files(receipt, self.parent, self.last_seq[base], self.primary_mode)
        match = next((s for s in specs if s.tag == tag), None)
        if match is not None:
            return match, receipt_upstream_key(receipt)
        if any(s.tag.startswith(f"{tag}~") for s in specs):
            return "ambiguous attachment id: several files of the receipt share it"
        return "this receipt has no such file under the chosen --primary-mode"

    def _verify(self, row: LegacyRow) -> None:
        parts = _split(row.receipt_id)
        if isinstance(parts, str):
            return self._bad(row, parts)
        base, tag = parts
        found = self._spec(row, base, tag)
        if isinstance(found, str):
            return self._bad(row, found)
        spec, key = found
        if spec.original_path != row.origin:
            return self._bad(row, "the recorded origin is not this receipt's original locator")
        if spec.ref["sha256"] != row.sha256:
            return self._bad(row, "the recorded bytes differ from the bytes this receipt selects")
        if tag == "primary" and self.client.find_versions(DOCBANK_SOURCE_KIND, f"{base}#primary"):
            return self._bad(row, "the vault holds both a bare and a tagged primary fact for this receipt")
        versions = self.client.find_versions(DOCBANK_SOURCE_KIND, row.receipt_id)
        fact = next((v for v in versions if v["provenance_identity"] == row.fact_id), None)
        if fact is None:
            return self._bad(row, "the vault has no such fact")
        if any(v["node_id"] != row.node_id for v in versions):
            return self._bad(row, "collision: the vault binds this file's fact to more than one node")
        if any(v["blob_hash"] != row.sha256 for v in versions):
            return self._bad(row, "the vault holds this fact with other bytes")
        if fact["content_version_id"] != row.version_id or fact["original_path"] != row.origin or not fact["active"]:
            return self._bad(row, "the vault's version, locator or activity does not match the row")
        node = self.client.get_node(row.node_id)
        if node is None:
            return self._bad(row, "the node is missing or in the trash")
        try:
            facts = self.client.node_facts(row.node_id)
        except DocbankError:
            return self._bad(row, "the node's provenance cannot be read")
        mine = [
            f
            for f in facts
            if f["source_kind"] == DOCBANK_SOURCE_KIND and fact_parts(f["source_description"], legacy=True)[1] == tag
        ]
        chain = linear_chain(mine)
        if not chain:
            return self._bad(row, "the node's supersession chain is not one linear history")
        if chain[-1]["identity"] != row.fact_id or not chain[-1]["active"]:
            return self._bad(row, "the recorded fact is not the active head of the node's supersession chain")
        if node.current_version_id != row.version_id or node.blob_hash != row.sha256:
            return self._bad(row, "the node's content is not the recorded version (changed since)")
        if node.path != spec.path:
            self.off_layout += 1
        entry = {
            "receipt_id": base,
            "node_id": row.node_id,
            "content_version_id": row.version_id,
            "fact_identity": row.fact_id,
            "sha256": row.sha256,
            # The native layout path is recorded as the publisher's own: a node elsewhere is then treated like an
            # operator-placed one and stays where it is (adoption never renames).
            "path": spec.path,
        }
        have = self.state["items"].get(key, {}).get("files", {}).get(tag)
        if have is not None and have != entry:
            return self._bad(row, "collision: the consumer's native state already records another file here")
        self.adoptable.append((key, tag, entry))


def adopt_legacy_checkpoint(
    bucket: CollectorBucket,
    client: DocbankClient,
    *,
    profile: ProfileConfig,
    consumer: str,
    checkpoint: Path | str,
    target_floor: HandlingFloor,
    parent_path: str = "/",
    primary_mode: str = DOCBANK_DEFAULT_PRIMARY_MODE,
    on_policy_violation: str = DOCBANK_DEFAULT_POLICY_MODE,
    apply: bool = False,
) -> dict[str, Any]:
    """Verify a legacy checkpoint against the bucket and the vault; with `apply`, record it as native state.

    Without `apply` this is a read-only preflight that also plans the first native run (`native`). Any mismatch
    adopts nothing. The vault is only read. The consumer's cursor is never moved: the next native run reconciles
    every event (revisions, unrepresented history, policy holds) and acknowledges.
    """
    consumer = validate_consumer_name(consumer)
    parent = normalize_parent_path(parent_path)
    primary_mode = validate_primary_mode(primary_mode)
    assert_bucket_matches_profile(bucket, profile)
    bucket.initialize()
    with _run_lock(bucket, consumer):
        marker = load_legacy_marker(bucket, consumer)
        if load_consumer_state(bucket, consumer)["items"]:
            raise PublishError(f"Consumer {consumer!r} already tracks another export; use a dedicated --consumer")
        if marker is None and load_consumer_state(bucket, consumer)["acked_seq"] > 0:
            raise PublishError(
                f"Consumer {consumer!r} has already acknowledged events; adopt into a new --consumer so every "
                "event is reconciled before its cursor moves"
            )
        state = load_publish_state(bucket, consumer)
        existed = _state_path(bucket, consumer).exists()
        bind_primary_mode(state, consumer, primary_mode, existed=existed)
        if recorded_history_mode(state) != DOCBANK_DEFAULT_HISTORY_MODE:
            raise PublishError("Legacy adoption supports the default --history latest consumer only")
        rows, digest = read_checkpoint(checkpoint)
        vault_id = client.vault_id()
        report: dict[str, Any] = {
            "consumer": consumer,
            "mode": "apply" if apply else "preflight",
            "checkpoint_sha256": digest,
            "rows": len(rows),
            "vault_id": vault_id,
            "adoptable": 0,
            "mismatches": [],
            "adopted": 0,
            "already_adopted": 0,
            "adopted_state": False,
        }
        if state["vault_id"] not in (None, vault_id) or (marker is not None and marker["vault_id"] != vault_id):
            raise PublishError(f"Consumer {consumer!r} belongs to another vault than {vault_id}")
        wrong = [r for r in rows if not isinstance(r.target_uid, str) or r.target_uid != vault_id]
        if wrong:
            report["mismatches"] = [
                {"row": r.index, "receipt_id": r.receipt_id, "reason": "the row's target is not this vault"}
                for r in wrong
            ]
            return report  # a wrong vault is refused before any further vault read
        verifier = _Verifier(bucket, client, parent=parent, primary_mode=primary_mode, state=state)
        verifier.run(rows)
        report["mismatches"] = sorted(verifier.mismatches, key=lambda m: m["row"])
        report["adoptable"] = len(verifier.adoptable)
        report["off_layout"] = verifier.off_layout
        if report["mismatches"]:
            return report
        seeded = copy.deepcopy(state)
        seeded["vault_id"] = vault_id
        merged = {"new": 0, "same": 0}
        for key, tag, entry in verifier.adoptable:
            files = seeded["items"].setdefault(key, {"files": {}})["files"]
            merged["same" if files.get(tag) == entry else "new"] += 1
            files[tag] = entry
        report["adopted"], report["already_adopted"] = merged["new"], merged["same"]
        if not apply:
            report["native"] = _native_plan(
                bucket, client, profile, consumer, seeded, target_floor, parent, primary_mode, on_policy_violation
            )
            return report
        # The marker comes first: a native run that finds it reads bare facts as primaries even if state is lost.
        if marker is None:
            save_legacy_marker(
                bucket, consumer, {"schema": DOCBANK_LEGACY_SCHEMA, "consumer": consumer, "vault_id": vault_id}
            )
        save_publish_state(bucket, consumer, seeded)
        report["adopted_state"] = True
        return report


def _native_plan(
    bucket: CollectorBucket,
    client: DocbankClient,
    profile: ProfileConfig,
    consumer: str,
    seeded: dict[str, Any],
    target_floor: HandlingFloor,
    parent: str,
    primary_mode: str,
    policy_mode: str,
) -> dict[str, Any]:
    """What the first native run would do after adoption (dry run: vault reads only, nothing recorded)."""
    try:
        plan = _publish_locked(
            bucket,
            client,
            profile=profile,
            consumer=consumer,
            target_floor=target_floor,
            parent=parent,
            from_seq=None,
            to_seq=None,
            dry_run=True,
            primary_mode=primary_mode,
            policy_mode=policy_mode,
            state_seed=seeded,
            legacy=True,
        )
    except PublishError as exc:
        return {"error": str(exc)}
    keep = (
        "events", "created", "revised", "adopted", "moved", "unchanged", "held", "held_reasons", "holds_outstanding",
        "skipped_partial", "skipped_no_files", "skipped_older", "skipped_trashed", "skipped_unresolved_references",
        "blocked", "actions",
    )  # fmt: skip
    return {k: plan[k] for k in keep if k in plan}
