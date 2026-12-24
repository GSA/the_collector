"""Content-addressed blob storage and collector.receipt/v1 provenance ledger."""

from __future__ import annotations

import datetime as dt
import fcntl
import json
import os
import stat
import subprocess
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from collector.constants import (
    BUCKET_MANIFEST,
    BUCKET_SCHEMA,
    COLLECTOR_ID_RE,
    CONNECTORS,
    FEDERATION_CONNECTOR,
    MAX_FEDERATION_DEPTH_LIMIT,
    ORIGIN_KINDS,
    PEER_MODES,
    PUBLISHED_MANIFEST_RELATIVE,
    RECEIPT_ID_RE,
    RECEIPT_SCHEMA,
    RENDITION_ROLES,
    SAFE_NAME_RE,
    SCAN_COMPLETENESS,
    SHA256_RE,
    SOURCE_SCOPES,
    UTC_ISO_RE,
)
from collector.diff import DiffPolicy, classify_receipt_diff, is_material_diff
from collector.handling import guess_mime, sanitize_filename, sha256_hex


class BucketError(RuntimeError):
    """Raised when a bucket path, blob digest, or receipt contract is violated."""


@dataclass(frozen=True)
class RenditionInput:
    role: str
    data: bytes
    filename: str
    mime: str | None = None


@dataclass(frozen=True)
class AttachmentInput:
    attachment_id: str
    filename: str
    data: bytes
    mime: str | None = None


@dataclass(frozen=True)
class StoredReceipt:
    receipt: dict[str, Any]
    receipt_path: Path
    created: bool
    diff: dict[str, Any] | None = None


def utc_now_iso() -> str:
    return dt.datetime.now(dt.UTC).replace(microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")


def assert_safe_storage_path(raw_path: Path | str, *, error_cls: type[Exception] = BucketError) -> Path:
    """Validate an unresolved storage path, rejecting '..' traversal and symlinked components."""
    expanded = Path(raw_path).expanduser()
    if ".." in expanded.parts:
        raise error_cls(f"Storage path must not contain '..' traversal components: {raw_path}")
    abs_path = Path(os.path.abspath(os.fspath(expanded)))
    cur = Path(abs_path.anchor)
    for part in abs_path.parts[1:]:
        cur = cur / part
        if cur.is_symlink():
            raise error_cls(f"Refusing symlinked storage path component: {cur}")
    return abs_path


def paths_overlap(a: Path, b: Path) -> bool:
    """True when two paths are equal or one is an ancestor of the other."""
    return a == b or a in b.parents or b in a.parents


def ensure_private_directory(directory: Path) -> None:
    """Refuse destinations with symlinks or inside a Git checkout that are not ignored by Git."""
    safe_dir = assert_safe_storage_path(directory)
    probe = safe_dir
    while not probe.exists() and probe != probe.parent:
        probe = probe.parent
    try:
        proc = subprocess.run(
            ["git", "-C", str(probe), "check-ignore", "-q", "--no-index", str(safe_dir)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
        )
        if proc.returncode == 1 and not safe_dir.is_file():
            proc = subprocess.run(
                ["git", "-C", str(probe), "check-ignore", "-q", "--no-index", f"{safe_dir}/"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
            )
    except FileNotFoundError:
        return
    # git check-ignore exits 0 when ignored, 1 when inside a Git repo and NOT ignored, 128 outside Git.
    if proc.returncode == 1:
        raise BucketError(
            f"Bucket directory {safe_dir} is inside a Git working tree and not gitignored; "
            "refusing to store retained source data in tracked paths."
        )


def write_private_bytes(path: Path | str, data: bytes, *, check_ancestors: bool = True) -> Path:
    """Atomically write bytes with 0700 parent directory and 0600 file permissions."""
    if check_ancestors:
        safe_target = assert_safe_storage_path(path)
    else:
        expanded = Path(path).expanduser()
        if ".." in expanded.parts:
            raise BucketError(f"Storage path must not contain '..' traversal components: {path}")
        safe_target = Path(os.path.abspath(os.fspath(expanded)))
        if safe_target.is_symlink():
            raise BucketError(f"Refusing symlinked target path: {safe_target}")
    safe_target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(safe_target.parent, 0o700)
    tmp = safe_target.with_name(f".{safe_target.name}.tmp.{os.getpid()}")
    if tmp.is_symlink():
        raise BucketError(f"Refusing symlinked temporary path: {tmp}")
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(tmp, flags, 0o600)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        if safe_target.is_symlink():
            raise BucketError(f"Refusing to overwrite symlinked target path: {safe_target}")
        os.replace(tmp, safe_target)
    finally:
        if tmp.exists():
            tmp.unlink(missing_ok=True)
    return safe_target


def read_regular_file_bytes(
    path: Path | str,
    *,
    error_cls: type[Exception] = BucketError,
    require_private_mode: bool = False,
    check_ancestors: bool = True,
) -> bytes:
    """Read a regular non-symlink file once, refusing '..'/symlinks and concurrent mutation.

    `require_private_mode` also refuses a file readable by group or others. `check_ancestors=False`
    skips the '..' and symlinked-ancestor checks; the file itself must still be a non-symlink.
    """
    if check_ancestors:
        safe_path = assert_safe_storage_path(path, error_cls=error_cls)
    else:
        safe_path = Path(path).expanduser()
    try:
        before = safe_path.stat(follow_symlinks=False)
    except FileNotFoundError as exc:
        raise error_cls(f"File does not exist: {safe_path}") from exc
    except OSError as exc:
        raise error_cls(f"Cannot stat file {path}: {exc}") from exc
    if stat.S_ISLNK(before.st_mode) or not stat.S_ISREG(before.st_mode):
        raise error_cls(f"Refusing non-regular or symlinked file: {path}")
    if require_private_mode and (before.st_mode & (stat.S_IRWXG | stat.S_IRWXO)):
        raise error_cls(f"{safe_path} must have 0600 permissions (run: chmod 600 {safe_path})")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(safe_path, flags)
        with os.fdopen(fd, "rb") as handle:
            data = handle.read()
            after = os.fstat(handle.fileno())
    except OSError as exc:
        raise error_cls(f"Cannot read file {path}: {exc}") from exc
    if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (
        after.st_dev,
        after.st_ino,
        len(data),
        after.st_mtime_ns,
    ):
        raise error_cls(f"File mutated concurrently during read: {path}")
    return data


def canonical_json_bytes(payload: Any) -> bytes:
    return (json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=False) + "\n").encode("utf-8")


def _normalize_handling(handling: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(handling, dict):
        raise BucketError("handling must be an object")
    raw_markings = handling.get("markings")
    if not isinstance(raw_markings, list):
        raise BucketError("handling.markings must be a list")
    return {
        "cui": handling.get("cui"),
        "markings": sorted(dict.fromkeys(raw_markings)),
        "detected_banner": handling.get("detected_banner"),
        "source_scope": handling.get("source_scope"),
    }


def compute_receipt_id(
    *,
    origin: dict[str, Any],
    artifact_sha256: str,
    renditions: list[dict[str, Any]],
    attachments: list[dict[str, Any]],
    scan_completeness: str,
    handling: dict[str, Any],
    federation: dict[str, Any] | None = None,
    via: list[dict[str, str]] | None = None,
) -> str:
    norm_handling = _normalize_handling(handling)
    material = {
        "schema": RECEIPT_SCHEMA,
        "scan_completeness": scan_completeness,
        "origin": {
            "connector": origin["connector"],
            "kind": origin["kind"],
            "system": origin["system"],
            "instance": origin["instance"],
            "upstream_id": origin["upstream_id"],
            "upstream_version": origin["upstream_version"],
        },
        "artifact_sha256": artifact_sha256,
        "renditions": [(r["role"], r["sha256"]) for r in renditions],
        "attachments": [(a["attachment_id"], a["filename"], a["sha256"]) for a in attachments],
        "handling": norm_handling,
    }
    if federation is not None:
        # Federated receipts hash mode, original connector and (for identity-less local origins) the original
        # holder. Intermediate hops are never hashed, so the same item arriving via two peers dedupes.
        material["federation"] = {
            "mode": federation["mode"],
            "origin_connector": federation["origin_connector"],
            "holder": _original_holder(origin, via),
        }
    digest = sha256_hex(json.dumps(material, sort_keys=True, separators=(",", ":")).encode("utf-8"))
    return f"rcpt-{digest[:24]}"


def compute_upstream_key(origin: dict[str, Any]) -> str:
    raw = "\0".join(
        [
            origin["connector"],
            origin["system"],
            origin["instance"] or "",
            origin["upstream_id"],
        ]
    ).encode("utf-8")
    return sha256_hex(raw)[:24]


def _original_holder(origin: Mapping[str, Any], via: list[dict[str, str]] | None) -> str:
    """Collector that first collected a federated item; only needed when the origin has no global identity."""
    if origin["instance"] is None and via:
        return via[-1]["collector_id"]
    return ""


def federated_item_key(origin_connector: str, origin: Mapping[str, Any], holder_collector_id: str) -> str:
    """Stable key for an item across every collector that references it.

    Items with a remote instance are globally identified. Local-path items are only unique per original
    holder, so the holder collector joins the key.
    """
    holder = holder_collector_id if origin["instance"] is None else ""
    raw = "\0".join(
        [
            FEDERATION_CONNECTOR,
            origin_connector,
            origin["system"],
            origin["instance"] or "",
            origin["upstream_id"],
            holder,
        ]
    ).encode("utf-8")
    return sha256_hex(raw)[:24]


def receipt_upstream_key(receipt: Mapping[str, Any]) -> str:
    """Return the upstream-index key for a receipt.

    Federated receipts key on the original upstream identity (never the intermediate collector).
    """
    origin = receipt["origin"]
    if origin["connector"] != FEDERATION_CONNECTOR:
        return compute_upstream_key(dict(origin))
    return federated_item_key(receipt["federation"]["origin_connector"], origin, receipt["via"][-1]["collector_id"])


def _validate_blob_ref(ref: Any, *, allow_role: bool = False, allow_attachment_id: bool = False) -> None:
    if not isinstance(ref, dict):
        raise BucketError("Blob reference must be an object")
    expected_keys = {"sha256", "byte_length", "mime", "filename", "blob_path"}
    if "retained" in ref:
        expected_keys.add("retained")
        if ref["retained"] is not False:
            raise BucketError("blob reference 'retained' may only be present as false")
    if allow_role:
        expected_keys.add("role")
    if allow_attachment_id:
        expected_keys.add("attachment_id")
    if set(ref.keys()) != expected_keys:
        raise BucketError(f"Invalid blob reference keys: {sorted(ref.keys())} != {sorted(expected_keys)}")
    digest = ref["sha256"]
    if not isinstance(digest, str) or not SHA256_RE.fullmatch(digest):
        raise BucketError(f"Invalid sha256 digest: {digest!r}")
    if type(ref["byte_length"]) is not int or ref["byte_length"] < 0:
        raise BucketError(f"Invalid byte_length: {ref['byte_length']!r}")
    if not isinstance(ref["mime"], str) or not (1 <= len(ref["mime"]) <= 200):
        raise BucketError(f"Invalid mime: {ref['mime']!r}")
    filename = ref["filename"]
    if not isinstance(filename, str) or not SAFE_NAME_RE.fullmatch(filename):
        raise BucketError(f"Unsafe or invalid filename: {filename!r}")
    expected_blob_path = f"blobs/sha256/{digest[:2]}/{digest}"
    if ref["blob_path"] != expected_blob_path:
        raise BucketError(f"blob_path {ref['blob_path']!r} does not match {expected_blob_path!r}")
    if allow_role and ref["role"] not in RENDITION_ROLES:
        raise BucketError(f"Unsupported rendition role: {ref['role']!r}")
    if allow_attachment_id:
        att_id = ref["attachment_id"]
        if not isinstance(att_id, str) or not (1 <= len(att_id) <= 200):
            raise BucketError(f"Invalid attachment_id: {att_id!r}")


def blob_is_retained(ref: Mapping[str, Any]) -> bool:
    """True when the blob bytes live in this bucket (reference receipts mark refs `retained: false`)."""
    return ref.get("retained", True) is not False


def receipt_is_retained(receipt: Mapping[str, Any]) -> bool:
    """True when every blob the receipt references is stored locally."""
    refs = (receipt["artifact"], *receipt["renditions"], *receipt["attachments"])
    return all(blob_is_retained(ref) for ref in refs)


def validate_via_chain(via: Any) -> list[dict[str, str]]:
    if not isinstance(via, list) or not (1 <= len(via) <= MAX_FEDERATION_DEPTH_LIMIT):
        raise BucketError("via must be a non-empty list of {collector_id, receipt_id} hops")
    seen: set[str] = set()
    for hop in via:
        if not isinstance(hop, dict) or set(hop.keys()) != {"collector_id", "receipt_id"}:
            raise BucketError(f"Invalid via hop: {hop!r}")
        if not isinstance(hop["collector_id"], str) or not COLLECTOR_ID_RE.fullmatch(hop["collector_id"]):
            raise BucketError(f"Invalid via collector_id: {hop['collector_id']!r}")
        if not isinstance(hop["receipt_id"], str) or not RECEIPT_ID_RE.fullmatch(hop["receipt_id"]):
            raise BucketError(f"Invalid via receipt_id: {hop['receipt_id']!r}")
        if hop["collector_id"] in seen:
            raise BucketError(f"via chain revisits collector {hop['collector_id']} (cycle)")
        seen.add(hop["collector_id"])
    return via


def _validate_receipt_origin(origin: Any) -> dict[str, Any]:
    origin_keys = {"connector", "kind", "system", "instance", "upstream_version", "upstream_id", "locator"}
    if not isinstance(origin, dict) or set(origin.keys()) != origin_keys:
        raise BucketError("Invalid origin object keys")
    if origin["connector"] not in CONNECTORS:
        raise BucketError(f"Unsupported connector: {origin['connector']!r}")
    if origin["kind"] not in ORIGIN_KINDS:
        raise BucketError(f"Unsupported origin.kind: {origin['kind']!r}")
    for key, max_len in (("system", 200), ("upstream_id", 1000), ("locator", 2000)):
        val = origin[key]
        if not isinstance(val, str) or not (1 <= len(val) <= max_len):
            raise BucketError(f"Invalid origin.{key}: {val!r}")
    for opt_key, max_len in (("instance", 500), ("upstream_version", 200)):
        val = origin[opt_key]
        if val is not None and (not isinstance(val, str) or not (1 <= len(val) <= max_len)):
            raise BucketError(f"Invalid origin.{opt_key}: {val!r}")
    if origin["kind"] in {"local-path", "operator-supplied"} and origin["upstream_version"] is not None:
        raise BucketError(f"{origin['kind']} origins must not fabricate upstream_version (expected null)")
    return origin


def _validate_receipt_handling(handling: Any) -> None:
    if not isinstance(handling, dict) or set(handling.keys()) != {"cui", "markings", "detected_banner", "source_scope"}:
        raise BucketError("Invalid handling keys")
    if type(handling["cui"]) is not bool:
        raise BucketError("handling.cui must be a boolean")
    if not isinstance(handling["markings"], list) or not all(
        isinstance(m, str) and 1 <= len(m) <= 200 for m in handling["markings"]
    ):
        raise BucketError("handling.markings must be a list of non-empty strings")
    if handling["detected_banner"] is not None and (
        not isinstance(handling["detected_banner"], str) or len(handling["detected_banner"]) > 500
    ):
        raise BucketError("Invalid handling.detected_banner")
    if handling["source_scope"] not in SOURCE_SCOPES:
        raise BucketError(f"Invalid handling.source_scope: {handling['source_scope']!r}")


def _validate_receipt_federation(receipt: dict[str, Any], *, federated: bool) -> None:
    if federated != ("via" in receipt) or federated != ("federation" in receipt):
        raise BucketError("Federated receipts (and only those) must carry both 'via' and 'federation'")
    if not federated:
        if not receipt_is_retained(receipt):
            raise BucketError("Only federated reference receipts may carry non-retained blob references")
        return
    validate_via_chain(receipt["via"])
    fed = receipt["federation"]
    if not isinstance(fed, dict) or set(fed.keys()) != {"mode", "origin_connector"}:
        raise BucketError("Invalid federation object keys")
    if fed["mode"] not in PEER_MODES:
        raise BucketError(f"Invalid federation.mode: {fed['mode']!r}")
    if fed["origin_connector"] not in CONNECTORS - {FEDERATION_CONNECTOR}:
        raise BucketError(f"Invalid federation.origin_connector: {fed['origin_connector']!r}")
    refs_retained = [
        blob_is_retained(r) for r in (receipt["artifact"], *receipt["renditions"], *receipt["attachments"])
    ]
    if fed["mode"] == "reference" and any(refs_retained):
        raise BucketError("reference receipts must mark every blob reference retained=false")
    if fed["mode"] == "mirror" and not all(refs_retained):
        raise BucketError("mirror receipts must retain every blob locally")


def validate_receipt(receipt: dict[str, Any]) -> dict[str, Any]:
    """Validate a collector.receipt/v1 dictionary against every contract invariant."""
    required = {
        "schema",
        "receipt_id",
        "observed_at",
        "scan_completeness",
        "origin",
        "artifact",
        "renditions",
        "attachments",
        "handling",
        "metadata",
    }
    optional = {"via", "federation"}
    if not isinstance(receipt, dict) or not required <= set(receipt.keys()) <= (required | optional):
        raise BucketError(
            f"Receipt keys mismatch: {sorted(receipt.keys()) if isinstance(receipt, dict) else type(receipt)}"
        )
    if receipt["schema"] != RECEIPT_SCHEMA:
        raise BucketError(f"Unsupported receipt schema: {receipt['schema']!r}")
    if not isinstance(receipt["receipt_id"], str) or not RECEIPT_ID_RE.fullmatch(receipt["receipt_id"]):
        raise BucketError(f"Invalid receipt_id: {receipt['receipt_id']!r}")
    if not isinstance(receipt["observed_at"], str) or not UTC_ISO_RE.fullmatch(receipt["observed_at"]):
        raise BucketError(f"Invalid observed_at timestamp: {receipt['observed_at']!r}")
    if receipt["scan_completeness"] not in SCAN_COMPLETENESS:
        raise BucketError(f"Invalid scan_completeness: {receipt['scan_completeness']!r}")

    origin = _validate_receipt_origin(receipt["origin"])
    _validate_blob_ref(receipt["artifact"])
    if not isinstance(receipt["renditions"], list):
        raise BucketError("renditions must be a list")
    for item in receipt["renditions"]:
        _validate_blob_ref(item, allow_role=True)
    if not isinstance(receipt["attachments"], list):
        raise BucketError("attachments must be a list")
    for item in receipt["attachments"]:
        _validate_blob_ref(item, allow_attachment_id=True)
    _validate_receipt_handling(receipt["handling"])
    if not isinstance(receipt["metadata"], dict):
        raise BucketError("metadata must be an object")
    _validate_receipt_federation(receipt, federated=origin["connector"] == FEDERATION_CONNECTOR)
    return receipt


class CollectorBucket:
    """Content-addressed source retention bucket emitting collector.receipt/v1."""

    def __init__(
        self,
        root: Path | str,
        *,
        enforce_private: bool = True,
        diff_policy: DiffPolicy | Mapping[str, Any] | None = None,
    ) -> None:
        self.root = assert_safe_storage_path(root)
        self.enforce_private = enforce_private
        self.diff_policy = DiffPolicy.from_mapping(diff_policy)

    def _safe_subpath(self, *parts: str) -> Path:
        assert_safe_storage_path(self.root)
        candidate = self.root.joinpath(*parts)
        return assert_safe_storage_path(candidate)

    @property
    def manifest_path(self) -> Path:
        return self.root / BUCKET_MANIFEST

    @property
    def blobs_dir(self) -> Path:
        return self.root / "blobs" / "sha256"

    @property
    def receipts_dir(self) -> Path:
        return self.root / "receipts"

    @property
    def upstream_index_dir(self) -> Path:
        return self.root / "index" / "by-upstream"

    @property
    def published_manifest_path(self) -> Path:
        return self.root / PUBLISHED_MANIFEST_RELATIVE

    @property
    def changes_path(self) -> Path:
        return self.root / "index" / "changes.jsonl"

    @property
    def consumers_dir(self) -> Path:
        return self.root / "state" / "consumers"

    @property
    def lock_path(self) -> Path:
        return self.root / "state" / ".bucket.lock"

    @contextmanager
    def lock(self) -> Iterator[None]:
        assert_safe_storage_path(self.root)
        depth = getattr(self, "_lock_depth", 0)
        if depth > 0:
            self._lock_depth = depth + 1
            try:
                yield
            finally:
                self._lock_depth = depth
            return
        lock_file = self._safe_subpath("state", ".bucket.lock")
        lock_file.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(lock_file.parent, 0o700)
        if lock_file.is_symlink():
            raise BucketError(f"Refusing symlinked lock file: {lock_file}")
        flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(lock_file, flags, 0o600)
        try:
            os.fchmod(fd, 0o600)
            fcntl.flock(fd, fcntl.LOCK_EX)
            self._lock_depth = 1
            yield
        finally:
            self._lock_depth = 0
            os.close(fd)

    def load_observed_state(self, filename: str) -> dict[str, Any]:
        """Read a rebuildable observed-state file under `state/`; missing, symlinked or corrupt state is `{}`.

        Callers hold `lock()`. Each connector keeps its own membership and unobserved policy; only the file
        I/O is shared.
        """
        path = self.root / "state" / filename
        if path.is_file() and not path.is_symlink():
            try:
                loaded = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                return {}  # unreadable state is rebuilt by the next complete run
            if isinstance(loaded, dict):
                return loaded
        return {}

    def save_observed_state(self, filename: str, doc: Mapping[str, Any]) -> None:
        """Write an observed-state file canonically with private modes; callers hold `lock()`."""
        write_private_bytes(self.root / "state" / filename, canonical_json_bytes(doc))

    def initialize(self) -> Path:
        assert_safe_storage_path(self.root)
        if self.enforce_private:
            ensure_private_directory(self.root)
        for directory in (
            self.root,
            self.root / "blobs",
            self.blobs_dir,
            self.receipts_dir,
            self.root / "index",
            self.upstream_index_dir,
            self.root / "state",
            self.consumers_dir,
        ):
            assert_safe_storage_path(directory)
            directory.mkdir(parents=True, exist_ok=True, mode=0o700)
            os.chmod(directory, 0o700)
        manifest_file = self._safe_subpath(BUCKET_MANIFEST)
        if not manifest_file.exists():
            manifest = {
                "schema": BUCKET_SCHEMA,
                "receipt_schema": RECEIPT_SCHEMA,
                "collector_id": f"coll-{os.urandom(12).hex()}",
                "created_at": utc_now_iso(),
            }
            write_private_bytes(manifest_file, canonical_json_bytes(manifest))
        else:
            loaded = json.loads(manifest_file.read_text(encoding="utf-8"))
            if loaded.get("schema") != BUCKET_SCHEMA:
                raise BucketError(f"Unsupported bucket schema in {manifest_file}: {loaded.get('schema')!r}")
        return self.root

    def _store_blob(self, data: bytes, *, filename: str, mime: str | None = None) -> dict[str, Any]:
        safe_name = sanitize_filename(filename)
        digest = sha256_hex(data)
        rel_path = f"blobs/sha256/{digest[:2]}/{digest}"
        abs_path = self._safe_subpath("blobs", "sha256", digest[:2], digest)
        if abs_path.exists():
            existing = abs_path.read_bytes()
            if sha256_hex(existing) != digest:
                raise BucketError(f"Integrity failure: existing blob {abs_path} does not match {digest}")
        else:
            write_private_bytes(abs_path, data)
        return {
            "sha256": digest,
            "byte_length": len(data),
            "mime": mime or guess_mime(safe_name),
            "filename": safe_name,
            "blob_path": rel_path,
        }

    def read_blob(self, blob_ref: dict[str, Any]) -> bytes:
        _validate_blob_ref(
            blob_ref,
            allow_role="role" in blob_ref,
            allow_attachment_id="attachment_id" in blob_ref,
        )
        if not blob_is_retained(blob_ref):
            raise BucketError(
                f"Blob {blob_ref['sha256']} is a reference held by another collector; "
                "resolve it to the retaining collector first"
            )
        abs_path = self._safe_subpath(*Path(blob_ref["blob_path"]).parts)
        if abs_path.is_symlink() or not abs_path.is_file():
            raise BucketError(f"Missing or unsafe blob path: {abs_path}")
        data = abs_path.read_bytes()
        actual = sha256_hex(data)
        if actual != blob_ref["sha256"] or len(data) != blob_ref["byte_length"]:
            raise BucketError(
                f"Integrity mismatch reading {abs_path}: expected {blob_ref['sha256']} ({blob_ref['byte_length']} B), "
                f"got {actual} ({len(data)} B)"
            )
        return data

    def record(
        self,
        *,
        connector: str,
        origin_kind: str,
        system: str,
        instance: str | None,
        upstream_id: str,
        upstream_version: str | None,
        locator: str,
        artifact_bytes: bytes,
        artifact_filename: str,
        artifact_mime: str | None = None,
        renditions: list[RenditionInput] | None = None,
        attachments: list[AttachmentInput] | None = None,
        handling: dict[str, Any],
        metadata: dict[str, Any] | None = None,
        scan_completeness: str = "complete",
        observed_at: str | None = None,
        diff_policy: DiffPolicy | Mapping[str, Any] | None = None,
    ) -> StoredReceipt:
        self.initialize()
        active_policy = DiffPolicy.from_mapping(diff_policy) if diff_policy is not None else self.diff_policy
        norm_handling = _normalize_handling(handling)
        artifact_ref = self._store_blob(artifact_bytes, filename=artifact_filename, mime=artifact_mime)

        stored_renditions: list[dict[str, Any]] = []
        for rend in sorted(renditions or (), key=lambda r: (r.role, r.filename)):
            ref = self._store_blob(rend.data, filename=rend.filename, mime=rend.mime)
            stored_renditions.append({"role": rend.role, **ref})

        stored_attachments: list[dict[str, Any]] = []
        for att in sorted(attachments or (), key=lambda a: (a.attachment_id, a.filename)):
            ref = self._store_blob(att.data, filename=att.filename, mime=att.mime)
            stored_attachments.append({"attachment_id": att.attachment_id, **ref})

        origin = {
            "connector": connector,
            "kind": origin_kind,
            "system": system,
            "instance": instance,
            "upstream_id": upstream_id,
            "upstream_version": upstream_version,
            "locator": locator,
        }
        return self._persist_receipt(
            origin=origin,
            artifact_ref=artifact_ref,
            renditions=stored_renditions,
            attachments=stored_attachments,
            handling=norm_handling,
            metadata=metadata,
            scan_completeness=scan_completeness,
            observed_at=observed_at,
            policy=active_policy,
        )

    def _persist_receipt(
        self,
        *,
        origin: dict[str, Any],
        artifact_ref: dict[str, Any],
        renditions: list[dict[str, Any]],
        attachments: list[dict[str, Any]],
        handling: dict[str, Any],
        metadata: dict[str, Any] | None,
        scan_completeness: str,
        observed_at: str | None,
        policy: DiffPolicy,
        via: list[dict[str, str]] | None = None,
        federation: dict[str, Any] | None = None,
        source_event: tuple[str, int] | None = None,
    ) -> StoredReceipt:
        with self.lock():
            return self._persist_receipt_locked(
                origin=origin,
                artifact_ref=artifact_ref,
                renditions=renditions,
                attachments=attachments,
                handling=handling,
                metadata=metadata,
                scan_completeness=scan_completeness,
                observed_at=observed_at,
                policy=policy,
                via=via,
                federation=federation,
                source_event=source_event,
            )

    def _persist_receipt_locked(
        self,
        *,
        origin: dict[str, Any],
        artifact_ref: dict[str, Any],
        renditions: list[dict[str, Any]],
        attachments: list[dict[str, Any]],
        handling: dict[str, Any],
        metadata: dict[str, Any] | None,
        scan_completeness: str,
        observed_at: str | None,
        policy: DiffPolicy,
        via: list[dict[str, str]] | None,
        federation: dict[str, Any] | None,
        source_event: tuple[str, int] | None,
    ) -> StoredReceipt:
        receipt_id = compute_receipt_id(
            origin=origin,
            artifact_sha256=artifact_ref["sha256"],
            renditions=renditions,
            attachments=attachments,
            scan_completeness=scan_completeness,
            handling=handling,
            federation=federation,
            via=via,
        )
        receipt_path = self._safe_subpath("receipts", f"{receipt_id}.json")
        if receipt_path.exists():
            existing = validate_receipt(json.loads(receipt_path.read_text(encoding="utf-8")))
            if self._peer_event_already_applied(existing, source_event):
                return StoredReceipt(receipt=existing, receipt_path=receipt_path, created=False, diff=None)
            with self.lock():
                diff = self.sync_upstream_index(existing, policy=policy, source_event=source_event)
                self._note_in_catalog(existing)
            return StoredReceipt(receipt=existing, receipt_path=receipt_path, created=False, diff=diff)

        payload: dict[str, Any] = {
            "schema": RECEIPT_SCHEMA,
            "receipt_id": receipt_id,
            "observed_at": observed_at or utc_now_iso(),
            "scan_completeness": scan_completeness,
            "origin": origin,
            "artifact": artifact_ref,
            "renditions": renditions,
            "attachments": attachments,
            "handling": handling,
            "metadata": dict(metadata or {}),
        }
        if federation is not None:
            payload["via"] = via
            payload["federation"] = federation
        receipt = validate_receipt(payload)
        write_private_bytes(receipt_path, canonical_json_bytes(receipt))
        with self.lock():
            diff = self.sync_upstream_index(receipt, policy=policy, source_event=source_event)
            self._note_in_catalog(receipt)
        return StoredReceipt(receipt=receipt, receipt_path=receipt_path, created=True, diff=diff)

    def _note_in_catalog(self, receipt: dict[str, Any]) -> None:
        """Keep an existing derived lookup catalog current; never creates one."""
        from collector.catalog import Catalog

        Catalog(self).note_receipt(receipt)

    def _peer_event_already_applied(self, receipt: dict[str, Any], source_event: tuple[str, int] | None) -> bool:
        """True when this peer change event (collector_id, seq) was already applied to the item's history.

        Replays (cursor resets) are skipped, while a genuine reversion to an earlier receipt arrives as a
        new peer event and still advances `latest`.
        """
        if source_event is None:
            return False
        entry = self.get_upstream_index(receipt_upstream_key(receipt))
        applied = (entry or {}).get("peer_seq", {}).get(source_event[0], 0)
        return source_event[1] <= applied

    @staticmethod
    def _apply_peer_event(entry: dict[str, Any], source_event: tuple[str, int] | None) -> bool:
        """Raise `entry["peer_seq"]` for the peer's (collector_id, seq); True when the entry changed."""
        if source_event is None:
            return False
        peer_seq = dict(entry.get("peer_seq") or {})
        peer_seq[source_event[0]] = max(source_event[1], peer_seq.get(source_event[0], 0))
        changed = entry.get("peer_seq") != peer_seq
        entry["peer_seq"] = peer_seq
        return changed

    def record_federated(
        self,
        *,
        origin: dict[str, Any],
        federation: dict[str, Any],
        via: list[dict[str, str]],
        artifact: dict[str, Any],
        renditions: list[dict[str, Any]],
        attachments: list[dict[str, Any]],
        handling: dict[str, Any],
        metadata: dict[str, Any] | None = None,
        scan_completeness: str = "complete",
        source_event: tuple[str, int] | None = None,
    ) -> StoredReceipt:
        """Record a receipt for an item held by another collector (blob refs already verified by the caller).

        `source_event` is the peer's (collector_id, seq); applying it twice is a no-op.
        """
        self.initialize()
        return self._persist_receipt(
            origin=origin,
            artifact_ref=artifact,
            renditions=renditions,
            attachments=attachments,
            handling=_normalize_handling(handling),
            metadata=metadata,
            scan_completeness=scan_completeness,
            observed_at=None,
            policy=self.diff_policy,
            via=via,
            federation=federation,
            source_event=source_event,
        )

    def store_blob_bytes(self, data: bytes, *, filename: str, mime: str | None = None) -> dict[str, Any]:
        """Store verified bytes and return their blob reference (used when mirroring a peer)."""
        self.initialize()
        return self._store_blob(data, filename=filename, mime=mime)

    def peek_collector_id(self) -> str | None:
        """Read the stable collector_id without writing (safe on a peer's bucket)."""
        manifest_file = self._safe_subpath(BUCKET_MANIFEST)
        if manifest_file.is_symlink() or not manifest_file.is_file():
            return None
        existing = json.loads(manifest_file.read_text(encoding="utf-8")).get("collector_id")
        if existing is None:
            return None
        if not isinstance(existing, str) or not COLLECTOR_ID_RE.fullmatch(existing):
            raise BucketError(f"Invalid collector_id in {manifest_file}: {existing!r}")
        return existing

    def collector_id(self) -> str:
        """Return this bucket's stable collector_id, assigning one on first use."""
        self.initialize()
        with self.lock():
            manifest_file = self._safe_subpath(BUCKET_MANIFEST)
            loaded = json.loads(manifest_file.read_text(encoding="utf-8"))
            existing = loaded.get("collector_id")
            if existing is not None:
                if not isinstance(existing, str) or not COLLECTOR_ID_RE.fullmatch(existing):
                    raise BucketError(f"Invalid collector_id in {manifest_file}: {existing!r}")
                return existing
            loaded["collector_id"] = f"coll-{os.urandom(12).hex()}"
            write_private_bytes(manifest_file, canonical_json_bytes(loaded))
            return str(loaded["collector_id"])

    @staticmethod
    def _new_upstream_index_entry(receipt: Mapping[str, Any]) -> dict[str, Any]:
        origin = receipt["origin"]
        return {
            "origin": {
                "connector": origin["connector"],
                "system": origin["system"],
                "instance": origin["instance"],
                "upstream_id": origin["upstream_id"],
            },
            "latest_receipt_id": None,
            "latest_material_receipt_id": None,
            "latest_diff": None,
            "last_change_seq": None,
            "history": [],
        }

    def _reconcile_same_latest_receipt(
        self,
        *,
        key: str,
        index_path: Path,
        entry: dict[str, Any],
        receipt: dict[str, Any],
        policy: DiffPolicy,
    ) -> tuple[dict[str, Any] | None, str | None]:
        """Return `(identical_diff, None)` if the feed recorded `receipt`, else `(None, recovered_prev)`."""
        from collector.changes import read_all_changes

        events = read_all_changes(self)
        last_for_key = next((ev for ev in reversed(events) if ev["upstream_key"] == key), None)
        if last_for_key is not None and last_for_key["receipt_id"] == receipt["receipt_id"]:
            if entry.get("last_change_seq") != last_for_key["seq"]:
                entry["last_change_seq"] = last_for_key["seq"]
                write_private_bytes(index_path, canonical_json_bytes(entry))
            return classify_receipt_diff(receipt, receipt, bucket=self, policy=policy), None
        for hist in reversed(entry.get("history") or ()):
            if hist.get("receipt_id") == receipt["receipt_id"]:
                return None, hist.get("previous_receipt_id")
        return None, None

    def _classify_upstream_transition(
        self,
        prev_latest: str | None,
        receipt: dict[str, Any],
        *,
        policy: DiffPolicy,
    ) -> dict[str, Any]:
        from collector.changes import normalize_diff_info

        prev_receipt = self.get_receipt(prev_latest) if prev_latest else None
        # Reference receipts have no local bytes to read; diffing then fails closed to material
        # unless the peer's own classification is supplied through metadata["diff"].
        diff_bucket = (
            self
            if receipt_is_retained(receipt) and (prev_receipt is None or receipt_is_retained(prev_receipt))
            else None
        )
        diff = classify_receipt_diff(prev_receipt, receipt, bucket=diff_bucket, policy=policy)
        meta_diff = (receipt.get("metadata") or {}).get("diff")
        if isinstance(meta_diff, Mapping):
            norm_override = normalize_diff_info(receipt, previous_receipt_id=prev_latest, diff=meta_diff)
            diff = {
                **diff,
                "classification": norm_override["classification"],
                "changed_fields": norm_override["changed_fields"] or diff["changed_fields"],
                "changed_sections": norm_override["changed_sections"] or diff["changed_sections"],
            }
        return diff

    def sync_upstream_index(
        self,
        receipt: dict[str, Any],
        *,
        policy: DiffPolicy | None = None,
        source_event: tuple[str, int] | None = None,
    ) -> dict[str, Any]:
        """Advance or verify the upstream index and change feed for `receipt`.

        A peer `source_event` is recorded in the same index write.
        """
        from collector.changes import append_change_event, is_material_classification

        active_policy = policy or self.diff_policy
        with self.lock():
            key = receipt_upstream_key(receipt)
            index_path = self._safe_subpath("index", "by-upstream", f"{key}.json")
            entry = (
                json.loads(index_path.read_text(encoding="utf-8"))
                if index_path.exists()
                else self._new_upstream_index_entry(receipt)
            )
            prev_latest = entry.get("latest_receipt_id")
            if prev_latest == receipt["receipt_id"]:
                identical_diff, prev_latest = self._reconcile_same_latest_receipt(
                    key=key,
                    index_path=index_path,
                    entry=entry,
                    receipt=receipt,
                    policy=active_policy,
                )
                if identical_diff is not None:
                    if self._apply_peer_event(entry, source_event):
                        write_private_bytes(index_path, canonical_json_bytes(entry))
                    return identical_diff

            diff = self._classify_upstream_transition(prev_latest, receipt, policy=active_policy)
            diff_info = {
                "classification": diff["classification"],
                "changed_fields": diff["changed_fields"],
                "changed_sections": diff["changed_sections"],
            }
            event = append_change_event(self, receipt=receipt, previous_receipt_id=prev_latest, diff_info=diff_info)
            summary = {
                "receipt_id": receipt["receipt_id"],
                "previous_receipt_id": prev_latest,
                "observed_at": receipt["observed_at"],
                "upstream_version": receipt["origin"]["upstream_version"],
                "artifact_sha256": receipt["artifact"]["sha256"],
                "scan_completeness": receipt["scan_completeness"],
                **diff_info,
                "diff": diff,
            }
            if not any(h["receipt_id"] == receipt["receipt_id"] for h in entry["history"]):
                entry["history"].append(summary)
                entry["latest_diff"] = diff
            elif prev_latest != receipt["receipt_id"]:
                entry["latest_diff"] = diff

            entry["latest_receipt_id"] = receipt["receipt_id"]
            entry["last_change_seq"] = event["seq"]
            if receipt["scan_completeness"] == "complete" and (
                is_material_classification(diff["classification"])
                or is_material_diff(diff)
                or not entry.get("latest_material_receipt_id")
            ):
                entry["latest_material_receipt_id"] = receipt["receipt_id"]
            self._apply_peer_event(entry, source_event)
            write_private_bytes(index_path, canonical_json_bytes(entry))
            return diff

    def get_upstream_index(self, origin_or_key: Mapping[str, Any] | str) -> dict[str, Any] | None:
        key = origin_or_key if isinstance(origin_or_key, str) else compute_upstream_key(dict(origin_or_key))
        if not isinstance(key, str) or len(key) != 24 or any(c not in "0123456789abcdef" for c in key):
            raise BucketError(f"Invalid upstream index key: {key!r}")
        index_path = self._safe_subpath("index", "by-upstream", f"{key}.json")
        if not index_path.is_file():
            return None
        return json.loads(index_path.read_text(encoding="utf-8"))

    def iter_upstream_entries(self) -> Iterator[dict[str, Any]]:
        """Yield every upstream index entry in key order, refusing symlinked storage paths."""
        assert_safe_storage_path(self.upstream_index_dir)
        if not self.upstream_index_dir.is_dir():
            return
        for idx_file in sorted(self.upstream_index_dir.glob("*.json")):
            assert_safe_storage_path(idx_file)
            yield json.loads(idx_file.read_text(encoding="utf-8"))

    def diff_receipts(
        self,
        previous_receipt_id: str | None,
        current_receipt_id: str,
        *,
        policy: DiffPolicy | Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        curr = self.get_receipt(current_receipt_id)
        prev = self.get_receipt(previous_receipt_id) if previous_receipt_id is not None else None
        return classify_receipt_diff(
            prev,
            curr,
            bucket=self,
            policy=DiffPolicy.from_mapping(policy) if policy is not None else self.diff_policy,
        )

    def get_receipt(self, receipt_id: str) -> dict[str, Any]:
        if not RECEIPT_ID_RE.fullmatch(receipt_id):
            raise BucketError(f"Invalid receipt_id: {receipt_id!r}")
        path = self._safe_subpath("receipts", f"{receipt_id}.json")
        if not path.is_file():
            raise BucketError(f"Receipt not found: {receipt_id}")
        return validate_receipt(json.loads(path.read_text(encoding="utf-8")))

    def iter_receipts(
        self,
        *,
        connector: str | None = None,
        system: str | None = None,
        latest_only: bool = False,
    ) -> list[dict[str, Any]]:
        assert_safe_storage_path(self.root)
        if not self.receipts_dir.exists():
            return []
        assert_safe_storage_path(self.receipts_dir)
        if latest_only and self.upstream_index_dir.exists():
            receipts = [
                self.get_receipt(entry["latest_receipt_id"])
                for entry in self.iter_upstream_entries()
                if entry.get("latest_receipt_id")
            ]
        else:
            receipts = []
            for path in sorted(self.receipts_dir.glob("rcpt-*.json")):
                assert_safe_storage_path(path)
                receipts.append(validate_receipt(json.loads(path.read_text(encoding="utf-8"))))
        filtered = [
            r
            for r in receipts
            if (connector is None or r["origin"]["connector"] == connector)
            and (system is None or r["origin"]["system"] == system)
        ]
        return sorted(filtered, key=lambda r: (r["observed_at"], r["receipt_id"]))

    def verify(self) -> dict[str, int]:
        """Verify every stored receipt and referenced SHA-256 blob on disk.

        A directory without `collector-bucket.json` is not a bucket, so a mistyped path never verifies as an
        empty, healthy one.
        """
        manifest_file = self._safe_subpath(BUCKET_MANIFEST)
        if manifest_file.is_symlink() or not manifest_file.is_file():
            raise BucketError(f"Not a collector bucket (missing {BUCKET_MANIFEST}): {self.root}")
        receipts = self.iter_receipts()
        blobs_checked = 0
        unretained = 0
        for receipt in receipts:
            for ref in (receipt["artifact"], *receipt["renditions"], *receipt["attachments"]):
                if not blob_is_retained(ref):
                    unretained += 1
                    continue
                self.read_blob(ref)
                blobs_checked += 1
        report = {"receipts_verified": len(receipts), "blob_refs_verified": blobs_checked}
        if unretained:
            report["blob_refs_unretained"] = unretained
        return report
