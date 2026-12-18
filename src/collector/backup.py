"""Non-destructive off-host backup of a bucket and isolated restore-verify drill.

A backup copies immutable ``blobs/sha256/`` and ``receipts/`` objects to a remote
with put-if-absent semantics (never overwrite, never delete) and records a
hashed ``collector.backup/v1`` snapshot manifest covering ``index/``, ``state/``
and the bucket manifest. The manifest is written last, so a snapshot is visible
only when every object it names is already stored. Restore-verify rebuilds a
snapshot in an isolated private directory and re-verifies every byte.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import stat
import subprocess
import tempfile
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from collector.bucket import (
    BucketError,
    CollectorBucket,
    assert_safe_storage_path,
    canonical_json_bytes,
    ensure_private_directory,
    paths_overlap,
    read_regular_file_bytes,
    utc_now_iso,
    validate_receipt,
    write_private_bytes,
)
from collector.changes import read_all_changes
from collector.constants import (
    BACKUP_MARKER,
    BACKUP_MARKER_SCHEMA,
    BACKUP_SCHEMA,
    BACKUP_SNAPSHOT_ID_RE,
    BUCKET_MANIFEST,
    BUCKET_SCHEMA,
    CATALOG_RELATIVE,
    CURSOR_STATE_FILENAME,
    INVENTORY_RELATIVE,
    RECEIPT_ID_RE,
    SHA256_RE,
)
from collector.cursors import CursorStore
from collector.handling import sha256_hex

S3_SCHEME = "s3://"
SNAPSHOT_PREFIX = "snapshots/"
SNAPSHOT_FILES_PREFIX = "snapshot-files/sha256/"
MANIFEST_NAME = "manifest.json"
MANIFEST_DIGEST_NAME = "manifest.sha256"
_PATH_PART_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,199}$")
_SNAPSHOT_ROOTS = ("index", "state")
_SKIPPED_STATE_FILES = frozenset({".bucket.lock"})


class BackupError(BucketError):
    """Raised when a backup, remote object, or restore invariant is violated."""


# --- remotes ---------------------------------------------------------------


class BackupRemote:
    """Append-only object store: list, put-if-absent, get. No delete or overwrite."""

    def describe(self) -> str:
        raise NotImplementedError

    def list_keys(self, prefix: str) -> set[str]:
        raise NotImplementedError

    def put_if_absent(self, key: str, data: bytes) -> bool:
        """Store ``data`` unless ``key`` exists. Return True when stored, False when present."""
        raise NotImplementedError

    def get(self, key: str) -> bytes:
        raise NotImplementedError


def _check_key(key: str) -> str:
    parts = key.split("/")
    if not key or key.startswith("/") or any(part in {"", ".", ".."} for part in parts):
        raise BackupError(f"Unsafe remote key: {key!r}")
    return key


class LocalRemote(BackupRemote):
    """Directory-backed remote (private ``0700``/``0600``) for drills and mounted media."""

    def __init__(self, root: Path | str) -> None:
        self.root = assert_safe_storage_path(root)

    def describe(self) -> str:
        return str(self.root)

    def _path(self, key: str) -> Path:
        return assert_safe_storage_path(self.root.joinpath(*_check_key(key).split("/")))

    def list_keys(self, prefix: str) -> set[str]:
        base = self.root
        if not base.exists():
            return set()
        assert_safe_storage_path(base)
        found: set[str] = set()
        for dirpath, dirnames, filenames in os.walk(base, followlinks=False):
            dirnames[:] = [d for d in dirnames if not Path(dirpath, d).is_symlink()]
            for name in filenames:
                if name.startswith(".") and ".tmp." in name:
                    continue
                key = Path(dirpath, name).relative_to(base).as_posix()
                if key.startswith(prefix):
                    found.add(key)
        return found

    def put_if_absent(self, key: str, data: bytes) -> bool:
        target = self._path(key)
        if not self.root.exists():
            ensure_private_directory(self.root)
        target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        for directory in (self.root, *[p for p in target.parents if self.root in p.parents]):
            os.chmod(directory, 0o700)
        tmp = target.with_name(f".{target.name}.tmp.{os.getpid()}")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0), 0o600)
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
            try:
                os.link(tmp, target)  # atomic: fails when the target already exists
            except FileExistsError:
                return False
            return True
        finally:
            tmp.unlink(missing_ok=True)

    def get(self, key: str) -> bytes:
        path = self._path(key)
        if not path.is_file():
            raise BackupError(f"Remote object not found: {key}")
        return read_regular_file_bytes(path, error_cls=BackupError)


Runner = Callable[[Sequence[str]], "subprocess.CompletedProcess[str]"]


def _run_aws(argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
    try:
        return subprocess.run(list(argv), capture_output=True, text=True, check=False)
    except FileNotFoundError as exc:
        raise BackupError("The 'aws' CLI is required for s3:// remotes but was not found on PATH") from exc


class S3Remote(BackupRemote):
    """S3 remote driven by the ``aws s3api`` CLI (credentials come from the AWS environment).

    Uploads use conditional writes (``--if-none-match "*"``) and SSE-KMS, and no
    code path deletes or overwrites an object.
    """

    def __init__(
        self,
        bucket: str,
        prefix: str = "",
        *,
        kms_key_id: str | None = None,
        runner: Runner = _run_aws,
    ) -> None:
        if not bucket or "/" in bucket:
            raise BackupError(f"Invalid S3 bucket name: {bucket!r}")
        self.bucket = bucket
        self.prefix = prefix.strip("/")
        self.kms_key_id = kms_key_id
        self._runner = runner

    def describe(self) -> str:
        return f"{S3_SCHEME}{self.bucket}/{self.prefix}".rstrip("/")

    def _full(self, key: str) -> str:
        _check_key(key)
        return f"{self.prefix}/{key}" if self.prefix else key

    def _aws(self, *args: str) -> subprocess.CompletedProcess[str]:
        return self._runner(["aws", "s3api", *args])

    def list_keys(self, prefix: str) -> set[str]:
        full_prefix = f"{self.prefix}/{prefix}" if self.prefix else prefix
        proc = self._aws(
            "list-objects-v2", "--bucket", self.bucket, "--prefix", full_prefix, "--query", "Contents[].Key",
            "--output", "json",
        )  # fmt: skip
        if proc.returncode != 0:
            raise BackupError(f"aws s3api list-objects-v2 failed: {proc.stderr.strip()}")
        keys = json.loads(proc.stdout or "null") or []
        strip = f"{self.prefix}/" if self.prefix else ""
        return {k[len(strip) :] for k in keys if k.startswith(strip)}

    def put_if_absent(self, key: str, data: bytes) -> bool:
        with tempfile.TemporaryDirectory(prefix="collector-s3-") as tmp:
            body = Path(tmp) / "body"
            write_private_bytes(body, data, check_ancestors=False)
            args = [
                "put-object", "--bucket", self.bucket, "--key", self._full(key), "--body", str(body),
                "--if-none-match", "*", "--checksum-algorithm", "SHA256",
                "--server-side-encryption", "aws:kms",
            ]  # fmt: skip
            if self.kms_key_id:
                args += ["--ssekms-key-id", self.kms_key_id]
            proc = self._aws(*args)
        if proc.returncode == 0:
            return True
        err = proc.stderr or ""
        if "PreconditionFailed" in err or "ConditionalRequestConflict" in err:
            return False
        raise BackupError(f"aws s3api put-object failed for {key}: {err.strip()}")

    def get(self, key: str) -> bytes:
        with tempfile.TemporaryDirectory(prefix="collector-s3-") as tmp:
            out = Path(tmp) / "object"
            proc = self._aws("get-object", "--bucket", self.bucket, "--key", self._full(key), str(out))
            if proc.returncode != 0:
                raise BackupError(f"aws s3api get-object failed for {key}: {proc.stderr.strip()}")
            return out.read_bytes()


def parse_remote(spec: str, *, kms_key_id: str | None = None) -> BackupRemote:
    if not spec or not spec.strip():
        raise BackupError("Specify --remote (local directory or s3://bucket/prefix)")
    if spec.startswith(S3_SCHEME):
        bucket, _, prefix = spec[len(S3_SCHEME) :].partition("/")
        return S3Remote(bucket, prefix, kms_key_id=kms_key_id)
    if kms_key_id:
        raise BackupError("--kms-key-id applies only to s3:// remotes")
    return LocalRemote(spec)


# --- snapshot ---------------------------------------------------------------


def _blob_key(digest: str) -> str:
    return f"blobs/sha256/{digest[:2]}/{digest}"


def _snapshot_file_key(digest: str) -> str:
    return f"{SNAPSHOT_FILES_PREFIX}{digest[:2]}/{digest}"


def _validate_rel_path(rel: str) -> str:
    parts = rel.split("/")
    if (
        rel != BUCKET_MANIFEST
        and (len(parts) < 2 or parts[0] not in _SNAPSHOT_ROOTS)
        or not all(_PATH_PART_RE.fullmatch(p) for p in parts)
        or parts[-1] in _SKIPPED_STATE_FILES
    ):
        raise BackupError(f"Unsafe snapshot file path: {rel!r}")
    return rel


def _collect_snapshot_files(bucket: CollectorBucket) -> list[tuple[str, bytes]]:
    files: list[tuple[str, bytes]] = [
        (BUCKET_MANIFEST, read_regular_file_bytes(bucket.manifest_path, error_cls=BackupError))
    ]
    for top in _SNAPSHOT_ROOTS:
        base = assert_safe_storage_path(bucket.root / top)
        if not base.is_dir():
            continue
        for path in sorted(base.rglob("*")):
            if path.is_symlink():
                raise BackupError(f"Refusing symlink inside bucket: {path}")
            if path.is_dir() or path.name in _SKIPPED_STATE_FILES or path.name.startswith("."):
                continue
            rel = path.relative_to(bucket.root).as_posix()
            if rel in (CATALOG_RELATIVE, INVENTORY_RELATIVE):  # disposable caches; rebuilt by reindex or rescan
                continue
            files.append((_validate_rel_path(rel), read_regular_file_bytes(path, error_cls=BackupError)))
    return files


def _read_bucket_objects(bucket: CollectorBucket) -> tuple[list[tuple[str, bytes]], dict[str, bytes], dict[str, bytes]]:
    """Read index/state files, then receipts and blobs, under the bucket lock."""
    with bucket.lock():
        files = _collect_snapshot_files(bucket)
        receipts: dict[str, bytes] = {}
        if bucket.receipts_dir.is_dir():
            assert_safe_storage_path(bucket.receipts_dir)
            for path in sorted(bucket.receipts_dir.glob("rcpt-*.json")):
                data = read_regular_file_bytes(path, error_cls=BackupError)
                receipt = validate_receipt(json.loads(data))
                if path.name != f"{receipt['receipt_id']}.json":
                    raise BackupError(f"Receipt file name does not match receipt_id: {path}")
                receipts[receipt["receipt_id"]] = data
        blobs: dict[str, bytes] = {}
        if bucket.blobs_dir.is_dir():
            assert_safe_storage_path(bucket.blobs_dir)
            for path in sorted(bucket.blobs_dir.glob("*/*")):
                if path.name.startswith(".") and ".tmp." in path.name:
                    continue
                data = read_regular_file_bytes(path, error_cls=BackupError)
                if (
                    not SHA256_RE.fullmatch(path.name)
                    or sha256_hex(data) != path.name
                    or path.parent.name != path.name[:2]
                ):
                    raise BackupError(f"Integrity failure: blob {path} does not match its SHA-256 name")
                blobs[path.name] = data
        for data in receipts.values():
            receipt = json.loads(data)
            for ref in (receipt["artifact"], *receipt["renditions"], *receipt["attachments"]):
                if ref["sha256"] not in blobs:
                    raise BackupError(
                        f"Receipt {receipt['receipt_id']} references missing local blob {ref['sha256']}; "
                        "refusing to publish an unrestorable snapshot (earlier snapshots remain intact)"
                    )
    return files, receipts, blobs


def _check_references(
    ids: set[str],
    index_entries: Mapping[str, Mapping[str, Any]],
    event_receipt_ids: Sequence[str],
    cursor_profiles: Mapping[str, Any],
    profile: str | None,
) -> int:
    """Refuse dangling index/change-feed receipt references and cursors of other profiles.

    One validator serves pre-publish (on captured bytes) and post-restore (on the restored tree), so both
    refuse the same broken inputs. Returns the number of index history entries.
    """
    history_entries = 0
    for name, entry in index_entries.items():
        history = entry.get("history", [])
        referenced = [h["receipt_id"] for h in history]
        if entry.get("latest_receipt_id"):
            referenced.append(entry["latest_receipt_id"])
        missing = sorted({r for r in referenced if r not in ids})
        if missing:
            raise BackupError(f"Index {name} references missing receipts {missing}; refusing a broken snapshot")
        history_entries += len(history)
    if any(r not in ids for r in event_receipt_ids):
        raise BackupError("Change feed references a missing receipt; refusing a broken snapshot")
    if profile is not None:
        foreign = sorted(k for k, owner in cursor_profiles.items() if owner != profile)
        if foreign:
            raise BackupError(f"Cursors belong to other profiles than {profile!r}: {foreign}")
    return history_entries


def _check_captured_references(
    files: list[tuple[str, bytes]], receipts: Mapping[str, bytes], profile: str | None
) -> None:
    """Check index, change-feed and cursor invariants on the captured bytes (what restore will enforce)."""
    entries: dict[str, Mapping[str, Any]] = {}
    event_ids: list[str] = []
    cursor_profiles: dict[str, Any] = {}
    for rel, data in files:
        if rel.startswith("index/by-upstream/"):
            entries[rel] = json.loads(data)
        elif rel == "index/changes.jsonl":
            event_ids = [json.loads(line)["receipt_id"] for line in data.decode("utf-8").splitlines() if line.strip()]
        elif rel == f"state/{CURSOR_STATE_FILENAME}":
            cursor_profiles = {k: v.get("profile") for k, v in json.loads(data).get("scopes", {}).items()}
    _check_references(set(receipts), entries, event_ids, cursor_profiles, profile)


def _marker_bytes(profile: str | None) -> bytes:
    return canonical_json_bytes({"schema": BACKUP_MARKER_SCHEMA, "profile": profile})


def _ensure_marker(remote: BackupRemote, profile: str | None) -> None:
    expected = _marker_bytes(profile)
    if remote.put_if_absent(BACKUP_MARKER, expected):
        return
    existing = json.loads(remote.get(BACKUP_MARKER))
    if existing.get("schema") != BACKUP_MARKER_SCHEMA or existing.get("profile") != profile:
        raise BackupError(
            f"Remote {remote.describe()} is bound to profile {existing.get('profile')!r}; "
            f"refusing to back up profile {profile!r} into it (use one remote prefix per profile)"
        )


def backup_bucket(
    bucket: CollectorBucket,
    remote: BackupRemote,
    *,
    profile: str | None = None,
) -> dict[str, Any]:
    """Copy immutable objects to ``remote`` (put-if-absent) and publish a hashed snapshot manifest."""
    if not bucket.manifest_path.is_file():
        raise BackupError(f"Not an initialized bucket: {bucket.root}")
    if isinstance(remote, LocalRemote) and paths_overlap(bucket.root, remote.root):
        raise BackupError("Backup remote must not overlap the source bucket")
    files, receipts, blobs = _read_bucket_objects(bucket)
    _ensure_marker(remote, profile)
    _check_captured_references(files, receipts, profile)

    existing = remote.list_keys("blobs/") | remote.list_keys("receipts/") | remote.list_keys(SNAPSHOT_FILES_PREFIX)
    stored = skipped = 0

    def push(key: str, data: bytes) -> None:
        nonlocal stored, skipped
        if key not in existing and remote.put_if_absent(key, data):
            stored += 1
            return
        # Never trust a present object: read it back and refuse to publish over a mismatch.
        if remote.get(key) != data:
            raise BackupError(
                f"Remote object {key} in {remote.describe()} differs from the local bytes; "
                "refusing to publish a snapshot that would not restore (remote objects are never overwritten)"
            )
        skipped += 1

    for digest, data in sorted(blobs.items()):
        push(_blob_key(digest), data)
    for receipt_id, data in sorted(receipts.items()):
        push(f"receipts/{receipt_id}.json", data)
    file_entries = []
    for rel, data in files:
        digest = sha256_hex(data)
        push(_snapshot_file_key(digest), data)
        file_entries.append({"path": rel, "sha256": digest, "byte_length": len(data)})

    manifest: dict[str, Any] = {
        "schema": BACKUP_SCHEMA,
        "bucket_schema": BUCKET_SCHEMA,
        "profile": profile,
        "created_at": utc_now_iso(),
        "blobs": [{"sha256": d, "byte_length": len(b)} for d, b in sorted(blobs.items())],
        "receipts": [{"receipt_id": r, "sha256": sha256_hex(b)} for r, b in sorted(receipts.items())],
        "files": file_entries,
    }
    entries_digest = sha256_hex(
        json.dumps({k: manifest[k] for k in ("blobs", "receipts", "files")}, sort_keys=True).encode()
    )
    stamp = manifest["created_at"].replace("-", "").replace(":", "")
    # The zero-padded ordinal records publication order; the timestamp alone cannot (second resolution).
    ordinal = max((_snapshot_ordinal(k) for k in remote.list_keys(SNAPSHOT_PREFIX)), default=0) + 1
    snapshot_id = f"snap-{ordinal:06d}-{stamp}-{entries_digest[:8]}"
    manifest["snapshot_id"] = snapshot_id
    manifest_bytes = canonical_json_bytes(manifest)
    manifest_sha = sha256_hex(manifest_bytes)
    base = f"{SNAPSHOT_PREFIX}{snapshot_id}/"
    # Digest sidecar first, manifest last: a visible manifest implies a complete snapshot.
    # Re-publishing identical content (same second, same state) is a no-op; anything else is refused.
    for name, content in (
        (MANIFEST_DIGEST_NAME, f"{manifest_sha}  {MANIFEST_NAME}\n".encode()),
        (MANIFEST_NAME, manifest_bytes),
    ):
        if not remote.put_if_absent(base + name, content) and remote.get(base + name) != content:
            raise BackupError(f"Snapshot {snapshot_id} already exists in {remote.describe()} with different content")
    return {
        "snapshot_id": snapshot_id,
        "manifest_sha256": manifest_sha,
        "remote": remote.describe(),
        "profile": profile,
        "blobs": len(blobs),
        "receipts": len(receipts),
        "state_files": len(files),
        "objects_stored": stored,
        "objects_already_present": skipped,
    }


def _snapshot_ordinal(key: str) -> int:
    parts = key.split("/")
    return int(parts[1][5:11]) if len(parts) > 1 and BACKUP_SNAPSHOT_ID_RE.fullmatch(parts[1]) else 0


def iter_snapshot_ids(remote: BackupRemote) -> list[str]:
    """Return complete snapshot ids (manifest present) in publication order."""
    return sorted(
        {
            key.split("/")[1]
            for key in remote.list_keys(SNAPSHOT_PREFIX)
            if key.endswith(f"/{MANIFEST_NAME}") and BACKUP_SNAPSHOT_ID_RE.fullmatch(key.split("/")[1])
        }
    )


# --- restore-verify ----------------------------------------------------------


def _latest_snapshot_id(remote: BackupRemote) -> str:
    ids = iter_snapshot_ids(remote)
    if not ids:
        raise BackupError(f"No complete snapshots found in {remote.describe()}")
    return ids[-1]


def _fetch_verified(remote: BackupRemote, key: str, digest: str) -> bytes:
    data = remote.get(key)
    if sha256_hex(data) != digest:
        raise BackupError(f"Tampered or corrupt remote object {key}: SHA-256 does not match {digest}")
    return data


def _load_manifest(remote: BackupRemote, snapshot_id: str, expected_sha256: str | None) -> tuple[dict[str, Any], str]:
    base = f"{SNAPSHOT_PREFIX}{snapshot_id}/"
    manifest_bytes = remote.get(base + MANIFEST_NAME)
    actual = sha256_hex(manifest_bytes)
    sidecar = remote.get(base + MANIFEST_DIGEST_NAME).decode("utf-8", "replace").split()
    if not sidecar or sidecar[0] != actual:
        raise BackupError(f"Snapshot manifest {snapshot_id} does not match its recorded SHA-256")
    if expected_sha256 is not None and expected_sha256.lower() != actual:
        raise BackupError(f"Snapshot manifest SHA-256 {actual} does not match expected {expected_sha256}")
    manifest = json.loads(manifest_bytes)
    keys = {"schema", "bucket_schema", "profile", "created_at", "blobs", "receipts", "files", "snapshot_id"}
    if not isinstance(manifest, dict) or set(manifest) != keys or manifest["schema"] != BACKUP_SCHEMA:
        raise BackupError(f"Invalid backup manifest for {snapshot_id}")
    if manifest["snapshot_id"] != snapshot_id or manifest["bucket_schema"] != BUCKET_SCHEMA:
        raise BackupError(f"Backup manifest identity mismatch for {snapshot_id}")
    return manifest, actual


def _audit_permissions(root: Path) -> int:
    checked = 0
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        for name in (*dirnames, *filenames):
            path = Path(dirpath, name)
            mode = stat.S_IMODE(path.lstat().st_mode)
            if path.is_symlink():
                raise BackupError(f"Restored tree contains a symlink: {path}")
            want = 0o700 if path.is_dir() else 0o600
            if mode != want:
                raise BackupError(f"Restored path {path} has mode {mode:04o}, expected {want:04o}")
            checked += 1
    if stat.S_IMODE(root.stat().st_mode) != 0o700:
        raise BackupError(f"Restored root {root} is not mode 0700")
    return checked + 1


def _check_integrity(bucket: CollectorBucket, manifest: Mapping[str, Any]) -> dict[str, Any]:
    receipts = bucket.iter_receipts()
    ids = {r["receipt_id"] for r in receipts}
    for path in bucket.receipts_dir.glob("rcpt-*.json"):
        if path.stem not in ids:
            raise BackupError(f"Receipt file {path.name} does not match its receipt_id")
    if len(receipts) != len(manifest["receipts"]):
        raise BackupError("Restored receipt count differs from the snapshot manifest")
    verified = bucket.verify()
    entries = {
        idx.name: json.loads(read_regular_file_bytes(idx, error_cls=BackupError))
        for idx in sorted(bucket.upstream_index_dir.glob("*.json"))
    }
    events = read_all_changes(bucket)
    cursors = CursorStore(bucket).load()
    history_entries = _check_references(
        ids,
        entries,
        [e["receipt_id"] for e in events],
        {c.composite_key: c.profile for c in cursors.values()},
        manifest["profile"],
    )
    return {
        **verified,
        "history_entries": history_entries,
        "change_events": len(events),
        "cursor_scopes": len(cursors),
    }


def restore_verify(
    remote: BackupRemote,
    dest: Path | str,
    *,
    snapshot_id: str | None = None,
    expected_manifest_sha256: str | None = None,
    profile: str | None = None,
    live_bucket_root: Path | None = None,
) -> dict[str, Any]:
    """Restore a snapshot into an isolated empty private directory and verify every byte."""
    dest_path = assert_safe_storage_path(dest)
    if live_bucket_root is not None and paths_overlap(dest_path, assert_safe_storage_path(live_bucket_root)):
        raise BackupError("Restore destination must be isolated from the live bucket")
    if isinstance(remote, LocalRemote) and paths_overlap(dest_path, remote.root):
        raise BackupError("Restore destination must not overlap the backup remote")
    if dest_path.exists() and (not dest_path.is_dir() or any(dest_path.iterdir())):
        raise BackupError(f"Restore destination must not exist or must be an empty directory: {dest_path}")
    ensure_private_directory(dest_path)

    chosen = snapshot_id or _latest_snapshot_id(remote)
    if not BACKUP_SNAPSHOT_ID_RE.fullmatch(chosen):
        raise BackupError(f"Invalid snapshot id: {chosen!r}")
    manifest, manifest_sha = _load_manifest(remote, chosen, expected_manifest_sha256)
    if profile is not None and manifest["profile"] != profile:
        raise BackupError(
            f"Snapshot {chosen} belongs to profile {manifest['profile']!r}, not requested profile {profile!r}"
        )

    created_dest = not dest_path.exists()
    try:
        bucket = CollectorBucket(dest_path)
        bucket.initialize()
        for entry in manifest["blobs"]:
            digest = entry["sha256"]
            if not SHA256_RE.fullmatch(digest):
                raise BackupError(f"Invalid blob digest in manifest: {digest!r}")
            data = _fetch_verified(remote, _blob_key(digest), digest)
            if len(data) != entry["byte_length"]:
                raise BackupError(f"Blob {digest} length differs from the snapshot manifest")
            write_private_bytes(dest_path / _blob_key(digest), data)
        for entry in manifest["receipts"]:
            if not RECEIPT_ID_RE.fullmatch(entry["receipt_id"]):
                raise BackupError(f"Invalid receipt id in manifest: {entry['receipt_id']!r}")
            data = _fetch_verified(remote, f"receipts/{entry['receipt_id']}.json", entry["sha256"])
            write_private_bytes(dest_path / "receipts" / f"{entry['receipt_id']}.json", data)
        for entry in manifest["files"]:
            rel = _validate_rel_path(entry["path"])
            if not SHA256_RE.fullmatch(entry["sha256"]):
                raise BackupError(f"Invalid file digest in manifest: {entry['sha256']!r}")
            data = _fetch_verified(remote, _snapshot_file_key(entry["sha256"]), entry["sha256"])
            write_private_bytes(dest_path.joinpath(*rel.split("/")), data)
        checks = _check_integrity(CollectorBucket(dest_path), manifest)
        paths_checked = _audit_permissions(dest_path)
    except BaseException:
        if created_dest:
            shutil.rmtree(dest_path, ignore_errors=True)
        else:
            # Never leave a partially restored tree behind in a pre-existing empty directory.
            for child in list(dest_path.iterdir()):
                shutil.rmtree(child, ignore_errors=True) if child.is_dir() else child.unlink(missing_ok=True)
        raise
    return {
        "status": "verified",
        "snapshot_id": chosen,
        "manifest_sha256": manifest_sha,
        "profile": manifest["profile"],
        "dest": str(dest_path),
        "blobs_restored": len(manifest["blobs"]),
        "receipts_restored": len(manifest["receipts"]),
        "state_files_restored": len(manifest["files"]),
        "paths_permission_checked": paths_checked,
        **checks,
    }
