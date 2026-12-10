"""Container entrypoint: idempotent volume bootstrap plus one-shot, bounded-loop, and verify modes.

The container filesystem contract (all paths overridable through environment variables):

    $COLLECTOR_INSTANCE_ROOT (/var/lib/collector)   private persistent volume, mode 0700
        config/profiles.local.json                  live profile manifest, mode 0600
        bucket/<profile>/   state/<profile>/        per-profile bucket and cursors, mode 0700
        dropbox/<profile>/                          optional manual dropbox
    $COLLECTOR_HANDOFF_ROOT (/mnt/intake-handoff)   volume shared with the Librarian intake container
        <profile>/cohort-inbox/                     written by ``collector sync --export --material-only``
    $COLLECTOR_PROFILES_JSON                        optional inline manifest (for example an ECS ``secrets`` entry
                                                    backed by SSM); takes precedence over $COLLECTOR_PROFILES_SOURCE
    $COLLECTOR_CONFIG_DIR (/run/secrets/collector)  optional mounted 0600 ``atlassian.env`` / ``mail.env``

Secrets normally arrive as ``COLLECTOR_ATLASSIAN_*`` / ``COLLECTOR_MAIL_*`` environment variables.
"""

from __future__ import annotations

import contextlib
import json
import os
import signal
import sys
import threading
from collections.abc import Iterator, Mapping, MutableMapping
from pathlib import Path
from typing import Any

from collector import cli
from collector.bucket import BucketError, assert_safe_storage_path, write_private_bytes
from collector.config import ConfigError
from collector.constants import (
    DEFAULT_HANDOFF_ROOT,
    DEFAULT_INSTANCE_ROOT,
    DEFAULT_PROFILES_SOURCE,
    DEFAULT_SYNC_INTERVAL_SECONDS,
    ENV_HANDOFF_ROOT,
    ENV_INSTANCE_ROOT,
    ENV_PROFILE,
    ENV_PROFILES_JSON,
    ENV_PROFILES_SOURCE,
    ENV_SYNC_INTERVAL,
    ENV_SYNC_MAX_ITERATIONS,
    PROFILES_LOCAL_RELATIVE,
)
from collector.instance import (
    init_instance,
    load_profiles_manifest,
    resolve_instance_root,
    resolve_profile,
    resolve_profiles_config_path,
)

EXIT_CONFIG = 78  # sysexits EX_CONFIG: the volume, manifest, or environment is unusable.
MODES = ("bootstrap", "once", "loop", "verify")
USAGE = (
    "usage: collector-container {bootstrap|once [sync args]|loop [sync args]|verify|<collector args...>}\n"
    f"environment: {ENV_INSTANCE_ROOT}, {ENV_PROFILE}, {ENV_PROFILES_SOURCE}, {ENV_HANDOFF_ROOT}, "
    f"{ENV_SYNC_INTERVAL}, {ENV_SYNC_MAX_ITERATIONS}"
)


@contextlib.contextmanager
def _process_environment(environ: Mapping[str, str]) -> Iterator[None]:
    """Make ``environ`` the process environment while collector modules read ``os.environ``."""
    if environ is os.environ:
        yield
        return
    saved = dict(os.environ)
    target: MutableMapping[str, str] = os.environ
    target.clear()
    target.update(environ)
    try:
        yield
    finally:
        target.clear()
        target.update(saved)


def _instance_root(environ: Mapping[str, str]) -> Path:
    raw = environ.get(ENV_INSTANCE_ROOT, "").strip() or DEFAULT_INSTANCE_ROOT
    return resolve_instance_root(raw, environ)


def _require_profile(environ: Mapping[str, str]) -> str:
    name = environ.get(ENV_PROFILE, "").strip()
    if not name:
        raise ConfigError(f"Set {ENV_PROFILE} to the profile this container collects")
    return name


def _ensure_private_root(root: Path) -> None:
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    try:
        os.chmod(root, 0o700)
    except PermissionError as exc:
        raise ConfigError(
            f"Cannot restrict {root} to 0700; the volume must be owned by the container user "
            "(see COLLECTOR_UID/COLLECTOR_GID)"
        ) from exc


def _install_profiles_manifest(root: Path, environ: Mapping[str, str]) -> Path:
    """Install the declarative manifest (inline JSON or source file) on the volume as a 0600 live manifest."""
    live = resolve_profiles_config_path(root, None, environ)
    inline = environ.get(ENV_PROFILES_JSON, "").strip()
    if inline:
        try:
            json.loads(inline)
        except json.JSONDecodeError as exc:
            raise ConfigError(f"{ENV_PROFILES_JSON} is not valid JSON: {exc}") from exc
        data = (inline + "\n").encode("utf-8")
        if not live.is_file() or live.is_symlink() or live.read_bytes() != data:
            write_private_bytes(live, data)
        return live
    configured = environ.get(ENV_PROFILES_SOURCE)
    explicit = configured is not None and configured.strip() != ""
    source_path = Path(configured.strip() if explicit and configured else DEFAULT_PROFILES_SOURCE)
    if configured is not None and not explicit:
        return live  # Source disabled: use only the manifest already on the volume.
    if not source_path.is_file():
        if explicit:
            raise ConfigError(f"Profiles manifest source does not exist: {source_path}")
        return live
    if source_path.absolute() == live.absolute():
        return live
    if source_path.is_symlink() and not source_path.resolve().is_file():
        raise ConfigError(f"Profiles manifest source is not a regular file: {source_path}")
    data = source_path.read_bytes()
    if not live.is_file() or live.is_symlink() or live.read_bytes() != data:
        write_private_bytes(live, data)
    return live


def bootstrap(environ: Mapping[str, str]) -> dict[str, Any]:
    """Initialize an empty or existing volume. Safe to run on every container start."""
    root = _instance_root(environ)
    _ensure_private_root(root)
    live = _install_profiles_manifest(root, environ)
    if not live.is_file():
        raise ConfigError(
            f"No profiles manifest found; mount one at {DEFAULT_PROFILES_SOURCE} "
            f"or set {ENV_PROFILES_SOURCE} (live copy: {root / PROFILES_LOCAL_RELATIVE})"
        )
    handoff = Path(environ.get(ENV_HANDOFF_ROOT, "").strip() or DEFAULT_HANDOFF_ROOT)
    handoff = assert_safe_storage_path(handoff, error_cls=ConfigError)
    handoff.mkdir(parents=True, exist_ok=True, mode=0o700)
    _ensure_private_root(handoff)

    doc = init_instance(instance_root=root, profiles_config=live, environ=environ)
    manifest = load_profiles_manifest(instance_root=root, profiles_config=live, environ=environ)
    for name in manifest.profiles:
        with contextlib.suppress(OSError):  # An optional dropbox mount may be read-only.
            dropbox = root / "dropbox" / name
            dropbox.mkdir(parents=True, exist_ok=True, mode=0o700)
    selected = environ.get(ENV_PROFILE, "").strip() or None
    if selected is not None:
        resolve_profile(selected, instance_root=root, profiles_config=live, environ=environ)
    return {**doc, "profile": selected}


def _positive_int(environ: Mapping[str, str], key: str, *, default: int | None, minimum: int) -> int | None:
    raw = environ.get(key, "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ConfigError(f"{key} must be an integer, got {raw!r}") from exc
    if value < minimum:
        raise ConfigError(f"{key} must be >= {minimum}, got {value}")
    return value


def _cli_args(root: Path, profile: str, *rest: str) -> list[str]:
    return ["--root", str(root), "--profile", profile, *rest]


def _run_once(root: Path, profile: str, extra: list[str]) -> int:
    return cli.run(_cli_args(root, profile, "sync", "--export", "--material-only", *extra))


def _run_loop(root: Path, profile: str, extra: list[str], environ: Mapping[str, str]) -> int:
    interval = _positive_int(environ, ENV_SYNC_INTERVAL, default=DEFAULT_SYNC_INTERVAL_SECONDS, minimum=0)
    limit = _positive_int(environ, ENV_SYNC_MAX_ITERATIONS, default=None, minimum=1)
    assert interval is not None
    stop = threading.Event()
    previous = {sig: signal.signal(sig, lambda *_: stop.set()) for sig in (signal.SIGTERM, signal.SIGINT)}
    try:
        iteration = 0
        while not stop.is_set():
            iteration += 1
            rc = _run_once(root, profile, extra)
            if rc != 0:
                return rc  # Let the orchestrator restart the container and surface the failure.
            if limit is not None and iteration >= limit:
                break
            stop.wait(interval)
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
    return 0


def main(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    env = os.environ if environ is None else environ
    if not args or args == ["-h"] or args == ["--help"]:
        print(USAGE)
        return 0 if args else 2
    mode, rest = args[0], args[1:]
    try:
        with _process_environment(env):
            if mode not in MODES:
                # Pass through to the regular CLI against the initialized volume.
                if not {"-h", "--help", "--version"} & set(args):
                    bootstrap(env)
                return cli.run(args)
            profile = _require_profile(env) if mode != "bootstrap" else None
            summary = bootstrap(env)
            root = Path(summary["instance_root"])
            if mode == "bootstrap":
                print(json.dumps(summary, indent=2, sort_keys=True))
                return 0
            assert profile is not None
            if mode == "once":
                return _run_once(root, profile, rest)
            if mode == "loop":
                return _run_loop(root, profile, rest, env)
            return cli.run(_cli_args(root, profile, "bucket", "verify", *rest))
    except (ConfigError, BucketError) as exc:
        print(f"collector container error: {exc}", file=sys.stderr)
        return EXIT_CONFIG


if __name__ == "__main__":
    sys.exit(main())
