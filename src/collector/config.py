"""Configuration resolution and 0600-enforced credential loading."""

from __future__ import annotations

import os
import stat
from collections.abc import Iterable, Mapping
from pathlib import Path

from collector.constants import (
    APP_NAME,
    ATLASSIAN_ENV_FILENAMES,
    ENV_ATLASSIAN_BASE,
    ENV_ATLASSIAN_EMAIL,
    ENV_ATLASSIAN_TOKEN,
    ENV_CONFIG_DIR,
    ENV_CONFLUENCE_BASE,
    ENV_LEGACY_CONFIG_DIRS,
    ENV_MAIL_BEARER_TOKEN,
    ENV_MAIL_RCLONE_REMOTE,
    ENV_MAIL_WEBAPP_URL,
    MAIL_ENV_FILENAMES,
)


class ConfigError(RuntimeError):
    """Raised when configuration or secret file permissions are invalid."""


def primary_config_dir(environ: Mapping[str, str] | None = None) -> Path:
    env = os.environ if environ is None else environ
    explicit = env.get(ENV_CONFIG_DIR, "").strip()
    if explicit:
        return Path(explicit).expanduser()
    xdg = env.get("XDG_CONFIG_HOME", "").strip()
    base = Path(xdg).expanduser() if xdg else (Path.home() / ".config")
    return base / APP_NAME


def config_search_dirs(environ: Mapping[str, str] | None = None) -> list[Path]:
    env = os.environ if environ is None else environ
    dirs = [primary_config_dir(env)]
    legacy_raw = env.get(ENV_LEGACY_CONFIG_DIRS, "").strip()
    if legacy_raw:
        for entry in legacy_raw.split(os.pathsep):
            cleaned = entry.strip()
            if cleaned:
                candidate = Path(cleaned).expanduser()
                if candidate not in dirs:
                    dirs.append(candidate)
    return dirs


def parse_env_file(path: Path, *, require_private_mode: bool = True) -> dict[str, str]:
    try:
        st = path.stat(follow_symlinks=False)
    except FileNotFoundError as exc:
        raise ConfigError(f"Configuration file does not exist: {path}") from exc
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
        raise ConfigError(f"Configuration file must be a regular non-symlink file: {path}")
    if require_private_mode and (st.st_mode & (stat.S_IRWXG | stat.S_IRWXO)):
        raise ConfigError(f"{path} must have 0600 permissions (run: chmod 600 {path})")
    values: dict[str, str] = {}
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        if "=" not in line:
            continue
        key, val = line.split("=", 1)
        cleaned_val = val.strip()
        if len(cleaned_val) >= 2 and cleaned_val[0] == cleaned_val[-1] and cleaned_val[0] in ("'", '"'):
            cleaned_val = cleaned_val[1:-1]
        values[key.strip()] = cleaned_val
    return values


def write_private_env_file(path: Path, entries: Mapping[str, str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(path.parent, 0o700)
    tmp = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(tmp, flags, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            for key, value in entries.items():
                if "\n" in value or "\r" in value:
                    raise ConfigError(f"Invalid newline in configuration value for {key}")
                handle.write(f"{key}={value}\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            tmp.unlink(missing_ok=True)


def _first_set(keys: Iterable[str], *sources: Mapping[str, str]) -> str | None:
    for source in sources:
        for key in keys:
            val = source.get(key, "").strip()
            if val:
                return val
    return None


def _load_first_matching_file(
    filenames: Iterable[str],
    *,
    explicit_file: Path | None,
    require_private_mode: bool,
    environ: Mapping[str, str],
) -> tuple[dict[str, str], Path | None]:
    if explicit_file is not None:
        return parse_env_file(explicit_file, require_private_mode=require_private_mode), explicit_file
    for directory in config_search_dirs(environ):
        for name in filenames:
            candidate = directory / name
            if candidate.exists() or candidate.is_symlink():
                return parse_env_file(candidate, require_private_mode=require_private_mode), candidate
    return {}, None


def load_mail_config(
    *,
    config_file: Path | None = None,
    environ: Mapping[str, str] | None = None,
) -> dict[str, str | None]:
    env = os.environ if environ is None else environ
    file_vals, source_path = _load_first_matching_file(
        MAIL_ENV_FILENAMES,
        explicit_file=config_file,
        require_private_mode=True,
        environ=env,
    )
    return {
        "webapp_url": _first_set(ENV_MAIL_WEBAPP_URL, env, file_vals),
        "bearer_token": _first_set(ENV_MAIL_BEARER_TOKEN, env, file_vals),
        "rclone_remote": _first_set(ENV_MAIL_RCLONE_REMOTE, env, file_vals),
        "config_path": str(source_path) if source_path else None,
    }


def load_atlassian_config(
    *,
    config_file: Path | None = None,
    environ: Mapping[str, str] | None = None,
) -> dict[str, str | None]:
    env = os.environ if environ is None else environ
    file_vals, source_path = _load_first_matching_file(
        ATLASSIAN_ENV_FILENAMES,
        explicit_file=config_file,
        require_private_mode=True,
        environ=env,
    )
    base_url = _first_set(ENV_ATLASSIAN_BASE, env, file_vals)
    if base_url:
        base_url = base_url.rstrip("/")
    confluence_base = _first_set(ENV_CONFLUENCE_BASE, env, file_vals)
    if confluence_base:
        confluence_base = confluence_base.rstrip("/")
    elif base_url:
        # Atlassian Cloud serves Confluence under <base>/wiki by default.
        confluence_base = f"{base_url}/wiki"
    email_addr = _first_set(ENV_ATLASSIAN_EMAIL, env, file_vals)
    token = _first_set(ENV_ATLASSIAN_TOKEN, env, file_vals)
    if not base_url or not email_addr or not token:
        expected = config_file or (primary_config_dir(env) / ATLASSIAN_ENV_FILENAMES[0])
        raise ConfigError(
            "Missing Atlassian base URL, email, or API token. "
            f"Configure {expected} (mode 0600) or environment variables."
        )
    return {
        "base_url": base_url,
        "confluence_base": confluence_base,
        "email": email_addr,
        "token": token,
        "config_path": str(source_path) if source_path else None,
    }
