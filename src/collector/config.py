"""Configuration resolution and 0600-enforced credential loading."""

from __future__ import annotations

import datetime as dt
import json
import os
import re
import stat
import subprocess
import urllib.parse
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from typing import Any

from collector.bucket import BucketError, write_private_bytes
from collector.constants import (
    APP_NAME,
    ATLASSIAN_ENV_FILENAMES,
    ENV_ATLASSIAN_BASE,
    ENV_ATLASSIAN_EMAIL,
    ENV_ATLASSIAN_TOKEN,
    ENV_CONFIG_DIR,
    ENV_CONFLUENCE_BASE,
    ENV_GDRIVE_BEARER_TOKEN,
    ENV_GDRIVE_RCLONE_REMOTE,
    ENV_LEGACY_CONFIG_DIRS,
    ENV_MAIL_BEARER_TOKEN,
    ENV_MAIL_RCLONE_REMOTE,
    ENV_MAIL_WEBAPP_URL,
    ENV_SERVICENOW_BASE,
    ENV_SERVICENOW_BEARER_TOKEN,
    ENV_SERVICENOW_PASSWORD,
    ENV_SERVICENOW_USER,
    GDRIVE_ENV_FILENAMES,
    MAIL_ENV_FILENAMES,
    SERVICENOW_ENV_FILENAMES,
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


def _checked_config_file(path: Path | str, *, require_private_mode: bool = True) -> Path:
    """Return `path` expanded once it is a regular, non-symlink file (owner-only unless relaxed)."""
    file_path = Path(path).expanduser()
    try:
        st = file_path.stat(follow_symlinks=False)
    except FileNotFoundError as exc:
        raise ConfigError(f"Configuration file does not exist: {file_path}") from exc
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
        raise ConfigError(f"Configuration file must be a regular non-symlink file: {file_path}")
    if require_private_mode and (st.st_mode & (stat.S_IRWXG | stat.S_IRWXO)):
        raise ConfigError(f"{file_path} must have 0600 permissions (run: chmod 600 {file_path})")
    return file_path


def parse_env_file(path: Path | str, *, require_private_mode: bool = True) -> dict[str, str]:
    file_path = _checked_config_file(path, require_private_mode=require_private_mode)
    values: dict[str, str] = {}
    for raw_line in file_path.read_text(encoding="utf-8").splitlines():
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


def load_docbank_api_key(path: Path | str) -> str:
    """Read a docbank API key from an owner-only (0600) file holding the key, or `DOCBANK_API_KEY=<key>`."""
    file_path = _checked_config_file(path)
    lines = [ln.strip() for ln in file_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    if len(lines) != 1:
        raise ConfigError(f"{file_path} must hold exactly one docbank API key")
    key = lines[0].removeprefix("DOCBANK_API_KEY=").strip().strip("'\"")
    if not key or any(ch.isspace() for ch in key):
        raise ConfigError(f"{file_path} does not hold a usable docbank API key")
    return key


def write_private_env_file(path: Path | str, entries: Mapping[str, str]) -> None:
    file_path = Path(path).expanduser()
    lines: list[str] = []
    for key, value in entries.items():
        if "\n" in value or "\r" in value:
            raise ConfigError(f"Invalid newline in configuration value for {key}")
        lines.append(f"{key}={value}\n")
    try:
        write_private_bytes(file_path, "".join(lines).encode("utf-8"), check_ancestors=False)
    except BucketError as exc:
        raise ConfigError(str(exc)) from exc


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
    explicit_file: Path | str | None,
    require_private_mode: bool,
    environ: Mapping[str, str],
) -> tuple[dict[str, str], Path | None]:
    if explicit_file is not None:
        coerced = Path(explicit_file).expanduser()
        return parse_env_file(coerced, require_private_mode=require_private_mode), coerced
    for directory in config_search_dirs(environ):
        for name in filenames:
            candidate = directory / name
            if candidate.exists() or candidate.is_symlink():
                return parse_env_file(candidate, require_private_mode=require_private_mode), candidate
    return {}, None


def load_mail_config(
    *,
    config_file: Path | str | None = None,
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
    config_file: Path | str | None = None,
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


def load_gdrive_config(
    *,
    config_file: Path | str | None = None,
    environ: Mapping[str, str] | None = None,
) -> dict[str, str | None]:
    """Resolve the read-only Google Drive token source (bearer token or rclone remote) from env or gdrive.env."""
    env = os.environ if environ is None else environ
    file_vals, source_path = _load_first_matching_file(
        GDRIVE_ENV_FILENAMES,
        explicit_file=config_file,
        require_private_mode=True,
        environ=env,
    )
    return {
        "bearer_token": _first_set(ENV_GDRIVE_BEARER_TOKEN, env, file_vals),
        "rclone_remote": _first_set(ENV_GDRIVE_RCLONE_REMOTE, env, file_vals),
        "config_path": str(source_path) if source_path else None,
    }


def resolve_rclone_bearer_token(
    remote: str,
    *,
    runner: Callable[[list[str]], subprocess.CompletedProcess[str]] | None = None,
    error_cls: type[Exception] = ConfigError,
) -> str:
    """Read (and refresh when near expiry) the OAuth access token of an rclone remote."""
    if not remote or not re.fullmatch(r"[A-Za-z0-9._-]+", remote):
        raise error_cls(f"Invalid or missing rclone remote name: {remote!r}")
    raw_run = runner or (lambda cmd: subprocess.run(cmd, capture_output=True, text=True, check=False, timeout=60))

    def run_cmd(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        try:
            return raw_run(cmd)
        except (OSError, subprocess.SubprocessError) as exc:
            raise error_cls(f"rclone {cmd[1]} could not run ({type(exc).__name__})") from exc

    def _read_token() -> dict[str, Any]:
        proc = run_cmd(["rclone", "config", "dump"])
        if proc.returncode != 0:
            raise error_cls(f"rclone config dump failed: {proc.stderr.strip()}")
        try:
            dump = json.loads(proc.stdout)
            if remote not in dump or "token" not in dump[remote]:
                raise error_cls(f"rclone remote {remote!r} has no OAuth token")
            raw_tok = dump[remote]["token"]
            return json.loads(raw_tok) if isinstance(raw_tok, str) else dict(raw_tok)
        except (ValueError, TypeError) as exc:
            raise error_cls(f"rclone remote {remote!r} has an unreadable OAuth token") from exc

    tok = _read_token()
    expiry_raw = str(tok.get("expiry") or "")
    if expiry_raw:
        trimmed = re.sub(r"(\.\d{6})\d+", r"\1", expiry_raw)
        expiry = dt.datetime.fromisoformat(trimmed)
        if expiry.tzinfo is None:
            expiry = expiry.replace(tzinfo=dt.UTC)
        if expiry < dt.datetime.now(dt.UTC) + dt.timedelta(minutes=2):
            refresh = run_cmd(["rclone", "lsd", f"{remote}:", "--max-depth", "1", "-q"])
            if refresh.returncode != 0:
                raise error_cls(f"Google OAuth token refresh failed. Run: rclone config reconnect {remote}:")
            tok = _read_token()
    access_token = str(tok.get("access_token") or "").strip()
    if not access_token:
        raise error_cls(f"rclone remote {remote!r} token has no access_token")
    return access_token


def token_provider(
    *,
    bearer_token: str | None,
    rclone_remote: str | None,
    error_cls: type[Exception],
    missing: str,
    runner: Callable[[list[str]], subprocess.CompletedProcess[str]] | None = None,
) -> Callable[[], str]:
    """Build a bearer-token provider: direct token, else lazy rclone remote, else raise `error_cls(missing)`."""
    if bearer_token:
        return lambda: str(bearer_token)
    if rclone_remote:
        return lambda: resolve_rclone_bearer_token(str(rclone_remote), runner=runner, error_cls=error_cls)
    raise error_cls(missing)


def load_servicenow_config(
    *,
    config_file: Path | str | None = None,
    environ: Mapping[str, str] | None = None,
) -> dict[str, str | None]:
    """Resolve the read-only ServiceNow instance URL and credentials (bearer token or user + password).

    Credentials come from the environment or a `0600` `servicenow.env`; they are never passed as arguments.
    """
    env = os.environ if environ is None else environ
    file_vals, source_path = _load_first_matching_file(
        SERVICENOW_ENV_FILENAMES,
        explicit_file=config_file,
        require_private_mode=True,
        environ=env,
    )
    base_url = _first_set(ENV_SERVICENOW_BASE, env, file_vals)
    token = _first_set(ENV_SERVICENOW_BEARER_TOKEN, env, file_vals)
    user = _first_set(ENV_SERVICENOW_USER, env, file_vals)
    password = _first_set(ENV_SERVICENOW_PASSWORD, env, file_vals)
    if not base_url or not (token or (user and password)):
        expected = config_file or (primary_config_dir(env) / SERVICENOW_ENV_FILENAMES[0])
        raise ConfigError(
            "Missing ServiceNow instance URL or credentials (bearer token, or user and password). "
            f"Configure {expected} (mode 0600) or environment variables."
        )
    base_url = base_url.rstrip("/")
    parsed = urllib.parse.urlparse(base_url)
    loopback = parsed.hostname in {"localhost", "127.0.0.1", "::1"}
    if not parsed.hostname or parsed.scheme not in {"https", "http"} or (parsed.scheme == "http" and not loopback):
        raise ConfigError("ServiceNow base URL must be https (plain http is allowed only for loopback)")
    return {
        "base_url": base_url,
        "bearer_token": token,
        "user": user,
        "password": password,
        "config_path": str(source_path) if source_path else None,
    }
