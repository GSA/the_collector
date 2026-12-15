"""Dual product/instance initialization, multi-project profile routing, and allowlist guards."""

from __future__ import annotations

import json
import os
import re
import stat
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from collector.bucket import (
    BucketError,
    CollectorBucket,
    assert_safe_storage_path,
    canonical_json_bytes,
    ensure_private_directory,
    utc_now_iso,
    write_private_bytes,
)
from collector.config import ConfigError
from collector.constants import (
    CONFLUENCE_SPACE_KEY_RE,
    CONSUMER_KINDS,
    ENV_INSTANCE_ROOT,
    ENV_PROFILE,
    ENV_PROFILES_CONFIG,
    GDRIVE_COLLECTIONS,
    GDRIVE_ID_RE,
    INSTANCE_MANIFEST,
    INSTANCE_SCHEMA,
    JIRA_KEY_RE,
    JIRA_PROJECT_KEY_RE,
    PROFILE_NAME_RE,
    PROFILES_EXAMPLE_RELATIVE,
    PROFILES_LOCAL_RELATIVE,
    PROFILES_SCHEMA,
    SERVICENOW_CHILD_TABLES,
    SERVICENOW_CMDB_TABLES,
    SERVICENOW_TABLE_RE,
    SERVICENOW_TABLES,
    SOURCE_SCOPE_RANK,
    SOURCE_SCOPES,
)
from collector.cursors import _split_order_by as split_order_by

_ORDER_BY_SPLIT_RE = re.compile(r"\bORDER\s+BY\b", re.IGNORECASE)
_JIRA_EQ_PROJECT_RE = re.compile(
    r"\bproject\s*(?:=|!=)\s*(?:\"([^\"]+)\"|'([^']+)'|([A-Za-z0-9_]+))",
    re.IGNORECASE,
)
_JIRA_IN_PROJECT_RE = re.compile(r"\bproject\s+(?:not\s+)?in\s*\(([^)]+)\)", re.IGNORECASE)
_JIRA_EQ_ISSUE_RE = re.compile(
    r"\b(?:key|issuekey|issue|parent)\s*(?:=|!=)\s*(?:\"([^\"]+)\"|'([^']+)'|([A-Za-z0-9_]+-[0-9]+))",
    re.IGNORECASE,
)
_JIRA_IN_ISSUE_RE = re.compile(
    r"\b(?:key|issuekey|issue|parent)\s+(?:not\s+)?in\s*\(([^)]+)\)",
    re.IGNORECASE,
)
_JIRA_ISSUE_TOKEN_RE = re.compile(r"\b([A-Z][A-Z0-9_]+)-[0-9]+\b")
_CONF_EQ_SPACE_RE = re.compile(
    r"\bspace\s*(?:=|!=)\s*(?:\"([^\"]+)\"|'([^']+)'|([A-Za-z0-9_~-]+))",
    re.IGNORECASE,
)
_CONF_IN_SPACE_RE = re.compile(r"\bspace\s+(?:not\s+)?in\s*\(([^)]+)\)", re.IGNORECASE)


@dataclass(frozen=True)
class HandlingFloor:
    source_scope: str
    cui: bool
    markings: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_scope": self.source_scope,
            "cui": self.cui,
            "markings": list(self.markings),
        }


@dataclass(frozen=True)
class ConsumerConfig:
    name: str
    kind: str
    out_dir: Path
    actor: str
    reason: str
    include_attachments: bool = True
    receipt_identity: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "kind": self.kind,
            "out_dir": str(self.out_dir),
            "actor": self.actor,
            "reason": self.reason,
            "include_attachments": self.include_attachments,
            "receipt_identity": self.receipt_identity,
        }


@dataclass(frozen=True)
class ProfileConfig:
    name: str
    description: str
    audience: str
    bucket_dir: Path
    state_dir: Path
    outbox_dir: Path
    handling: HandlingFloor
    jira_allow_projects: tuple[str, ...]
    jira_jql_scopes: tuple[str, ...]
    confluence_allow_spaces: tuple[str, ...]
    confluence_cql_scopes: tuple[str, ...]
    email_queries: tuple[str, ...]
    email_eml_paths: tuple[Path, ...]
    dropbox_paths: tuple[Path, ...]
    dropbox_system: str
    consumers: tuple[ConsumerConfig, ...]
    instance_root: Path | None = None
    gdrive_collections: tuple[str, ...] = ()
    gdrive_allow_drives: tuple[str, ...] = ()
    servicenow_allow_tables: tuple[str, ...] = ()
    servicenow_queries: tuple[tuple[str, str], ...] = ()
    servicenow_include_drafts: bool = False
    gdrive_collect_roots: tuple[str, ...] = ()
    servicenow_cmdb_classes: tuple[str, ...] = ()

    def servicenow_query(self, table: str) -> str | None:
        """Profile-scoped encoded query for a table (always AND-ed with any operator query)."""
        return dict(self.servicenow_queries).get(table)

    @property
    def servicenow_child_tables(self) -> tuple[str, ...]:
        """Child tables the profile opted into by listing them in `servicenow.allow_tables`."""
        return tuple(t for t in SERVICENOW_CHILD_TABLES if t in self.servicenow_allow_tables)

    @property
    def servicenow_collect_tables(self) -> tuple[str, ...]:
        """Allowed tables that are collected in their own right (child tables ride with their ticket)."""
        return tuple(t for t in self.servicenow_allow_tables if t in SERVICENOW_TABLES)

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "description": self.description,
            "audience": self.audience,
            "bucket": str(self.bucket_dir),
            "state_dir": str(self.state_dir),
            "outbox_dir": str(self.outbox_dir),
            "handling": self.handling.to_dict(),
            "jira": {
                "allow_projects": list(self.jira_allow_projects),
                "jql_scopes": list(self.jira_jql_scopes),
            },
            "confluence": {
                "allow_spaces": list(self.confluence_allow_spaces),
                "cql_scopes": list(self.confluence_cql_scopes),
            },
            "email": {
                "queries": list(self.email_queries),
                "eml_paths": [str(p) for p in self.email_eml_paths],
            },
            "dropbox": {
                "paths": [str(p) for p in self.dropbox_paths],
                "system": self.dropbox_system,
            },
            "gdrive": {
                "collections": list(self.gdrive_collections),
                "allow_drives": list(self.gdrive_allow_drives),
                "collect_roots": list(self.gdrive_collect_roots),
            },
            "servicenow": {
                "allow_tables": list(self.servicenow_allow_tables),
                "queries": dict(self.servicenow_queries),
                "include_drafts": self.servicenow_include_drafts,
                "cmdb_classes": list(self.servicenow_cmdb_classes),
            },
            "consumers": {c.name: c.to_dict() for c in self.consumers},
        }


@dataclass(frozen=True)
class ProfilesManifest:
    schema: str
    default_profile: str | None
    profiles: dict[str, ProfileConfig]
    config_path: Path | None
    instance_root: Path


def default_profiles_template() -> dict[str, Any]:
    return {
        "schema": PROFILES_SCHEMA,
        "default_profile": "alpha-program",
        "profiles": {
            "alpha-program": {
                "description": "Synthetic alpha engineering corpus profile",
                "audience": "alpha-engineering",
                "bucket": ".local/bucket/alpha-program",
                "state_dir": ".local/state/alpha-program",
                "outbox_dir": ".local/outbox/alpha-program",
                "handling": {
                    "source_scope": "restricted",
                    "cui": True,
                    "markings": ["CUI//SP-CTI"],
                },
                "jira": {
                    "allow_projects": ["ALPHA", "PLAT"],
                    "jql_scopes": ["project IN (ALPHA, PLAT) ORDER BY updated DESC"],
                },
                "confluence": {
                    "allow_spaces": ["ALPHA", "ARCH"],
                    "cql_scopes": ['space IN ("ALPHA", "ARCH") AND type = page ORDER BY id ASC'],
                },
                "email": {"queries": ["label:alpha-intake"], "eml_paths": []},
                "dropbox": {"paths": [], "system": "human-dropbox"},
                "consumers": {
                    "alpha-librarian": {
                        "kind": "librarian-drop",
                        "out_dir": ".local/outbox/alpha-program/librarian-drop",
                        "actor": "collector:alpha-program",
                        "reason": "Profile export for alpha-program",
                    },
                    "alpha-cohort": {
                        "kind": "cohort-inbox",
                        "out_dir": ".local/outbox/alpha-program/cohort-inbox",
                    },
                },
            },
            "service-desk": {
                "description": "Synthetic service desk operations profile",
                "audience": "operations-support",
                "bucket": ".local/bucket/service-desk",
                "state_dir": ".local/state/service-desk",
                "outbox_dir": ".local/outbox/service-desk",
                "handling": {
                    "source_scope": "internal",
                    "cui": False,
                    "markings": [],
                },
                "jira": {
                    "allow_projects": ["SD", "OPS"],
                    "jql_scopes": ["project IN (SD, OPS) ORDER BY updated DESC"],
                },
                "confluence": {
                    "allow_spaces": ["SD", "RUNBOOK"],
                    "cql_scopes": ['space IN ("SD", "RUNBOOK") AND type = page ORDER BY id ASC'],
                },
                "email": {"queries": [], "eml_paths": []},
                "dropbox": {"paths": [], "system": "service-desk-dropbox"},
                "servicenow": {
                    "allow_tables": ["incident", "kb_knowledge", "sys_journal_field", "cmdb_ci"],
                    "queries": {"incident": "priority<=3"},
                    "include_drafts": False,
                    "cmdb_classes": ["cmdb_ci_server"],
                },
                "consumers": {
                    "service-desk-librarian": {
                        "kind": "librarian-drop",
                        "out_dir": ".local/outbox/service-desk/librarian-drop",
                        "actor": "collector:service-desk",
                        "reason": "Profile export for service-desk",
                    }
                },
            },
        },
    }


def resolve_instance_root(
    explicit_root: Path | str | None = None,
    environ: Mapping[str, str] | None = None,
) -> Path:
    env = os.environ if environ is None else environ
    raw = str(explicit_root).strip() if explicit_root is not None else env.get(ENV_INSTANCE_ROOT, "").strip()
    target = Path(raw).expanduser() if raw else Path.cwd()
    return assert_safe_storage_path(target, error_cls=ConfigError)


def resolve_profiles_config_path(
    instance_root: Path,
    explicit_path: Path | str | None = None,
    environ: Mapping[str, str] | None = None,
) -> Path:
    env = os.environ if environ is None else environ
    raw = str(explicit_path).strip() if explicit_path is not None else env.get(ENV_PROFILES_CONFIG, "").strip()
    if raw:
        candidate = Path(raw).expanduser()
        if not candidate.is_absolute():
            candidate = instance_root / candidate
    else:
        candidate = instance_root / PROFILES_LOCAL_RELATIVE
    return assert_safe_storage_path(candidate, error_cls=ConfigError)


def resolve_profile_path(instance_root: Path, raw_path: Any, *, field_name: str, enforce_private: bool) -> Path:
    if not isinstance(raw_path, str) or not raw_path.strip():
        raise ConfigError(f"Profile field {field_name} must be a non-empty path string")
    expanded = Path(raw_path.strip()).expanduser()
    if ".." in expanded.parts:
        raise ConfigError(f"Profile field {field_name} must not contain '..' traversal: {raw_path}")
    joined = expanded if expanded.is_absolute() else (instance_root / expanded)
    safe = assert_safe_storage_path(joined, error_cls=ConfigError)
    if enforce_private:
        try:
            ensure_private_directory(safe)
        except BucketError as exc:
            raise ConfigError(str(exc)) from exc
    return safe


def read_private_json_file(path: Path | str, *, require_private_mode: bool = True) -> dict[str, Any]:
    file_path = assert_safe_storage_path(path, error_cls=ConfigError)
    try:
        st = file_path.stat(follow_symlinks=False)
    except FileNotFoundError as exc:
        raise ConfigError(f"Configuration file does not exist: {file_path}") from exc
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
        raise ConfigError(f"Configuration file must be a regular non-symlink file: {file_path}")
    if require_private_mode and (st.st_mode & (stat.S_IRWXG | stat.S_IRWXO)):
        raise ConfigError(f"{file_path} must have 0600 permissions (run: chmod 600 {file_path})")
    try:
        data = json.loads(file_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ConfigError(f"Invalid JSON in {file_path}: {exc}") from exc
    if not isinstance(data, dict):
        raise ConfigError(f"Top-level JSON in {file_path} must be an object")
    return data


def _paths_overlap(a: Path, b: Path) -> bool:
    return a == b or a in b.parents or b in a.parents


def extract_jira_project_key(issue_key: str, *, error_cls: type[Exception] = ConfigError) -> str:
    cleaned = issue_key.strip().upper()
    if not JIRA_KEY_RE.fullmatch(cleaned):
        raise error_cls(f"Invalid Jira issue key: {issue_key!r}")
    return cleaned.split("-", 1)[0]


def assert_jira_key_allowed(
    issue_key: str,
    allow_projects: Sequence[str],
    *,
    error_cls: type[Exception] = ConfigError,
) -> str:
    allowed = tuple(dict.fromkeys(p.strip().upper() for p in allow_projects if p.strip()))
    if not allowed:
        raise error_cls("Profile does not allow any Jira projects (fail-closed)")
    project_key = extract_jira_project_key(issue_key, error_cls=error_cls)
    if project_key not in allowed:
        raise error_cls(
            f"Jira issue {issue_key!r} (project {project_key!r}) is not in allowed Jira projects: "
            f"{', '.join(allowed)}"
        )
    return project_key


def _validate_servicenow_query(query: str) -> str:
    """Validate a profile encoded query (no new-query, ordering, grouping, or control characters)."""
    from collector.connectors.servicenow import ServiceNowError, validate_encoded_query

    try:
        return validate_encoded_query(query, error_cls=ServiceNowError)
    except ServiceNowError as exc:
        raise ConfigError(str(exc)) from exc


def assert_servicenow_table_allowed(
    table: str,
    allow_tables: Sequence[str],
    *,
    error_cls: type[Exception] = ConfigError,
) -> str:
    allowed = tuple(dict.fromkeys(t.strip() for t in allow_tables if t.strip()))
    if not allowed:
        raise error_cls("Profile does not allow any ServiceNow tables (fail-closed)")
    cleaned = table.strip()
    if cleaned not in SERVICENOW_TABLES:
        raise error_cls(f"Unsupported ServiceNow table {table!r}; supported: {', '.join(SERVICENOW_TABLES)}")
    if cleaned not in allowed:
        raise error_cls(f"ServiceNow table {cleaned!r} is not in allowed ServiceNow tables: {', '.join(allowed)}")
    return cleaned


def _parse_token_list(raw_group: str) -> list[str]:
    tokens: list[str] = []
    for part in raw_group.split(","):
        cleaned = part.strip().strip("\"'").strip()
        if cleaned:
            tokens.append(cleaned)
    return tokens


def _mask_quoted_literals(query: str) -> str:
    """Replace the interior of single- or double-quoted literals with spaces, preserving indices."""
    chars = list(query)
    quote_char: str | None = None
    escaped = False
    for idx, ch in enumerate(chars):
        if quote_char is None:
            if ch in ("'", '"'):
                quote_char = ch
        else:
            if escaped:
                chars[idx] = " "
                escaped = False
            elif ch == "\\":
                chars[idx] = " "
                escaped = True
            elif ch == quote_char:
                quote_char = None
            else:
                chars[idx] = " "
    return "".join(chars)


def _split_order_by(query: str, *, error_cls: type[Exception] = ConfigError) -> tuple[str, str]:
    """Split on the outermost ORDER BY; reject an ORDER BY nested in parentheses."""
    where_part, order_part = split_order_by(query)
    if _ORDER_BY_SPLIT_RE.search(_mask_quoted_literals(where_part)):
        raise error_cls("ORDER BY must be the final clause and cannot appear inside parentheses")
    return where_part, order_part or ""


def scope_jira_jql(
    jql: str | None,
    allow_projects: Sequence[str],
    *,
    error_cls: type[Exception] = ConfigError,
) -> str:
    allowed = tuple(dict.fromkeys(p.strip().upper() for p in allow_projects if p.strip()))
    if not allowed:
        raise error_cls("Profile does not allow any Jira projects (fail-closed)")
    allowed_set = set(allowed)

    raw = (jql or "").strip()
    if raw:
        masked = _mask_quoted_literals(raw)
        for match in _JIRA_EQ_PROJECT_RE.finditer(raw):
            proj = (match.group(1) or match.group(2) or match.group(3) or "").strip().upper()
            if proj and proj not in allowed_set:
                raise error_cls(
                    f"JQL references disallowed Jira project {proj!r}; allowed: {', '.join(allowed)}"
                )
        for match in _JIRA_IN_PROJECT_RE.finditer(raw):
            for proj in _parse_token_list(match.group(1)):
                if proj.upper() not in allowed_set:
                    raise error_cls(
                        f"JQL references disallowed Jira project {proj!r}; allowed: {', '.join(allowed)}"
                    )
        for match in _JIRA_EQ_ISSUE_RE.finditer(raw):
            token = (match.group(1) or match.group(2) or match.group(3) or "").strip()
            if "-" in token:
                proj = token.split("-", 1)[0].upper()
                if proj not in allowed_set:
                    raise error_cls(
                        f"JQL references disallowed Jira project {proj!r}; allowed: {', '.join(allowed)}"
                    )
        for match in _JIRA_IN_ISSUE_RE.finditer(raw):
            for token in _parse_token_list(match.group(1)):
                if "-" in token:
                    proj = token.split("-", 1)[0].upper()
                    if proj not in allowed_set:
                        raise error_cls(
                            f"JQL references disallowed Jira project {proj!r}; allowed: {', '.join(allowed)}"
                        )
        for match in _JIRA_ISSUE_TOKEN_RE.finditer(masked):
            proj = match.group(1).upper()
            if proj not in allowed_set:
                raise error_cls(
                    f"JQL references disallowed Jira project {proj!r}; allowed: {', '.join(allowed)}"
                )

    proj_clause = f"project IN ({', '.join(allowed)})"
    if not raw:
        return f"{proj_clause} ORDER BY updated DESC"

    where_part, order_part = _split_order_by(raw, error_cls=error_cls)

    if not where_part or where_part.upper() == proj_clause.upper():
        scoped_where = proj_clause
    else:
        scoped_where = f"{proj_clause} AND ({where_part})"
    return f"{scoped_where} ORDER BY {order_part}" if order_part else scoped_where


def assert_confluence_space_allowed(
    space_key: str,
    allow_spaces: Sequence[str],
    *,
    error_cls: type[Exception] = ConfigError,
) -> str:
    allowed = tuple(dict.fromkeys(s.strip() for s in allow_spaces if s.strip()))
    if not allowed:
        raise error_cls("Profile does not allow any Confluence spaces (fail-closed)")
    cleaned = space_key.strip()
    if not cleaned or not CONFLUENCE_SPACE_KEY_RE.fullmatch(cleaned):
        raise error_cls(f"Invalid Confluence space key: {space_key!r}")
    allowed_map = {s.upper(): s for s in allowed}
    if cleaned.upper() not in allowed_map:
        raise error_cls(
            f"Confluence space {cleaned!r} is not in allowed Confluence spaces: {', '.join(allowed)}"
        )
    return allowed_map[cleaned.upper()]


def scope_confluence_cql(
    cql: str | None,
    allow_spaces: Sequence[str],
    *,
    error_cls: type[Exception] = ConfigError,
) -> str:
    allowed = tuple(dict.fromkeys(s.strip() for s in allow_spaces if s.strip()))
    if not allowed:
        raise error_cls("Profile does not allow any Confluence spaces (fail-closed)")
    allowed_upper = {s.upper() for s in allowed}

    raw = (cql or "").strip()
    if raw:
        for match in _CONF_EQ_SPACE_RE.finditer(raw):
            sp = (match.group(1) or match.group(2) or match.group(3) or "").strip()
            if sp and sp.upper() not in allowed_upper:
                raise error_cls(
                    f"CQL references disallowed Confluence space {sp!r}; allowed: {', '.join(allowed)}"
                )
        for match in _CONF_IN_SPACE_RE.finditer(raw):
            for sp in _parse_token_list(match.group(1)):
                if sp.upper() not in allowed_upper:
                    raise error_cls(
                        f"CQL references disallowed Confluence space {sp!r}; allowed: {', '.join(allowed)}"
                    )

    quoted_spaces = ", ".join(f'"{s}"' for s in allowed)
    space_clause = f"space IN ({quoted_spaces})"
    if not raw:
        return f"{space_clause} AND type = page ORDER BY id ASC"

    where_part, order_part = _split_order_by(raw, error_cls=error_cls)

    if not where_part or where_part.upper() == space_clause.upper():
        scoped_where = space_clause
    elif where_part.upper().startswith(f"{space_clause.upper()} AND "):
        scoped_where = where_part
    else:
        scoped_where = f"{space_clause} AND ({where_part})"
    return f"{scoped_where} ORDER BY {order_part}" if order_part else scoped_where


def merge_handling_floor(
    profile: ProfileConfig | None,
    *,
    explicit_cui: bool = False,
    explicit_markings: Iterable[str] = (),
    source_scope: str | None = None,
) -> tuple[bool, list[str], str]:
    if source_scope is not None and source_scope not in SOURCE_SCOPES:
        raise ConfigError(f"Unsupported source_scope: {source_scope!r}")
    if profile is None:
        deduped = list(dict.fromkeys(m.strip() for m in explicit_markings if m.strip()))
        return bool(explicit_cui), deduped, (source_scope or "restricted")

    floor = profile.handling
    cui = bool(floor.cui or explicit_cui)
    merged_markings: list[str] = []
    for item in (*floor.markings, *explicit_markings):
        cleaned = item.strip()
        if cleaned and cleaned not in merged_markings:
            merged_markings.append(cleaned)
    if source_scope is None:
        effective_scope = floor.source_scope
    else:
        effective_scope = (
            floor.source_scope
            if SOURCE_SCOPE_RANK[floor.source_scope] >= SOURCE_SCOPE_RANK[source_scope]
            else source_scope
        )
    return cui, merged_markings, effective_scope


def validate_profiles_payload(
    payload: dict[str, Any],
    *,
    instance_root: Path | str,
    config_path: Path | None = None,
    enforce_private: bool = True,
) -> ProfilesManifest:
    root = assert_safe_storage_path(instance_root, error_cls=ConfigError)
    if not isinstance(payload, dict):
        raise ConfigError("Profiles configuration must be a JSON object")
    if payload.get("schema") != PROFILES_SCHEMA:
        raise ConfigError(f"Unsupported profiles schema: {payload.get('schema')!r} (expected {PROFILES_SCHEMA})")

    raw_profiles = payload.get("profiles")
    if not isinstance(raw_profiles, dict) or not raw_profiles:
        raise ConfigError("Profiles configuration must define a non-empty 'profiles' object")

    parsed_profiles: dict[str, ProfileConfig] = {}
    profile_roots: list[tuple[str, str, Path]] = []

    for raw_name, spec in raw_profiles.items():
        if not isinstance(raw_name, str) or not PROFILE_NAME_RE.fullmatch(raw_name):
            raise ConfigError(f"Invalid profile name: {raw_name!r}")
        if not isinstance(spec, dict):
            raise ConfigError(f"Profile {raw_name!r} definition must be an object")

        audience = spec.get("audience")
        if not isinstance(audience, str) or not audience.strip():
            raise ConfigError(f"Profile {raw_name!r} must declare a non-empty 'audience' (fail-closed)")

        raw_handling = spec.get("handling")
        if not isinstance(raw_handling, dict):
            raise ConfigError(f"Profile {raw_name!r} must declare a 'handling' object (fail-closed)")
        source_scope = raw_handling.get("source_scope")
        if source_scope not in SOURCE_SCOPES:
            raise ConfigError(
                f"Profile {raw_name!r} handling.source_scope must be one of {sorted(SOURCE_SCOPES)}"
            )
        cui_val = raw_handling.get("cui")
        if not isinstance(cui_val, bool):
            raise ConfigError(f"Profile {raw_name!r} handling.cui must be a boolean")
        raw_markings = raw_handling.get("markings")
        if not isinstance(raw_markings, list) or not all(
            isinstance(m, str) and m.strip() for m in raw_markings
        ):
            raise ConfigError(f"Profile {raw_name!r} handling.markings must be a list of non-empty strings")
        handling = HandlingFloor(
            source_scope=str(source_scope),
            cui=cui_val,
            markings=tuple(dict.fromkeys(m.strip() for m in raw_markings)),
        )

        bucket_dir = resolve_profile_path(
            root,
            spec.get("bucket", f".local/bucket/{raw_name}"),
            field_name=f"{raw_name}.bucket",
            enforce_private=enforce_private,
        )
        state_dir = resolve_profile_path(
            root,
            spec.get("state_dir", f".local/state/{raw_name}"),
            field_name=f"{raw_name}.state_dir",
            enforce_private=enforce_private,
        )
        outbox_dir = resolve_profile_path(
            root,
            spec.get("outbox_dir", f".local/outbox/{raw_name}"),
            field_name=f"{raw_name}.outbox_dir",
            enforce_private=enforce_private,
        )

        # Within a profile, bucket, state_dir, and outbox_dir must be distinct.
        if (
            _paths_overlap(bucket_dir, state_dir)
            or _paths_overlap(bucket_dir, outbox_dir)
            or _paths_overlap(state_dir, outbox_dir)
        ):
            raise ConfigError(
                f"Profile {raw_name!r} bucket, state_dir, and outbox_dir must be non-overlapping directories"
            )

        # Across profiles, bucket, state_dir, and outbox_dir must never overlap.
        for other_prof, other_field, other_path in profile_roots:
            for cur_field, cur_path in (
                ("bucket", bucket_dir),
                ("state_dir", state_dir),
                ("outbox_dir", outbox_dir),
            ):
                if _paths_overlap(cur_path, other_path):
                    raise ConfigError(
                        f"Profile {raw_name!r} {cur_field} ({cur_path}) overlaps with "
                        f"profile {other_prof!r} {other_field} ({other_path})"
                    )
        profile_roots.extend(
            [
                (raw_name, "bucket", bucket_dir),
                (raw_name, "state_dir", state_dir),
                (raw_name, "outbox_dir", outbox_dir),
            ]
        )

        # Jira settings
        raw_jira = spec.get("jira") or {}
        if not isinstance(raw_jira, dict):
            raise ConfigError(f"Profile {raw_name!r} jira section must be an object")
        raw_jira_projects = raw_jira.get("allow_projects", [])
        if not isinstance(raw_jira_projects, list) or not all(isinstance(p, str) for p in raw_jira_projects):
            raise ConfigError(f"Profile {raw_name!r} jira.allow_projects must be a list of strings")
        jira_projects: list[str] = []
        for proj in raw_jira_projects:
            cleaned_proj = proj.strip().upper()
            if not JIRA_PROJECT_KEY_RE.fullmatch(cleaned_proj):
                raise ConfigError(f"Profile {raw_name!r} has invalid Jira project key: {proj!r}")
            if cleaned_proj not in jira_projects:
                jira_projects.append(cleaned_proj)

        raw_jql_scopes = raw_jira.get("jql_scopes", [])
        if not isinstance(raw_jql_scopes, list) or not all(
            isinstance(q, str) and q.strip() for q in raw_jql_scopes
        ):
            raise ConfigError(f"Profile {raw_name!r} jira.jql_scopes must be a list of non-empty strings")
        scoped_jqls = tuple(scope_jira_jql(q, jira_projects) for q in raw_jql_scopes)

        # Confluence settings
        raw_conf = spec.get("confluence") or {}
        if not isinstance(raw_conf, dict):
            raise ConfigError(f"Profile {raw_name!r} confluence section must be an object")
        raw_conf_spaces = raw_conf.get("allow_spaces", [])
        if not isinstance(raw_conf_spaces, list) or not all(isinstance(s, str) for s in raw_conf_spaces):
            raise ConfigError(f"Profile {raw_name!r} confluence.allow_spaces must be a list of strings")
        conf_spaces: list[str] = []
        for sp in raw_conf_spaces:
            cleaned_sp = sp.strip()
            if not CONFLUENCE_SPACE_KEY_RE.fullmatch(cleaned_sp):
                raise ConfigError(f"Profile {raw_name!r} has invalid Confluence space key: {sp!r}")
            if cleaned_sp not in conf_spaces:
                conf_spaces.append(cleaned_sp)

        raw_cql_scopes = raw_conf.get("cql_scopes", [])
        if not isinstance(raw_cql_scopes, list) or not all(
            isinstance(q, str) and q.strip() for q in raw_cql_scopes
        ):
            raise ConfigError(f"Profile {raw_name!r} confluence.cql_scopes must be a list of non-empty strings")
        scoped_cqls = tuple(scope_confluence_cql(q, conf_spaces) for q in raw_cql_scopes)

        # Email settings
        raw_email = spec.get("email") or {}
        if not isinstance(raw_email, dict):
            raise ConfigError(f"Profile {raw_name!r} email section must be an object")
        raw_email_queries = raw_email.get("queries", [])
        if not isinstance(raw_email_queries, list) or not all(
            isinstance(q, str) and q.strip() for q in raw_email_queries
        ):
            raise ConfigError(f"Profile {raw_name!r} email.queries must be a list of non-empty strings")
        raw_eml_paths = raw_email.get("eml_paths", [])
        if not isinstance(raw_eml_paths, list):
            raise ConfigError(f"Profile {raw_name!r} email.eml_paths must be a list")
        eml_paths = tuple(
            resolve_profile_path(root, p, field_name=f"{raw_name}.email.eml_paths", enforce_private=False)
            for p in raw_eml_paths
        )

        # Dropbox settings
        raw_dropbox = spec.get("dropbox") or {}
        if not isinstance(raw_dropbox, dict):
            raise ConfigError(f"Profile {raw_name!r} dropbox section must be an object")
        raw_dropbox_paths = raw_dropbox.get("paths", [])
        if not isinstance(raw_dropbox_paths, list):
            raise ConfigError(f"Profile {raw_name!r} dropbox.paths must be a list")
        dropbox_paths = tuple(
            resolve_profile_path(root, p, field_name=f"{raw_name}.dropbox.paths", enforce_private=False)
            for p in raw_dropbox_paths
        )
        dropbox_system = str(raw_dropbox.get("system") or "human-dropbox").strip()
        if not dropbox_system:
            raise ConfigError(f"Profile {raw_name!r} dropbox.system must be non-empty")

        # Google Drive inventory scope (fail-closed: nothing is inventoried unless listed)
        raw_gdrive = spec.get("gdrive") or {}
        if not isinstance(raw_gdrive, dict):
            raise ConfigError(f"Profile {raw_name!r} gdrive section must be an object")
        raw_collections = raw_gdrive.get("collections", [])
        if not isinstance(raw_collections, list) or not all(c in GDRIVE_COLLECTIONS for c in raw_collections):
            raise ConfigError(f"Profile {raw_name!r} gdrive.collections must be a list of {list(GDRIVE_COLLECTIONS)}")
        raw_drives = raw_gdrive.get("allow_drives", [])
        if not isinstance(raw_drives, list) or not all(
            isinstance(d, str) and GDRIVE_ID_RE.fullmatch(d.strip()) for d in raw_drives
        ):
            raise ConfigError(f"Profile {raw_name!r} gdrive.allow_drives must be a list of shared-drive IDs")
        gdrive_drives = tuple(dict.fromkeys(d.strip() for d in raw_drives))
        raw_roots = raw_gdrive.get("collect_roots", [])
        if not isinstance(raw_roots, list) or not all(
            isinstance(r, str) and GDRIVE_ID_RE.fullmatch(r.strip()) for r in raw_roots
        ):
            raise ConfigError(
                f"Profile {raw_name!r} gdrive.collect_roots must be a list of Drive folder or shared-drive IDs"
            )
        gdrive_roots = tuple(dict.fromkeys(r.strip() for r in raw_roots))
        gdrive_collections = tuple(dict.fromkeys(raw_collections))
        if "shared-drive" in gdrive_collections and not gdrive_drives:
            raise ConfigError(f"Profile {raw_name!r} gdrive.collections lists shared-drive but allow_drives is empty")
        if gdrive_drives and "shared-drive" not in gdrive_collections:
            gdrive_collections = (*gdrive_collections, "shared-drive")

        # ServiceNow settings (fail-closed: nothing is collected unless the table is listed)
        raw_snow = spec.get("servicenow") or {}
        if not isinstance(raw_snow, dict):
            raise ConfigError(f"Profile {raw_name!r} servicenow section must be an object")
        raw_tables = raw_snow.get("allow_tables", [])
        if not isinstance(raw_tables, list) or not all(isinstance(t, str) for t in raw_tables):
            raise ConfigError(f"Profile {raw_name!r} servicenow.allow_tables must be a list of strings")
        snow_tables: list[str] = []
        for tbl in raw_tables:
            cleaned_tbl = tbl.strip()
            if not SERVICENOW_TABLE_RE.fullmatch(cleaned_tbl) or cleaned_tbl not in (
                *SERVICENOW_TABLES,
                *SERVICENOW_CHILD_TABLES,
            ):
                raise ConfigError(
                    f"Profile {raw_name!r} has unsupported ServiceNow table: {tbl!r} "
                    f"(supported: {', '.join((*SERVICENOW_TABLES, *SERVICENOW_CHILD_TABLES))})"
                )
            if cleaned_tbl not in snow_tables:
                snow_tables.append(cleaned_tbl)
        raw_snow_queries = raw_snow.get("queries", {})
        if not isinstance(raw_snow_queries, dict):
            raise ConfigError(f"Profile {raw_name!r} servicenow.queries must be an object keyed by table")
        snow_queries: list[tuple[str, str]] = []
        for qtable, qtext in raw_snow_queries.items():
            if qtable not in snow_tables:
                raise ConfigError(f"Profile {raw_name!r} servicenow.queries table {qtable!r} is not in allow_tables")
            if qtable in SERVICENOW_CHILD_TABLES:
                raise ConfigError(
                    f"Profile {raw_name!r} servicenow.queries cannot scope child table {qtable!r}; "
                    "scope the parent ticket table instead"
                )
            if not isinstance(qtext, str) or not qtext.strip():
                raise ConfigError(f"Profile {raw_name!r} servicenow.queries[{qtable!r}] must be a non-empty string")
            try:
                snow_queries.append((qtable, _validate_servicenow_query(qtext)))
            except ConfigError as exc:
                raise ConfigError(f"Profile {raw_name!r} servicenow.queries[{qtable!r}]: {exc}") from exc
        snow_drafts = raw_snow.get("include_drafts", False)
        if not isinstance(snow_drafts, bool):
            raise ConfigError(f"Profile {raw_name!r} servicenow.include_drafts must be a boolean")
        raw_classes = raw_snow.get("cmdb_classes", [])
        if not isinstance(raw_classes, list) or not all(isinstance(c, str) for c in raw_classes):
            raise ConfigError(f"Profile {raw_name!r} servicenow.cmdb_classes must be a list of strings")
        from collector.connectors.servicenow import ServiceNowError, validate_cmdb_classes

        try:
            snow_classes = validate_cmdb_classes(raw_classes)
        except ServiceNowError as exc:
            raise ConfigError(f"Profile {raw_name!r} servicenow.cmdb_classes: {exc}") from exc
        if any(t in SERVICENOW_CMDB_TABLES for t in snow_tables) and not snow_classes:
            raise ConfigError(
                f"Profile {raw_name!r} lists CMDB tables in servicenow.allow_tables but no servicenow.cmdb_classes"
            )

        # Consumers
        raw_consumers = spec.get("consumers") or {}
        if not isinstance(raw_consumers, dict):
            raise ConfigError(f"Profile {raw_name!r} consumers section must be an object")
        consumers: list[ConsumerConfig] = []
        seen_consumer_dirs: list[Path] = []
        for cname, cspec in raw_consumers.items():
            if not isinstance(cname, str) or not PROFILE_NAME_RE.fullmatch(cname):
                raise ConfigError(f"Invalid consumer name {cname!r} in profile {raw_name!r}")
            if not isinstance(cspec, dict):
                raise ConfigError(f"Consumer {cname!r} in profile {raw_name!r} must be an object")
            kind = cspec.get("kind")
            if kind not in CONSUMER_KINDS:
                raise ConfigError(
                    f"Consumer {cname!r} in profile {raw_name!r} kind must be one of {sorted(CONSUMER_KINDS)}"
                )
            c_out = resolve_profile_path(
                root,
                cspec.get("out_dir", f".local/outbox/{raw_name}/{cname}"),
                field_name=f"{raw_name}.consumers.{cname}.out_dir",
                enforce_private=enforce_private,
            )
            if c_out != outbox_dir and outbox_dir not in c_out.parents:
                raise ConfigError(
                    f"Consumer {cname!r} out_dir ({c_out}) must reside inside profile {raw_name!r} "
                    f"outbox_dir ({outbox_dir})"
                )
            for prev_dir in seen_consumer_dirs:
                if _paths_overlap(c_out, prev_dir):
                    raise ConfigError(
                        f"Consumer {cname!r} out_dir ({c_out}) overlaps another consumer out_dir in {raw_name!r}"
                    )
            seen_consumer_dirs.append(c_out)
            consumers.append(
                ConsumerConfig(
                    name=cname,
                    kind=str(kind),
                    out_dir=c_out,
                    actor=str(cspec.get("actor") or f"collector:{raw_name}").strip(),
                    reason=str(cspec.get("reason") or f"Profile export for {raw_name}").strip(),
                    include_attachments=bool(cspec.get("include_attachments", True)),
                    receipt_identity=cspec.get("receipt_identity", False) is True,
                )
            )

        parsed_profiles[raw_name] = ProfileConfig(
            name=raw_name,
            description=str(spec.get("description") or "").strip(),
            audience=audience.strip(),
            bucket_dir=bucket_dir,
            state_dir=state_dir,
            outbox_dir=outbox_dir,
            handling=handling,
            jira_allow_projects=tuple(jira_projects),
            jira_jql_scopes=scoped_jqls,
            confluence_allow_spaces=tuple(conf_spaces),
            confluence_cql_scopes=scoped_cqls,
            email_queries=tuple(q.strip() for q in raw_email_queries),
            email_eml_paths=eml_paths,
            dropbox_paths=dropbox_paths,
            dropbox_system=dropbox_system,
            consumers=tuple(consumers),
            instance_root=root,
            gdrive_collections=gdrive_collections,
            gdrive_allow_drives=gdrive_drives,
            servicenow_allow_tables=tuple(snow_tables),
            servicenow_queries=tuple(snow_queries),
            servicenow_include_drafts=snow_drafts,
            gdrive_collect_roots=gdrive_roots,
            servicenow_cmdb_classes=snow_classes,
        )

    default_profile = payload.get("default_profile")
    if default_profile is not None:
        if not isinstance(default_profile, str) or default_profile not in parsed_profiles:
            raise ConfigError(
                f"default_profile {default_profile!r} is not defined in profiles: {sorted(parsed_profiles)}"
            )

    return ProfilesManifest(
        schema=PROFILES_SCHEMA,
        default_profile=default_profile,
        profiles=parsed_profiles,
        config_path=config_path,
        instance_root=root,
    )


def load_profiles_manifest(
    *,
    instance_root: Path | str | None = None,
    profiles_config: Path | str | None = None,
    require_private_mode: bool = True,
    enforce_private_paths: bool = True,
    environ: Mapping[str, str] | None = None,
) -> ProfilesManifest:
    root = resolve_instance_root(instance_root, environ)
    cfg_path = resolve_profiles_config_path(root, profiles_config, environ)
    payload = read_private_json_file(cfg_path, require_private_mode=require_private_mode)
    return validate_profiles_payload(
        payload,
        instance_root=root,
        config_path=cfg_path,
        enforce_private=enforce_private_paths,
    )


def resolve_profile(
    profile_name: str | None = None,
    *,
    instance_root: Path | str | None = None,
    profiles_config: Path | str | None = None,
    environ: Mapping[str, str] | None = None,
) -> ProfileConfig:
    env = os.environ if environ is None else environ
    manifest = load_profiles_manifest(
        instance_root=instance_root,
        profiles_config=profiles_config,
        environ=env,
    )
    target_name = (profile_name or env.get(ENV_PROFILE, "")).strip() or manifest.default_profile
    if not target_name:
        raise ConfigError("Specify --profile <name> or set default_profile in profiles.local.json")
    if target_name not in manifest.profiles:
        raise ConfigError(
            f"Unknown profile {target_name!r}; available profiles: {', '.join(sorted(manifest.profiles))}"
        )
    return manifest.profiles[target_name]


def _mkdir_private(path: Path) -> None:
    try:
        ensure_private_directory(path)
    except BucketError as exc:
        raise ConfigError(str(exc)) from exc
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(path, 0o700)


def init_instance(
    *,
    instance_root: Path | str | None = None,
    profiles_config: Path | str | None = None,
    instance_name: str | None = None,
    environ: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    root = resolve_instance_root(instance_root, environ)
    cfg_path = resolve_profiles_config_path(root, profiles_config, environ)

    created_profiles_config = False
    if not cfg_path.exists() and not cfg_path.is_symlink():
        try:
            ensure_private_directory(cfg_path)
        except BucketError as exc:
            raise ConfigError(str(exc)) from exc
        example_path = root / PROFILES_EXAMPLE_RELATIVE
        if example_path.is_file() and not example_path.is_symlink():
            template = json.loads(example_path.read_text(encoding="utf-8"))
        else:
            template = default_profiles_template()
        write_private_bytes(cfg_path, canonical_json_bytes(template))
        created_profiles_config = True

    manifest = load_profiles_manifest(
        instance_root=root,
        profiles_config=cfg_path,
        require_private_mode=True,
        enforce_private_paths=True,
        environ=environ,
    )

    local_dir = root / ".local"
    runbook_dir = local_dir / "runbook"
    _mkdir_private(local_dir)
    _mkdir_private(runbook_dir)

    runbook_readme = runbook_dir / "README.md"
    if not runbook_readme.exists() and not runbook_readme.is_symlink():
        write_private_bytes(
            runbook_readme,
            (
                b"# Local Operator Runbook (Gitignored)\n\n"
                b"Store private collection schedules, operator notes, and sync logs in this directory.\n"
            ),
        )

    for prof in manifest.profiles.values():
        CollectorBucket(prof.bucket_dir, enforce_private=True).initialize()
        _mkdir_private(prof.state_dir)
        _mkdir_private(prof.outbox_dir)
        for consumer in prof.consumers:
            _mkdir_private(consumer.out_dir)

    inst_file = local_dir / INSTANCE_MANIFEST
    now = utc_now_iso()
    existing_id: str | None = None
    existing_created: str | None = None
    existing_name: str | None = None
    if inst_file.exists() or inst_file.is_symlink():
        existing = read_private_json_file(inst_file, require_private_mode=True)
        existing_id = str(existing.get("instance_id") or "") or None
        existing_created = str(existing.get("created_at") or "") or None
        existing_name = str(existing.get("instance_name") or "") or None

    instance_id = existing_id or f"inst-{os.urandom(12).hex()}"
    resolved_name = (instance_name or existing_name or root.name).strip()
    instance_doc = {
        "schema": INSTANCE_SCHEMA,
        "instance_id": instance_id,
        "instance_name": resolved_name,
        "instance_root": str(root),
        "created_at": existing_created or now,
        "updated_at": now,
        "profiles_config": str(cfg_path),
        "created_profiles_config": created_profiles_config,
        "default_profile": manifest.default_profile,
        "profiles": {
            name: {
                "audience": p.audience,
                "bucket": str(p.bucket_dir),
                "state_dir": str(p.state_dir),
                "outbox_dir": str(p.outbox_dir),
                "source_scope": p.handling.source_scope,
                "cui": p.handling.cui,
            }
            for name, p in sorted(manifest.profiles.items())
        },
    }
    write_private_bytes(inst_file, canonical_json_bytes(instance_doc))
    return instance_doc
