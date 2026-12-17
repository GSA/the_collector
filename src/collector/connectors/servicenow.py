"""Strictly read-only ServiceNow Table API connector (GET only; stdlib HTTP).

Allowlist, keyset pagination, rate-limit recovery, ACL row-drop detection, child records, CMDB topology,
and unobserved reporting are specified once in `docs/design/architecture.md` (section 5, ServiceNow).
Records are fetched with `sysparm_display_value=false`; identity is `(instance, table, sys_id)`.
"""

from __future__ import annotations

import base64
import hashlib
import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from collector.bucket import (
    AttachmentInput,
    CollectorBucket,
    RenditionInput,
    StoredReceipt,
    canonical_json_bytes,
    write_private_bytes,
)
from collector.connectors import (
    ConnectorError,
    HttpResponse,
    ResponseOpener,
    dedupe_nonempty_ids,
    default_http_response_opener,
)
from collector.constants import (
    DEFAULT_OVERLAP_SECONDS,
    SERVICENOW_API_PATH,
    SERVICENOW_ATTACHMENT_API_PATH,
    SERVICENOW_CHILD_TABLES,
    SERVICENOW_CMDB_TABLES,
    SERVICENOW_CONNECTOR,
    SERVICENOW_DEFAULT_PAGE_SIZE,
    SERVICENOW_MAX_ATTACHMENT_BYTES,
    SERVICENOW_MAX_BACKOFF_SECONDS,
    SERVICENOW_MAX_CMDB_CLASSES,
    SERVICENOW_MAX_QUERY_LENGTH,
    SERVICENOW_MAX_RETRIES,
    SERVICENOW_MIN_PAGE_SIZE,
    SERVICENOW_OBSERVED_FILENAME,
    SERVICENOW_OBSERVED_SCHEMA,
    SERVICENOW_PUBLISHED_STATE,
    SERVICENOW_SYS_ID_RE,
    SERVICENOW_TABLE_RE,
    SERVICENOW_TABLES,
    SERVICENOW_TICKET_TABLES,
)
from collector.cursors import (
    CursorStore,
    build_scope_key,
    format_servicenow_watermark,
    normalize_watermark_iso,
    preflight_upstream_version,
)
from collector.handling import detect_handling, guess_mime, html_to_text, sanitize_filename
from collector.instance import assert_servicenow_table_allowed
from collector.versions import VersionError, servicenow_upstream_version

INCIDENT_FIELDS = (
    "number",
    "short_description",
    "description",
    "state",
    "priority",
    "impact",
    "urgency",
    "severity",
    "category",
    "subcategory",
    "opened_at",
    "resolved_at",
    "closed_at",
    "close_code",
    "close_notes",
    "caller_id",
    "opened_by",
    "assigned_to",
    "assignment_group",
    "cmdb_ci",
    "business_service",
    "sys_created_on",
    "sys_updated_on",
    "sys_mod_count",
)
KB_FIELDS = (
    "number",
    "short_description",
    "workflow_state",
    "kb_knowledge_base",
    "kb_category",
    "version",
    "valid_to",
    "published",
    "author",
    "sys_created_on",
    "sys_updated_on",
    "sys_mod_count",
)
PROBLEM_FIELDS = (
    "number",
    "short_description",
    "description",
    "state",
    "priority",
    "impact",
    "urgency",
    "category",
    "subcategory",
    "opened_at",
    "resolved_at",
    "closed_at",
    "cause_notes",
    "fix_notes",
    "known_error",
    "assigned_to",
    "assignment_group",
    "cmdb_ci",
    "business_service",
    "sys_created_on",
    "sys_updated_on",
    "sys_mod_count",
)
CHANGE_FIELDS = (
    "number",
    "short_description",
    "description",
    "state",
    "type",
    "priority",
    "risk",
    "impact",
    "category",
    "justification",
    "implementation_plan",
    "backout_plan",
    "test_plan",
    "approval",
    "start_date",
    "end_date",
    "assigned_to",
    "assignment_group",
    "cmdb_ci",
    "business_service",
    "sys_created_on",
    "sys_updated_on",
    "sys_mod_count",
)
CI_FIELDS = (
    "name",
    "sys_class_name",
    "short_description",
    "operational_status",
    "install_status",
    "owned_by",
    "managed_by",
    "support_group",
    "sys_created_on",
    "sys_updated_on",
    "sys_mod_count",
)
REL_FIELDS = ("parent", "child", "type", "sys_created_on", "sys_updated_on", "sys_mod_count")
TABLE_FIELDS: dict[str, tuple[str, ...]] = {
    "incident": INCIDENT_FIELDS,
    "problem": PROBLEM_FIELDS,
    "change_request": CHANGE_FIELDS,
    "kb_knowledge": KB_FIELDS,
    "cmdb_ci": CI_FIELDS,
    "cmdb_rel_ci": REL_FIELDS,
}
# Child record projections: stable fields only, so edits show as real changes and row stamps do not.
JOURNAL_ELEMENTS = ("comments", "work_notes")
JOURNAL_FIELDS = ("sys_id", "element", "value", "sys_created_on", "sys_created_by")
APPROVAL_FIELDS = ("sys_id", "approver", "state", "comments", "sys_created_on")
ATTACHMENT_FIELDS = ("sys_id", "file_name", "content_type", "size_bytes", "sys_created_on")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_RETRY_AFTER_RE = re.compile(r"^[0-9]{1,4}$")
_TIMESTAMP_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}$")


class ServiceNowError(ConnectorError):
    """Raised for ServiceNow connector failures. `status` is the HTTP status for HTTP errors."""


def validate_encoded_query(query: str | None, *, error_cls: type[Exception] = ServiceNowError) -> str:
    """Return a stripped encoded query, refusing clauses that could widen or reorder the collector's scope.

    Clauses are AND-joined with the collector's own scope (allowed state, keyset conditions) and ordering, so
    the query may not contain `^OR...` (which would bind looser than the AND), `^NQ` (a second query),
    `^EQ`, `ORDERBY...`, `GROUPBY...`, empty clauses (`^^`), control characters, or exceed the length limit.
    """
    cleaned = (query or "").strip()
    if len(cleaned) > SERVICENOW_MAX_QUERY_LENGTH:
        raise error_cls(f"Encoded query exceeds {SERVICENOW_MAX_QUERY_LENGTH} characters")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in cleaned):
        raise error_cls("Encoded query contains control characters")
    if not cleaned:
        return ""
    for segment in cleaned.split("^"):
        if not segment.strip():
            raise error_cls("Encoded query contains an empty clause")
        if segment.startswith(("OR", "NQ", "EQ", "GROUPBY")):
            raise error_cls(f"Encoded query clause {segment[:12]!r} is not allowed (only AND-ed conditions)")
    return cleaned


def _scalar(value: Any) -> str:
    if isinstance(value, Mapping):
        value = value.get("value")
    return "" if value is None else str(value)


def servicenow_upstream_version_for(row: Mapping[str, Any]) -> str:
    try:
        return servicenow_upstream_version(row.get("sys_mod_count"), row.get("sys_updated_on"))
    except VersionError as exc:
        raise ServiceNowError(f"Record {row.get('sys_id')!r} has no canonical version: {exc}") from exc


def record_to_normalized(table: str, row: Mapping[str, Any], *, instance: str) -> dict[str, Any]:
    """Stable, locale-independent projection of a record (raw field values; references are sys_ids)."""
    sys_id = _scalar(row.get("sys_id"))
    fields = {name: _scalar(row[name]) for name in TABLE_FIELDS.get(table, ()) if name in row}
    return {
        "table": table,
        "sys_id": sys_id,
        "number": _scalar(row.get("number")),
        "instance": instance,
        "locator": record_locator(instance, table, sys_id),
        "upstream_version": servicenow_upstream_version_for(row),
        "fields": fields,
    }


def record_locator(instance: str, table: str, sys_id: str) -> str:
    return f"{instance.rstrip('/')}/{table}.do?sys_id={sys_id}"


def record_to_markdown(table: str, row: Mapping[str, Any], *, instance: str) -> str:
    """Clean Markdown for a record: title, key facts, and the body flattened from HTML."""
    sys_id = _scalar(row.get("sys_id"))
    number = _scalar(row.get("number")) or _scalar(row.get("name")) or sys_id
    title = _scalar(row.get("short_description")) or number
    lines = [f"# {title}", "", f"- Table: {table}", f"- Number: {number}", f"- Sys ID: {sys_id}"]
    if table == "kb_knowledge":
        lines.append(f"- Knowledge version: {_scalar(row.get('version')) or '-'}")
        lines.append(f"- Workflow state: {_scalar(row.get('workflow_state')) or '-'}")
        lines.append(f"- Knowledge base: {_scalar(row.get('kb_knowledge_base')) or '-'}")
        body = html_to_text(_scalar(row.get("text")))
        empty = "_(empty article)_"
    elif table in SERVICENOW_CMDB_TABLES:
        if table == "cmdb_ci":
            lines.append(f"- Class: {_scalar(row.get('sys_class_name')) or '-'}")
            lines.append(f"- Operational status: {_scalar(row.get('operational_status')) or '-'}")
        else:
            lines.append(f"- Parent: {_scalar(row.get('parent')) or '-'}")
            lines.append(f"- Child: {_scalar(row.get('child')) or '-'}")
        body = _scalar(row.get("short_description")).strip()
        empty = "_(no description)_"
    else:
        lines.append(f"- State: {_scalar(row.get('state')) or '-'}")
        lines.append(f"- Priority: {_scalar(row.get('priority')) or '-'}")
        body = _scalar(row.get("description")).strip()
        empty = "_(no description)_"
    lines.extend(
        [
            f"- Updated (UTC): {_scalar(row.get('sys_updated_on')) or '-'}",
            f"- URL: {record_locator(instance, table, sys_id)}",
            "",
            body or empty,
        ]
    )
    return "\n".join(lines).rstrip() + "\n"


@dataclass(frozen=True)
class CollectReport:
    """Receipts from a collection plus retained records the scope no longer shows (never deletions)."""

    stored: list[StoredReceipt]
    unobserved: list[dict[str, str]]


def validate_cmdb_classes(classes: Iterable[str]) -> tuple[str, ...]:
    """Return a deduplicated CMDB class allowlist; names are table-name tokens, never query fragments."""
    cleaned = tuple(dict.fromkeys(str(c).strip() for c in classes if str(c).strip()))
    for name in cleaned:
        if not SERVICENOW_TABLE_RE.fullmatch(name):
            raise ServiceNowError(f"Invalid CMDB class name: {name!r}")
    if len(cleaned) > SERVICENOW_MAX_CMDB_CLASSES:
        raise ServiceNowError(f"At most {SERVICENOW_MAX_CMDB_CLASSES} CMDB classes may be allowlisted")
    return cleaned


class _ScanState:
    """Mutable per-scan paging and rate-limit state."""

    def __init__(self, page_size: int) -> None:
        self.page_size = page_size
        self.expected_total: int | None = None
        self.total_unavailable = False
        self.rate_limited = 0
        self.requests = 0


class ServiceNowClient:
    """Strictly read-only Table API client (GET requests only)."""

    def __init__(
        self,
        *,
        base_url: str,
        user: str | None = None,
        password: str | None = None,
        bearer_token: str | None = None,
        opener: ResponseOpener | None = None,
        sleeper: Callable[[float], None] = time.sleep,
        timeout: int = 60,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        if bearer_token:
            self._authorization = f"Bearer {bearer_token}"
        elif user and password:
            self._authorization = "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode("ascii")
        else:
            raise ServiceNowError("ServiceNow credentials require a bearer token or a user and password")
        self._opener = opener or default_http_response_opener
        self._sleep = sleeper
        self._timeout = timeout

    # -- HTTP -------------------------------------------------------------------

    def _backoff_seconds(self, attempt: int, retry_after: str | None) -> float:
        if retry_after and _RETRY_AFTER_RE.fullmatch(retry_after.strip()):
            return float(min(int(retry_after.strip()), SERVICENOW_MAX_BACKOFF_SECONDS))
        return float(min(2**attempt, SERVICENOW_MAX_BACKOFF_SECONDS))

    def _get(
        self,
        path: str,
        params: Mapping[str, Any],
        state: _ScanState | None = None,
        *,
        accept: str = "application/json",
    ) -> HttpResponse:
        """GET with 429 recovery: back off, then halve the scan's page size down to the floor."""
        attempt = 0
        while True:
            call_params = dict(params)
            if state is not None and "sysparm_limit" in call_params:
                call_params["sysparm_limit"] = state.page_size
            query_string = f"?{urllib.parse.urlencode(call_params)}" if call_params else ""
            req = urllib.request.Request(
                f"{self.base_url}{path}{query_string}",
                method="GET",
                headers={"Authorization": self._authorization, "Accept": accept},
            )
            if state is not None:
                state.requests += 1
            try:
                return self._opener(req, self._timeout)
            except urllib.error.HTTPError as exc:
                status = exc.code
                retry_after = exc.headers.get("Retry-After") if exc.headers else None
                try:
                    detail = exc.read().decode("utf-8", errors="replace")[:200]
                finally:
                    exc.close()
                if status != 429:
                    hint = "authentication failed" if status in {401, 403} else detail
                    raise ServiceNowError(f"HTTP {status} GET {path}: {hint}", status=status) from exc
                attempt += 1
                if state is not None:
                    state.rate_limited += 1
                if attempt > SERVICENOW_MAX_RETRIES:
                    raise ServiceNowError(f"HTTP 429 GET {path}: rate limit persisted", status=429) from exc
                if state is not None:
                    state.page_size = max(SERVICENOW_MIN_PAGE_SIZE, state.page_size // 2)
                self._sleep(self._backoff_seconds(attempt, retry_after))
            except urllib.error.URLError as exc:
                raise ServiceNowError(f"Network error GET {path}: {exc.reason}") from exc

    @staticmethod
    def _json(response: HttpResponse, path: str) -> Any:
        try:
            return json.loads(response.body.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise ServiceNowError(f"Non-JSON response from {path}") from exc

    def _table_path(self, table: str, sys_id: str | None = None) -> str:
        path = f"{SERVICENOW_API_PATH}/{table}"
        return f"{path}/{sys_id}" if sys_id else path

    @staticmethod
    def _base_params() -> dict[str, Any]:
        # Raw values and internal UTC timestamps: never locale display values.
        return {"sysparm_display_value": "false", "sysparm_exclude_reference_link": "true"}

    # -- guards -----------------------------------------------------------------

    @staticmethod
    def _check_table(table: str, allow_tables: Sequence[str] | None) -> str:
        if allow_tables is not None:
            return assert_servicenow_table_allowed(table, allow_tables, error_cls=ServiceNowError)
        if table not in SERVICENOW_TABLES:
            raise ServiceNowError(f"Unsupported ServiceNow table {table!r}; supported: {', '.join(SERVICENOW_TABLES)}")
        return table

    @staticmethod
    def _scope(
        table: str, query: str | None, include_drafts: bool, cmdb_classes: Iterable[str] = ()
    ) -> str:
        parts = [validate_encoded_query(query)]
        if table == "kb_knowledge" and not include_drafts:
            parts.append(f"workflow_state={SERVICENOW_PUBLISHED_STATE}")
        if table in SERVICENOW_CMDB_TABLES:
            classes = validate_cmdb_classes(cmdb_classes)
            if not classes:
                raise ServiceNowError(f"CMDB table {table!r} requires an explicit class allowlist")
            joined = ",".join(classes)
            if table == "cmdb_ci":
                parts.append(f"sys_class_nameIN{joined}")
            else:  # a relationship is in scope only when both endpoints are
                parts.extend((f"parent.sys_class_nameIN{joined}", f"child.sys_class_nameIN{joined}"))
        return "^".join(p for p in parts if p)

    @staticmethod
    def _check_children(child_tables: Iterable[str], allow_tables: Sequence[str] | None) -> tuple[str, ...]:
        """Validate child tables: only the known child tables, each inside the profile allowlist."""
        wanted = tuple(c for c in SERVICENOW_CHILD_TABLES if c in set(child_tables))
        unknown = sorted(set(child_tables) - set(SERVICENOW_CHILD_TABLES))
        if unknown:
            raise ServiceNowError(
                f"Unsupported child table {unknown[0]!r}; supported: {', '.join(SERVICENOW_CHILD_TABLES)}"
            )
        if allow_tables is not None:
            missing = [c for c in wanted if c not in allow_tables]
            if missing:
                raise ServiceNowError(f"Child table {missing[0]!r} is not in allowed ServiceNow tables")
        return wanted

    def cursor_scope_key(
        self,
        table: str,
        *,
        query: str | None = None,
        include_drafts: bool = False,
        child_tables: Iterable[str] = (),
        cmdb_classes: Iterable[str] = (),
    ) -> str:
        """Cursor scope for a table; enabling child records opens a new scope so earlier cursors never skip them."""
        children = ",".join(c for c in SERVICENOW_CHILD_TABLES if c in set(child_tables)) if table in (
            SERVICENOW_TICKET_TABLES
        ) else ""
        return build_scope_key(
            SERVICENOW_CONNECTOR,
            instance=self.base_url,
            table=table,
            query=self._scope(table, query, include_drafts, cmdb_classes),
            extra=f"children:{children}" if children else None,
        )

    # -- reads ------------------------------------------------------------------

    def get_record(
        self,
        table: str,
        sys_id: str,
        *,
        query: str | None = None,
        allow_tables: Sequence[str] | None = None,
        include_drafts: bool = False,
        cmdb_classes: Iterable[str] = (),
    ) -> dict[str, Any]:
        """Read one record through the same scope as a scan (profile query, published-only knowledge, CMDB classes)."""
        table = self._check_table(table, allow_tables)
        if not SERVICENOW_SYS_ID_RE.fullmatch(sys_id):
            raise ServiceNowError(f"Invalid sys_id: {sys_id!r}")
        scope = self._scope(table, query, include_drafts, cmdb_classes)
        state = _ScanState(SERVICENOW_MIN_PAGE_SIZE)
        rows = self._fetch_page(table, "^".join(p for p in (scope, f"sys_id={sys_id}") if p), state)
        if len(rows) != 1 or _scalar(rows[0].get("sys_id")) != sys_id:
            raise ServiceNowError(f"Record {sys_id} is not visible within the configured {table} scope")
        return rows[0]

    def _fetch_page(
        self, table: str, query: str, state: _ScanState
    ) -> list[dict[str, Any]]:
        params = {**self._base_params(), "sysparm_query": query, "sysparm_limit": state.page_size}
        path = self._table_path(table)
        response = self._get(path, params, state)
        if state.expected_total is None and not state.total_unavailable:
            header = response.headers.get("x-total-count")
            if header is not None and header.strip().isdigit():
                state.expected_total = int(header.strip())
            else:
                state.total_unavailable = True
        payload = self._json(response, path)
        rows = payload.get("result") if isinstance(payload, dict) else None
        if not isinstance(rows, list) or not all(isinstance(r, dict) for r in rows):
            raise ServiceNowError(f"Unexpected list payload from {path}")
        for row in rows:
            if not SERVICENOW_SYS_ID_RE.fullmatch(_scalar(row.get("sys_id"))):
                raise ServiceNowError(f"Record without a valid sys_id in {path}")
            if not _TIMESTAMP_RE.fullmatch(_scalar(row.get("sys_updated_on"))):
                raise ServiceNowError(f"Record {row['sys_id']} has a non-UTC sys_updated_on; refusing to key on it")
        return rows

    def scan(
        self,
        table: str,
        *,
        query: str | None = None,
        since: str | None = None,
        limit: int | None = None,
        page_size: int = SERVICENOW_DEFAULT_PAGE_SIZE,
        allow_tables: Sequence[str] | None = None,
        include_drafts: bool = False,
        is_known: Callable[[Mapping[str, Any]], bool] | None = None,
        cmdb_classes: Iterable[str] = (),
    ) -> dict[str, Any]:
        """Keyset-scan a table in `(sys_updated_on, sys_id)` order and return rows plus the visibility envelope.

        `since` is an inclusive UTC `YYYY-MM-DD HH:MM:SS` lower bound. Each request is an ordinary AND query
        (`sys_updated_on >= T`); rows already seen at the boundary timestamp are skipped. When a boundary
        page adds nothing new (ties wider than a page, or rows hidden by ACLs) the scan moves on with
        `sys_updated_on = T ^ sys_id > last`, then `sys_updated_on > T`, so it always makes progress.

        `limit` bounds the rows the caller still has to fetch: rows for which `is_known` is true (already
        retained at the same version) are returned but do not count, so the overlap window can never starve a
        bounded incremental run, and a run cut off inside a tied timestamp resumes from the same watermark.
        """
        table = self._check_table(table, allow_tables)
        scope = self._scope(table, query, include_drafts, cmdb_classes)
        return self._scan_scope(table, scope, since=since, limit=limit, page_size=page_size, is_known=is_known)

    def _scan_scope(
        self,
        table: str,
        scope: str,
        *,
        since: str | None = None,
        limit: int | None = None,
        page_size: int = SERVICENOW_DEFAULT_PAGE_SIZE,
        is_known: Callable[[Mapping[str, Any]], bool] | None = None,
    ) -> dict[str, Any]:
        """The keyset scan behind `scan`, for an already validated table and scope (also used for child tables)."""
        state = _ScanState(max(SERVICENOW_MIN_PAGE_SIZE, min(int(page_size), 1000)))
        order = "ORDERBYsys_updated_on^ORDERBYsys_id"

        def q(*conditions: str, ordering: str = order) -> str:
            return "^".join(part for part in (scope, *conditions, ordering) if part)

        results: dict[str, dict[str, Any]] = {}
        seen: set[tuple[str, str]] = set()
        max_id_at: dict[str, str] = {}
        cur_ts = since
        truncated = False

        def fresh(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
            return [r for r in rows if (_scalar(r["sys_id"]), _scalar(r["sys_updated_on"])) not in seen]

        while True:
            rows = self._fetch_page(table, q(f"sys_updated_on>={cur_ts}") if cur_ts else q(), state)
            exhausted = len(rows) < state.page_size
            new = fresh(rows)
            if not new and rows and cur_ts and not exhausted:
                # A whole page of already-seen rows: ties at cur_ts are wider than a page. Page them by sys_id,
                # then move past the tied timestamp.
                tail = self._fetch_page(
                    table,
                    q(f"sys_updated_on={cur_ts}", f"sys_id>{max_id_at.get(cur_ts, '')}", ordering="ORDERBYsys_id"),
                    state,
                )
                new = fresh(tail)
                exhausted = False
                if not new:
                    rows = self._fetch_page(table, q(f"sys_updated_on>{cur_ts}"), state)
                    new = fresh(rows)
                    exhausted = len(rows) < state.page_size
            if not new:
                break
            for row in new:
                sys_id, stamp = _scalar(row["sys_id"]), _scalar(row["sys_updated_on"])
                seen.add((sys_id, stamp))
                results.pop(sys_id, None)
                results[sys_id] = row
                if sys_id > max_id_at.get(stamp, ""):
                    max_id_at[stamp] = sys_id
            cur_ts = max(_scalar(r["sys_updated_on"]) for r in new)
            if limit is not None and sum(1 for r in results.values() if not (is_known and is_known(r))) >= limit:
                truncated = True
                break
            if exhausted:
                break

        ordered = sorted(results.values(), key=lambda r: (_scalar(r["sys_updated_on"]), _scalar(r["sys_id"])))
        visible = len(results)
        if limit is not None:
            ordered = self._truncate_unretained(ordered, limit=limit, is_known=is_known)
        return {
            "rows": ordered,
            "envelope": self._build_scan_envelope(state, visible=visible, truncated=truncated),
        }

    @staticmethod
    def _truncate_unretained(
        ordered: list[dict[str, Any]],
        *,
        limit: int,
        is_known: Callable[[Mapping[str, Any]], bool] | None,
    ) -> list[dict[str, Any]]:
        counted = 0
        for index, row in enumerate(ordered):
            if not (is_known and is_known(row)):
                counted += 1
                if counted == limit:
                    return ordered[: index + 1]
        return ordered

    @staticmethod
    def _build_scan_envelope(state: _ScanState, *, visible: int, truncated: bool) -> dict[str, Any]:
        reason: str | None = None
        if state.expected_total is None:
            reason = "total_count_unavailable: cannot confirm that no rows were hidden by ACLs"
        elif not truncated and visible < state.expected_total:
            reason = (
                f"acl_row_drop_suspected: {state.expected_total - visible} of {state.expected_total} "
                "matching rows were not visible to the account"
            )
        envelope: dict[str, Any] = {
            "acl_check": "x-total-count",
            "expected_count": state.expected_total,
            "visible_count": visible,
            "truncated": truncated,
            "rate_limited": state.rate_limited,
            "final_page_size": state.page_size,
            "complete": reason is None,
        }
        if reason is not None:
            envelope["reason"] = reason
        return envelope

    def search(
        self,
        table: str,
        *,
        query: str | None = None,
        limit: int | None = 50,
        allow_tables: Sequence[str] | None = None,
        include_drafts: bool = False,
        cmdb_classes: Iterable[str] = (),
    ) -> list[dict[str, Any]]:
        return self.scan(
            table,
            query=query,
            limit=limit,
            allow_tables=allow_tables,
            include_drafts=include_drafts,
            cmdb_classes=cmdb_classes,
        )["rows"]

    # -- child records ------------------------------------------------------------

    @staticmethod
    def _child_scope(child: str, table: str, sys_id: str) -> str:
        if child == "sys_journal_field":
            return f"name={table}^element_id={sys_id}^elementIN{','.join(JOURNAL_ELEMENTS)}"
        if child == "sysapproval_approver":
            return f"sysapproval={sys_id}"
        return f"table_name={table}^table_sys_id={sys_id}"

    def _download_attachment(self, row: Mapping[str, Any]) -> tuple[bytes | None, str | None]:
        """Download and verify one attachment; returns (bytes, None) or (None, reason)."""
        att_id = _scalar(row.get("sys_id"))
        declared = _scalar(row.get("size_bytes"))
        digest = _scalar(row.get("hash")).lower()
        if not declared.isdigit() or not _SHA256_RE.fullmatch(digest):
            # Without the declared length and SHA-256 the bytes cannot be verified, so they are not retained.
            return None, f"attachment {att_id}: integrity metadata unavailable (size_bytes or SHA-256 hash)"
        if int(declared) > SERVICENOW_MAX_ATTACHMENT_BYTES:
            return None, f"attachment {att_id}: exceeds the {SERVICENOW_MAX_ATTACHMENT_BYTES} byte limit"
        response = self._get(f"{SERVICENOW_ATTACHMENT_API_PATH}/{att_id}/file", {}, accept="*/*")
        data = response.body
        if len(data) != int(declared):
            return None, f"attachment {att_id}: integrity check failed (length {len(data)} != declared {declared})"
        if hashlib.sha256(data).hexdigest() != digest:
            return None, f"attachment {att_id}: integrity check failed (SHA-256 mismatch)"
        return data, None

    def _ingest_child_rows(
        self,
        child: str,
        rows: Sequence[Mapping[str, Any]],
        payload: dict[str, Any],
        attachments: list[AttachmentInput],
        errors: list[str],
    ) -> dict[str, Any] | None:
        if child == "sys_journal_field":
            projected = [{k: _scalar(r.get(k)) for k in JOURNAL_FIELDS} for r in rows]
            payload["journals"] = sorted(projected, key=lambda r: (r["sys_created_on"], r["sys_id"]))
            return None
        if child == "sysapproval_approver":
            payload["approvals"] = [{k: _scalar(r.get(k)) for k in APPROVAL_FIELDS} for r in rows]
            return None

        att_status: dict[str, Any] | None = None
        for att_row in rows:
            entry = {k: _scalar(att_row.get(k)) for k in ATTACHMENT_FIELDS}
            data, reason = self._download_attachment(att_row)
            if data is None:
                att_status = {"status": "incomplete", "reason": str(reason)}
                errors.append(f"{child}: {reason}")
                continue
            entry.update(sha256=hashlib.sha256(data).hexdigest(), byte_length=len(data))
            payload["attachments"].append(entry)
            name = sanitize_filename(_scalar(att_row.get("file_name")), fallback=f"att-{entry['sys_id']}.bin")
            mime = _scalar(att_row.get("content_type")) or guess_mime(name)
            attachments.append(AttachmentInput(attachment_id=entry["sys_id"], filename=name, data=data, mime=mime))
        return att_status

    def _fetch_children(
        self, table: str, row: Mapping[str, Any], child_tables: Sequence[str], page_size: int
    ) -> tuple[dict[str, Any], list[AttachmentInput], list[str]]:
        """Read a ticket's journals, approvals and attachments, reporting each child table's outcome.

        Statuses: `complete` (rows read, possibly none), `incomplete` (rows hidden by ACLs, the count is
        unavailable, or bytes failed verification), `denied` (HTTP 401/403) and `failed` (any other error).
        """
        sys_id = _scalar(row["sys_id"])
        payload: dict[str, Any] = {"journals": [], "approvals": [], "attachments": [], "status": {}}
        attachments: list[AttachmentInput] = []
        errors: list[str] = []
        for child in child_tables:
            status: dict[str, Any] = {"status": "complete"}
            try:
                scanned = self._scan_scope(child, self._child_scope(child, table, sys_id), page_size=page_size)
                if not scanned["envelope"]["complete"]:
                    status = {"status": "incomplete", "reason": str(scanned["envelope"]["reason"])}
                att_status = self._ingest_child_rows(child, scanned["rows"], payload, attachments, errors)
                if att_status is not None:
                    status = att_status
            except ServiceNowError as exc:
                denied = exc.status in {401, 403}
                status = {"status": "denied" if denied else "failed", "reason": str(exc)}
            if status["status"] != "complete" and not any(e.startswith(f"{child}:") for e in errors):
                errors.append(f"{child}: {status['status']}: {status.get('reason', '')}")
            payload["status"][child] = status
        return payload, attachments, errors

    def _changed_parent_rows(
        self,
        table: str,
        scope: str,
        child_tables: Sequence[str],
        *,
        since: str,
        exclude: set[str],
        page_size: int,
    ) -> tuple[list[dict[str, Any]], list[str]]:
        """Find tickets whose only change since `since` is a child record (an attachment or approval edit).

        Returns the extra parent rows and the reasons discovery could not be completed.
        """
        parent_field = {"sys_journal_field": "element_id", "sysapproval_approver": "sysapproval"}
        extra_scope = {"sys_journal_field": f"name={table}", "sys_attachment": f"table_name={table}"}
        parent_ids: dict[str, None] = {}
        problems: list[str] = []
        for child in child_tables:
            try:
                scanned = self._scan_scope(child, extra_scope.get(child, ""), since=since, page_size=page_size)
            except ServiceNowError as exc:
                problems.append(f"child_discovery_failed: {child}: {exc}")
                continue
            if not scanned["envelope"]["complete"]:
                problems.append(f"child_discovery_incomplete: {child}: {scanned['envelope']['reason']}")
            for row in scanned["rows"]:
                pid = _scalar(row.get(parent_field.get(child, "table_sys_id")))
                if SERVICENOW_SYS_ID_RE.fullmatch(pid) and pid not in exclude:
                    parent_ids.setdefault(pid)
        found: list[dict[str, Any]] = []
        ids = list(parent_ids)
        for start in range(0, len(ids), 50):
            chunk = ids[start : start + 50]
            query = "^".join(p for p in (scope, f"sys_idIN{','.join(chunk)}") if p)
            # Page each chunk to exhaustion: a throttled lookup halves the page size but never drops parents.
            looked_up = self._scan_scope(table, query, page_size=page_size)
            found.extend(looked_up["rows"])
            if not looked_up["envelope"]["complete"]:
                problems.append(f"child_parent_lookup_incomplete: {looked_up['envelope']['reason']}")
        return found, problems

    # -- collection -------------------------------------------------------------

    def collect_table(self, bucket: CollectorBucket, table: str, **kwargs: Any) -> list[StoredReceipt]:
        """Collect one table into the bucket; see `collect_table_report` for the arguments."""
        return self.collect_table_report(bucket, table, **kwargs).stored

    def _load_report_rows(
        self,
        *,
        table: str,
        wanted: list[str],
        query: str | None,
        allow_tables: Sequence[str] | None,
        include_drafts: bool,
        classes: tuple[str, ...],
        scope_query: str,
        since: str | None,
        limit: int | None,
        page_size: int,
        children: Sequence[str],
        is_known: Callable[[Mapping[str, Any]], bool],
    ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        if wanted:
            rows = [
                self.get_record(
                    table,
                    s,
                    query=query,
                    allow_tables=allow_tables,
                    include_drafts=include_drafts,
                    cmdb_classes=classes,
                )
                for s in wanted
            ]
            return rows, {"acl_check": "direct-get", "complete": True, "visible_count": len(rows)}

        scanned = self._scan_scope(
            table,
            scope_query,
            since=since,
            limit=limit,
            page_size=page_size,
            is_known=is_known,
        )
        rows, envelope = scanned["rows"], dict(scanned["envelope"])
        if children and since is not None:
            extra_rows, problems = self._changed_parent_rows(
                table,
                scope_query,
                children,
                since=since,
                exclude={_scalar(r["sys_id"]) for r in rows},
                page_size=page_size,
            )
            rows = sorted([*rows, *extra_rows], key=lambda r: (_scalar(r["sys_updated_on"]), _scalar(r["sys_id"])))
            if problems:
                envelope.update(complete=False, reason="; ".join(problems))
        return rows, envelope

    def collect_table_report(
        self,
        bucket: CollectorBucket,
        table: str,
        *,
        query: str | None = None,
        sys_ids: Iterable[str] = (),
        limit: int | None = None,
        page_size: int = SERVICENOW_DEFAULT_PAGE_SIZE,
        explicit_cui: bool = False,
        explicit_markings: Iterable[str] = (),
        source_scope: str = "restricted",
        allow_tables: Sequence[str] | None = None,
        include_drafts: bool = False,
        incremental: bool = False,
        full_rescan: bool = False,
        overlap_seconds: int = DEFAULT_OVERLAP_SECONDS,
        profile: str = "default",
        cursor_store: CursorStore | None = None,
        child_tables: Iterable[str] = (),
        cmdb_classes: Iterable[str] = (),
    ) -> CollectReport:
        table = self._check_table(table, allow_tables)
        requested_children = self._check_children(tuple(child_tables), allow_tables)
        children = requested_children if table in SERVICENOW_TICKET_TABLES else ()
        classes = validate_cmdb_classes(cmdb_classes) if table in SERVICENOW_CMDB_TABLES else ()
        wanted = dedupe_nonempty_ids(sys_ids)
        markings = list(explicit_markings)
        use_incremental = bool(incremental and not full_rescan and not wanted)
        store = cursor_store or CursorStore(bucket)
        scope_query = self._scope(table, query, include_drafts, classes)
        scope_key = self.cursor_scope_key(
            table, query=query, include_drafts=include_drafts, child_tables=children, cmdb_classes=classes
        )

        def known(row: Mapping[str, Any]) -> StoredReceipt | None:
            """Same sys_mod_count + sys_updated_on already retained (same handling floor): no new receipt."""
            return preflight_upstream_version(
                bucket,
                connector=SERVICENOW_CONNECTOR,
                system=SERVICENOW_CONNECTOR,
                instance=self.base_url,
                upstream_id=f"{table}/{_scalar(row['sys_id'])}",
                upstream_version=servicenow_upstream_version_for(row),
                explicit_cui=explicit_cui,
                explicit_markings=markings,
                source_scope=source_scope,
            )

        prior = store.get_cursor(SERVICENOW_CONNECTOR, scope_key, profile=profile) if use_incremental else None
        since = (
            format_servicenow_watermark(prior.watermark_updated_at, overlap_seconds=overlap_seconds)
            if prior is not None and prior.watermark_updated_at
            else None
        )
        rows, envelope = self._load_report_rows(
            table=table,
            wanted=wanted,
            query=query,
            allow_tables=allow_tables,
            include_drafts=include_drafts,
            classes=classes,
            scope_query=scope_query,
            since=since,
            limit=limit,
            page_size=page_size,
            children=children,
            is_known=lambda row: known(row) is not None,
        )

        completeness = "complete" if envelope["complete"] else "partial"
        stored: list[StoredReceipt] = []
        for row in rows:
            if completeness == "complete" and not children and (hit := known(row)) is not None:
                stored.append(hit)
                continue
            stored.append(
                self._record_row(
                    bucket,
                    table,
                    row,
                    envelope=envelope,
                    completeness=completeness,
                    explicit_cui=explicit_cui,
                    explicit_markings=markings,
                    source_scope=source_scope,
                    child_tables=children,
                    page_size=page_size,
                )
            )

        if use_incremental:
            store.commit_batch(
                SERVICENOW_CONNECTOR,
                scope_key,
                profile=profile,
                observed_versions=[
                    normalize_watermark_iso(_scalar(r.get("sys_updated_on")).replace(" ", "T") + "Z") for r in rows
                ],
                stored_receipts=stored,
                skipped_count=sum(1 for s in stored if not s.created),
                overlap_seconds=overlap_seconds,
            )
        proves_absence = (
            not wanted
            and since is None
            and limit is None
            and not envelope.get("truncated")
            and all(s.receipt["scan_completeness"] == "complete" for s in stored)
            and envelope["complete"]
        )
        unobserved = self._reconcile_observed(
            bucket, scope_key, stored, complete=proves_absence, record=not wanted
        )
        return CollectReport(stored=stored, unobserved=unobserved)

    @staticmethod
    def _reconcile_observed(
        bucket: CollectorBucket, scope_key: str, stored: Sequence[StoredReceipt], *, complete: bool, record: bool
    ) -> list[dict[str, str]]:
        """Track which records a scope has shown, and report retained ones a later complete scan no longer shows.

        Membership is rebuildable state (`state/servicenow-observed.json`), never receipt data. "Unobserved" is
        not "deleted": a record can leave a scope by retirement, a class or query change, or an ACL change, and
        `sys_audit_delete` is typically unreadable. Receipts and blobs are never touched, a bounded, incremental
        or partial run only adds observations, and an unobserved record is reported until it reappears.
        """
        if not record:
            return []
        seen = {str(s.receipt["origin"]["upstream_id"]): s.receipt["receipt_id"] for s in stored}
        path = bucket.root / "state" / SERVICENOW_OBSERVED_FILENAME
        with bucket.lock():
            doc: dict[str, Any] = {"schema": SERVICENOW_OBSERVED_SCHEMA, "scopes": {}}
            if path.is_file() and not path.is_symlink():
                try:
                    loaded = json.loads(path.read_text(encoding="utf-8"))
                    if isinstance(loaded.get("scopes"), dict):
                        doc["scopes"] = loaded["scopes"]
                except (OSError, ValueError, AttributeError):
                    doc["scopes"] = {}  # unreadable state is rebuilt by the next complete run
            entry = doc["scopes"].get(scope_key) or {}
            observed = {str(i) for i in entry.get("observed", [])} | set(seen)
            unobserved = {str(i) for i in entry.get("unobserved", [])} - set(seen)
            if complete:
                unobserved |= {i for i in observed if i not in seen}
                observed = set(seen)
            doc["scopes"][scope_key] = {"observed": sorted(observed), "unobserved": sorted(unobserved)}
            write_private_bytes(path, canonical_json_bytes(doc))
            latest = {
                str(r["origin"]["upstream_id"]): r["receipt_id"]
                for r in bucket.iter_receipts(connector=SERVICENOW_CONNECTOR, latest_only=True)
            }
        return [
            {"upstream_id": i, "receipt_id": latest[i]} for i in sorted(unobserved) if i in latest
        ]

    def _build_row_renditions_and_handling(
        self,
        table: str,
        row: dict[str, Any],
        normalized: dict[str, Any],
        *,
        stem: str,
        journal_text: str,
        explicit_cui: bool,
        explicit_markings: list[str],
        source_scope: str,
    ) -> tuple[list[RenditionInput], dict[str, Any]]:
        renditions = [
            RenditionInput(
                role="structured-record",
                data=canonical_json_bytes(normalized),
                filename=f"{stem}.record.json",
                mime="application/json",
            )
        ]
        if table == "kb_knowledge":
            markdown = record_to_markdown(table, row, instance=self.base_url).encode("utf-8")
            renditions.append(
                RenditionInput(role="markdown", data=markdown, filename=f"{stem}.md", mime="text/markdown")
            )
            handling = detect_handling(
                markdown,
                mime="text/markdown",
                explicit_cui=explicit_cui,
                explicit_markings=explicit_markings,
                source_scope=source_scope,
            )
            return renditions, handling

        prose = f"{normalized['fields'].get('short_description', '')}\n\n{_scalar(row.get('description'))}\n"
        if journal_text:
            prose += f"{journal_text}\n"
        handling = detect_handling(
            prose.encode("utf-8"),
            mime="text/plain",
            explicit_cui=explicit_cui,
            explicit_markings=explicit_markings,
            source_scope=source_scope,
        )
        return renditions, handling

    def _record_row(
        self,
        bucket: CollectorBucket,
        table: str,
        row: dict[str, Any],
        *,
        envelope: Mapping[str, Any],
        completeness: str,
        explicit_cui: bool,
        explicit_markings: list[str],
        source_scope: str,
        child_tables: Sequence[str] = (),
        page_size: int = SERVICENOW_DEFAULT_PAGE_SIZE,
    ) -> StoredReceipt:
        sys_id = _scalar(row["sys_id"])
        normalized = record_to_normalized(table, row, instance=self.base_url)
        attachments: list[AttachmentInput] = []
        child_errors: list[str] = []
        journal_text = ""
        if child_tables:
            payload, attachments, child_errors = self._fetch_children(table, row, child_tables, page_size)
            normalized["children"] = payload
            journal_text = "\n".join(
                [*(j["value"] for j in payload["journals"]), *(a["comments"] for a in payload["approvals"])]
            )
            if child_errors:
                completeness = "partial"
        stem = f"{table}-{sys_id}"
        renditions, handling = self._build_row_renditions_and_handling(
            table,
            row,
            normalized,
            stem=stem,
            journal_text=journal_text,
            explicit_cui=explicit_cui,
            explicit_markings=explicit_markings,
            source_scope=source_scope,
        )
        metadata: dict[str, Any] = {
            "table": table,
            "sys_id": sys_id,
            "number": normalized["number"],
            "visibility": dict(envelope),
        }
        if table == "kb_knowledge":
            metadata["kb_version"] = _scalar(row.get("version"))
            metadata["workflow_state"] = _scalar(row.get("workflow_state"))
        if table == "cmdb_ci":
            metadata["sys_class_name"] = _scalar(row.get("sys_class_name"))
        if child_tables:
            metadata["child_status"] = {k: v["status"] for k, v in normalized["children"]["status"].items()}
        errors = [
            *child_errors,
            *([str(envelope.get("reason") or "incomplete visibility")] if not envelope["complete"] else []),
        ]
        if errors:
            metadata["errors"] = errors
        return bucket.record(
            connector=SERVICENOW_CONNECTOR,
            origin_kind="declared-remote",
            system=SERVICENOW_CONNECTOR,
            instance=self.base_url,
            upstream_id=f"{table}/{sys_id}",
            upstream_version=normalized["upstream_version"],
            locator=normalized["locator"],
            artifact_bytes=canonical_json_bytes(row),
            artifact_filename=f"{stem}.json",
            artifact_mime="application/json",
            renditions=renditions,
            attachments=attachments,
            handling=handling,
            metadata=metadata,
            scan_completeness=completeness,
        )
