"""Strictly read-only ServiceNow Table API connector (GET only; stdlib HTTP).

Safeguards:

* Fail-closed table allowlist (`servicenow.allow_tables`) and an optional per-table encoded-query scope.
* `sysparm_display_value=false` always, so stored records hold internal UTC timestamps and raw values that
  never drift with user locale or renamed labels. Identity is `(instance, table, sys_id)`.
* Keyset pagination on `ORDER BY sys_updated_on, sys_id` with overlap handling for tied timestamps
  (never offset pagination), and HTTP 429 recovery by backing off and halving the page size.
* Silent ACL row-drop detection: the Table API omits rows the account cannot read. A scan compares the
  rows it retrieved with `X-Total-Count` and marks receipts `partial` when rows are hidden or the count is
  unavailable. Field-level ACL masking cannot be detected.
"""

from __future__ import annotations

import base64
import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any

from collector.bucket import CollectorBucket, RenditionInput, StoredReceipt, canonical_json_bytes
from collector.connectors import HttpResponse, ResponseOpener, default_http_response_opener
from collector.constants import (
    DEFAULT_OVERLAP_SECONDS,
    SERVICENOW_API_PATH,
    SERVICENOW_CONNECTOR,
    SERVICENOW_DEFAULT_PAGE_SIZE,
    SERVICENOW_MAX_BACKOFF_SECONDS,
    SERVICENOW_MAX_QUERY_LENGTH,
    SERVICENOW_MAX_RETRIES,
    SERVICENOW_MIN_PAGE_SIZE,
    SERVICENOW_PUBLISHED_STATE,
    SERVICENOW_SYS_ID_RE,
    SERVICENOW_TABLES,
)
from collector.cursors import (
    CursorStore,
    build_scope_key,
    format_servicenow_watermark,
    normalize_watermark_iso,
    preflight_upstream_version,
)
from collector.handling import detect_handling, html_to_text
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
TABLE_FIELDS: dict[str, tuple[str, ...]] = {"incident": INCIDENT_FIELDS, "kb_knowledge": KB_FIELDS}
_RETRY_AFTER_RE = re.compile(r"^[0-9]{1,4}$")
_TIMESTAMP_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}$")


class ServiceNowError(RuntimeError):
    """Raised for ServiceNow connector failures. `status` is the HTTP status for HTTP errors."""

    def __init__(self, message: str, *, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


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


def compose_servicenow_query(*parts: str | None) -> str:
    """AND-join validated encoded-query fragments (profile scope first, then operator scope)."""
    return "^".join(v for v in (validate_encoded_query(p) for p in parts) if v)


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
    number = _scalar(row.get("number")) or sys_id
    title = _scalar(row.get("short_description")) or number
    lines = [f"# {title}", "", f"- Table: {table}", f"- Number: {number}", f"- Sys ID: {sys_id}"]
    if table == "kb_knowledge":
        lines.append(f"- Knowledge version: {_scalar(row.get('version')) or '-'}")
        lines.append(f"- Workflow state: {_scalar(row.get('workflow_state')) or '-'}")
        lines.append(f"- Knowledge base: {_scalar(row.get('kb_knowledge_base')) or '-'}")
        body = html_to_text(_scalar(row.get("text")))
        empty = "_(empty article)_"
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

    def _get(self, path: str, params: Mapping[str, Any], state: _ScanState | None = None) -> HttpResponse:
        """GET with 429 recovery: back off, then halve the scan's page size down to the floor."""
        attempt = 0
        while True:
            call_params = dict(params)
            if state is not None and "sysparm_limit" in call_params:
                call_params["sysparm_limit"] = state.page_size
            url = f"{self.base_url}{path}?{urllib.parse.urlencode(call_params)}"
            req = urllib.request.Request(
                url,
                method="GET",
                headers={"Authorization": self._authorization, "Accept": "application/json"},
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
    def _scope(table: str, query: str | None, include_drafts: bool) -> str:
        parts = [validate_encoded_query(query)]
        if table == "kb_knowledge" and not include_drafts:
            parts.append(f"workflow_state={SERVICENOW_PUBLISHED_STATE}")
        return "^".join(p for p in parts if p)

    # -- reads ------------------------------------------------------------------

    def get_record(
        self,
        table: str,
        sys_id: str,
        *,
        query: str | None = None,
        allow_tables: Sequence[str] | None = None,
        include_drafts: bool = False,
    ) -> dict[str, Any]:
        """Read one record through the same scope as a scan (profile query, published-only knowledge)."""
        table = self._check_table(table, allow_tables)
        if not SERVICENOW_SYS_ID_RE.fullmatch(sys_id):
            raise ServiceNowError(f"Invalid sys_id: {sys_id!r}")
        scope = self._scope(table, query, include_drafts)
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
        scope = self._scope(table, query, include_drafts)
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
            counted, cut = 0, len(ordered)
            for index, row in enumerate(ordered):
                if not (is_known and is_known(row)):
                    counted += 1
                    if counted == limit:
                        cut = index + 1
                        break
            ordered = ordered[:cut]
        envelope: dict[str, Any] = {
            "acl_check": "x-total-count",
            "expected_count": state.expected_total,
            "visible_count": visible,
            "truncated": truncated,
            "rate_limited": state.rate_limited,
            "final_page_size": state.page_size,
        }
        reason: str | None = None
        if state.expected_total is None:
            reason = "total_count_unavailable: cannot confirm that no rows were hidden by ACLs"
        elif not truncated and visible < state.expected_total:
            reason = (
                f"acl_row_drop_suspected: {state.expected_total - visible} of {state.expected_total} "
                "matching rows were not visible to the account"
            )
        envelope["complete"] = reason is None
        if reason is not None:
            envelope["reason"] = reason
        return {"rows": ordered, "envelope": envelope}

    def search(
        self,
        table: str,
        *,
        query: str | None = None,
        limit: int | None = 50,
        allow_tables: Sequence[str] | None = None,
        include_drafts: bool = False,
    ) -> list[dict[str, Any]]:
        return self.scan(
            table, query=query, limit=limit, allow_tables=allow_tables, include_drafts=include_drafts
        )["rows"]

    # -- collection -------------------------------------------------------------

    def collect_table(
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
    ) -> list[StoredReceipt]:
        table = self._check_table(table, allow_tables)
        wanted = list(dict.fromkeys(s.strip() for s in sys_ids if s.strip()))
        markings = list(explicit_markings)
        use_incremental = bool(incremental and not full_rescan and not wanted)
        store = cursor_store or CursorStore(bucket)
        scope_query = self._scope(table, query, include_drafts)
        scope_key = build_scope_key(SERVICENOW_CONNECTOR, instance=self.base_url, table=table, query=scope_query)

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

        if wanted:
            rows = [
                self.get_record(table, s, query=query, allow_tables=allow_tables, include_drafts=include_drafts)
                for s in wanted
            ]
            envelope: dict[str, Any] = {"acl_check": "direct-get", "complete": True, "visible_count": len(rows)}
        else:
            prior = store.get_cursor(SERVICENOW_CONNECTOR, scope_key, profile=profile) if use_incremental else None
            since = (
                format_servicenow_watermark(prior.watermark_updated_at, overlap_seconds=overlap_seconds)
                if prior is not None
                else None
            )
            scanned = self.scan(
                table,
                query=query,
                since=since,
                limit=limit,
                page_size=page_size,
                allow_tables=allow_tables,
                include_drafts=include_drafts,
                is_known=lambda row: known(row) is not None,
            )
            rows, envelope = scanned["rows"], scanned["envelope"]

        completeness = "complete" if envelope["complete"] else "partial"
        stored: list[StoredReceipt] = []
        for row in rows:
            if completeness == "complete":
                hit = known(row)
                if hit is not None:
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
        return stored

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
    ) -> StoredReceipt:
        sys_id = _scalar(row["sys_id"])
        normalized = record_to_normalized(table, row, instance=self.base_url)
        stem = f"{table}-{sys_id}"
        renditions = [
            RenditionInput(
                role="structured-record",
                data=canonical_json_bytes(normalized),
                filename=f"{stem}.record.json",
                mime="application/json",
            )
        ]
        prose = f"{normalized['fields'].get('short_description', '')}\n\n{_scalar(row.get('description'))}\n"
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
        else:
            handling = detect_handling(
                prose.encode("utf-8"),
                mime="text/plain",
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
        if completeness != "complete":
            metadata["errors"] = [str(envelope.get("reason") or "incomplete visibility")]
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
            handling=handling,
            metadata=metadata,
            scan_completeness=completeness,
        )
