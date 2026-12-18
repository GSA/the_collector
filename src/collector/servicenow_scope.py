"""Leaf ServiceNow scope validation shared by profile parsing and the connector (imports no connector)."""

from __future__ import annotations

from collections.abc import Iterable

from collector.connectors import ConnectorError
from collector.constants import SERVICENOW_MAX_CMDB_CLASSES, SERVICENOW_MAX_QUERY_LENGTH, SERVICENOW_TABLE_RE


class ServiceNowError(ConnectorError):
    """Raised for ServiceNow connector failures. `status` is the HTTP status for HTTP errors."""


def validate_encoded_query(query: str | None) -> str:
    """Return a stripped encoded query, refusing clauses that could widen or reorder the collector's scope.

    Clauses are AND-joined with the collector's own scope (allowed state, keyset conditions) and ordering, so
    the query may not contain `^OR...` (which would bind looser than the AND), `^NQ` (a second query),
    `^EQ`, `ORDERBY...`, `GROUPBY...`, empty clauses (`^^`), control characters, or exceed the length limit.
    """
    cleaned = (query or "").strip()
    if len(cleaned) > SERVICENOW_MAX_QUERY_LENGTH:
        raise ServiceNowError(f"Encoded query exceeds {SERVICENOW_MAX_QUERY_LENGTH} characters")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in cleaned):
        raise ServiceNowError("Encoded query contains control characters")
    if not cleaned:
        return ""
    for segment in cleaned.split("^"):
        if not segment.strip():
            raise ServiceNowError("Encoded query contains an empty clause")
        if segment.startswith(("OR", "NQ", "EQ", "GROUPBY")):
            raise ServiceNowError(f"Encoded query clause {segment[:12]!r} is not allowed (only AND-ed conditions)")
    return cleaned


def validate_cmdb_classes(classes: Iterable[str]) -> tuple[str, ...]:
    """Return a deduplicated CMDB class allowlist; names are table-name tokens, never query fragments."""
    cleaned = tuple(dict.fromkeys(str(c).strip() for c in classes if str(c).strip()))
    for name in cleaned:
        if not SERVICENOW_TABLE_RE.fullmatch(name):
            raise ServiceNowError(f"Invalid CMDB class name: {name!r}")
    if len(cleaned) > SERVICENOW_MAX_CMDB_CLASSES:
        raise ServiceNowError(f"At most {SERVICENOW_MAX_CMDB_CLASSES} CMDB classes may be allowlisted")
    return cleaned
