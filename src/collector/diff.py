"""Source-aware revision diffing and collector.diff/v1 materiality classification."""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from html.parser import HTMLParser
from typing import TYPE_CHECKING, Any

from collector.constants import DIFF_CLASSIFICATIONS, DIFF_SCHEMA, RECEIPT_ID_RE
from collector.handling import adf_to_text, html_to_text, sha256_hex, user_display_name

if TYPE_CHECKING:
    from collector.bucket import CollectorBucket

BlobReader = Callable[[dict[str, Any]], bytes]


class DiffError(RuntimeError):
    """Raised when a collector.diff/v1 payload or diff input violates contract invariants."""


def _canonical_field_token(name: str) -> str:
    camel_split = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name.strip())
    return re.sub(r"[^a-z0-9_]+", "_", camel_split.lower()).strip("_")


def _compact_token(name: str) -> str:
    return _canonical_field_token(name).replace("_", "")


# Core semantic, status, security, handling, and attachment fields that can NEVER be
# downgraded to trivial via profile configuration.
PROTECTED_MATERIAL_FIELDS: frozenset[str] = frozenset(
    {
        "acceptance_criteria",
        "acceptance_criteria_html",
        "acceptance_criteria_text",
        "artifact",
        "attachment",
        "attachments",
        "body",
        "cc",
        "comment",
        "comments",
        "components",
        "cui",
        "description",
        "description_html",
        "description_text",
        "detected_banner",
        "fix_versions",
        "fixversions",
        "from",
        "handling",
        "issuelinks",
        "issuetype",
        "labels",
        "markings",
        "parent",
        "priority",
        "project",
        "resolution",
        "scan_completeness",
        "security",
        "security_level",
        "source_scope",
        "space",
        "space_key",
        "status",
        "storage_xhtml",
        "subject",
        "summary",
        "title",
        "to",
        "type",
    }
)

DEFAULT_JIRA_TRIVIAL_FIELDS: frozenset[str] = frozenset(
    {
        "aggregateprogress",
        "aggregatetimeestimate",
        "aggregatetimeoriginalestimate",
        "aggregatetimespent",
        "closedsprints",
        "development",
        "epic_color",
        "export_generated",
        "ghx_lexorank",
        "issuerestriction",
        "lastviewed",
        "lexorank",
        "progress",
        "rank",
        "sprint",
        "statuscategorychangedate",
        "timeestimate",
        "timeoriginalestimate",
        "timespent",
        "updated",
        "votecount",
        "votes",
        "watchcount",
        "watches",
        "worklog",
        "workratio",
    }
)

DEFAULT_CONFLUENCE_TRIVIAL_FIELDS: frozenset[str] = frozenset(
    {
        "by",
        "created_at",
        "friendly_when",
        "macro_id",
        "message",
        "minor_edit",
        "minoredit",
        "number",
        "sync_rev",
        "updated",
        "version",
        "version_message",
        "when",
    }
)

DEFAULT_EMAIL_TRIVIAL_FIELDS: frozenset[str] = frozenset(
    {
        "estimate",
        "history_id",
        "historyid",
        "internal_date",
        "internaldate",
        "label_ids",
        "labelids",
        "snippet",
    }
)

# ServiceNow bookkeeping that changes without a substantive edit: row stamps and CMDB discovery refresh times.
DEFAULT_SERVICENOW_TRIVIAL_FIELDS: frozenset[str] = frozenset(
    {
        "last_discovered",
        "sys_mod_count",
        "sys_updated_by",
        "sys_updated_on",
    }
)

DEFAULT_GENERIC_TRIVIAL_FIELDS: frozenset[str] = frozenset(
    {
        "modified_time",
        "modifiedtime",
        "updated",
        "upstream_version",
        "version",
        "viewed_by_me_time",
    }
)


PROTECTED_MATERIAL_COMPACT: frozenset[str] = frozenset(_compact_token(x) for x in PROTECTED_MATERIAL_FIELDS)


def _is_protected_field(name: str) -> bool:
    tok = _canonical_field_token(name)
    return tok in PROTECTED_MATERIAL_FIELDS or _compact_token(tok) in PROTECTED_MATERIAL_COMPACT


def _clean_trivial_set(items: Iterable[str]) -> frozenset[str]:
    cleaned: set[str] = set()
    for raw in items:
        tok = _canonical_field_token(str(raw))
        if tok and not _is_protected_field(tok):
            cleaned.add(tok)
    return frozenset(cleaned)


_TRIVIAL_FIELD_ATTRS: tuple[str, ...] = (
    "jira_trivial_fields",
    "confluence_trivial_fields",
    "email_trivial_fields",
    "servicenow_trivial_fields",
    "generic_trivial_fields",
)


@dataclass(frozen=True)
class DiffPolicy:
    """Configurable per-profile materiality classification policy (fail-closed on unknown fields)."""

    jira_trivial_fields: frozenset[str] = field(default_factory=lambda: DEFAULT_JIRA_TRIVIAL_FIELDS)
    confluence_trivial_fields: frozenset[str] = field(default_factory=lambda: DEFAULT_CONFLUENCE_TRIVIAL_FIELDS)
    email_trivial_fields: frozenset[str] = field(default_factory=lambda: DEFAULT_EMAIL_TRIVIAL_FIELDS)
    servicenow_trivial_fields: frozenset[str] = field(default_factory=lambda: DEFAULT_SERVICENOW_TRIVIAL_FIELDS)
    generic_trivial_fields: frozenset[str] = field(default_factory=lambda: DEFAULT_GENERIC_TRIVIAL_FIELDS)
    confluence_minor_edit_trivial: bool = True
    ignore_whitespace_and_macro_noise: bool = True

    def __post_init__(self) -> None:
        for attr in _TRIVIAL_FIELD_ATTRS:
            object.__setattr__(self, attr, _clean_trivial_set(getattr(self, attr)))

    @classmethod
    def from_mapping(cls, data: DiffPolicy | Mapping[str, Any] | None = None) -> DiffPolicy:
        if data is None:
            return cls()
        if isinstance(data, cls):
            return data
        if not isinstance(data, Mapping):
            raise DiffError(f"DiffPolicy configuration must be a mapping, got {type(data).__name__}")

        def _merge(default_set: frozenset[str], key: str) -> frozenset[str]:
            extra = data.get(key)
            if extra is None:
                return default_set
            if not isinstance(extra, Iterable) or isinstance(extra, (str, bytes)):
                raise DiffError(f"{key} must be a list of field names")
            if data.get("replace_defaults"):
                return _clean_trivial_set(extra)
            return _clean_trivial_set([*default_set, *(str(x) for x in extra)])

        return cls(
            jira_trivial_fields=_merge(DEFAULT_JIRA_TRIVIAL_FIELDS, "jira_trivial_fields"),
            confluence_trivial_fields=_merge(DEFAULT_CONFLUENCE_TRIVIAL_FIELDS, "confluence_trivial_fields"),
            email_trivial_fields=_merge(DEFAULT_EMAIL_TRIVIAL_FIELDS, "email_trivial_fields"),
            servicenow_trivial_fields=_merge(DEFAULT_SERVICENOW_TRIVIAL_FIELDS, "servicenow_trivial_fields"),
            generic_trivial_fields=_merge(DEFAULT_GENERIC_TRIVIAL_FIELDS, "generic_trivial_fields"),
            confluence_minor_edit_trivial=bool(data.get("confluence_minor_edit_trivial", True)),
            ignore_whitespace_and_macro_noise=bool(data.get("ignore_whitespace_and_macro_noise", True)),
        )

    def is_trivial_field(self, connector: str, field_name: str) -> bool:
        tok = _canonical_field_token(field_name)
        if not tok or _is_protected_field(tok):
            return False
        compact = _compact_token(tok)
        conn = connector.strip().lower()
        if conn == "jira":
            pool = self.jira_trivial_fields | self.generic_trivial_fields
        elif conn == "confluence":
            pool = self.confluence_trivial_fields | self.generic_trivial_fields
        elif conn in {"gmail", "eml", "email"}:
            pool = self.email_trivial_fields | self.generic_trivial_fields
        elif conn == "servicenow":
            # No generic pool: a knowledge article `version` or any unlisted field stays material.
            pool = self.servicenow_trivial_fields
        else:
            pool = self.generic_trivial_fields
        return tok in pool or compact in {_compact_token(p) for p in pool}


def is_material_diff(diff_or_classification: Mapping[str, Any] | str) -> bool:
    """Return True when a classification or collector.diff/v1 object represents material content."""
    classification = (
        diff_or_classification.get("classification")
        if isinstance(diff_or_classification, Mapping)
        else diff_or_classification
    )
    if classification not in DIFF_CLASSIFICATIONS:
        raise DiffError(f"Unsupported diff classification: {classification!r}")
    return classification in {"initial", "material"}


def _validate_str_list(values: Any, field_name: str) -> None:
    if not isinstance(values, list) or not all(isinstance(v, str) and 1 <= len(v) <= 200 for v in values):
        raise DiffError(f"{field_name} must be a list of non-empty strings (<=200 chars)")


def validate_diff(diff: dict[str, Any]) -> dict[str, Any]:
    """Validate a collector.diff/v1 dictionary against every contract invariant."""
    required = {
        "schema",
        "previous_receipt_id",
        "receipt_id",
        "previous_upstream_version",
        "upstream_version",
        "classification",
        "reasons",
        "changed_fields",
        "changed_sections",
        "added_comments_count",
        "attachments_delta",
    }
    if not isinstance(diff, dict) or set(diff.keys()) != required:
        raise DiffError(
            f"Diff keys mismatch: {sorted(diff.keys()) if isinstance(diff, dict) else type(diff).__name__}"
        )
    if diff["schema"] != DIFF_SCHEMA:
        raise DiffError(f"Unsupported diff schema: {diff['schema']!r}")
    prev_id = diff["previous_receipt_id"]
    if prev_id is not None and (not isinstance(prev_id, str) or not RECEIPT_ID_RE.fullmatch(prev_id)):
        raise DiffError(f"Invalid previous_receipt_id: {prev_id!r}")
    rcpt_id = diff["receipt_id"]
    if not isinstance(rcpt_id, str) or not RECEIPT_ID_RE.fullmatch(rcpt_id):
        raise DiffError(f"Invalid receipt_id: {rcpt_id!r}")
    for ver_key in ("previous_upstream_version", "upstream_version"):
        ver_val = diff[ver_key]
        if ver_val is not None and (not isinstance(ver_val, str) or len(ver_val) > 200):
            raise DiffError(f"Invalid {ver_key}: {ver_val!r}")
    if diff["classification"] not in DIFF_CLASSIFICATIONS:
        raise DiffError(f"Invalid diff classification: {diff['classification']!r}")
    if diff["classification"] == "initial" and prev_id is not None:
        raise DiffError("initial classification must have previous_receipt_id = null")

    _validate_str_list(diff["reasons"], "reasons")
    _validate_str_list(diff["changed_fields"], "changed_fields")
    _validate_str_list(diff["changed_sections"], "changed_sections")

    added_comments = diff["added_comments_count"]
    if type(added_comments) is not int or added_comments < 0:
        raise DiffError(f"Invalid added_comments_count: {added_comments!r}")

    att_delta = diff["attachments_delta"]
    if not isinstance(att_delta, dict) or set(att_delta.keys()) != {"added", "removed", "modified"}:
        raise DiffError("attachments_delta must have exact keys {'added', 'removed', 'modified'}")
    for key in ("added", "removed", "modified"):
        _validate_str_list(att_delta[key], f"attachments_delta.{key}")

    return diff


# --- Markdown and Confluence Storage-XHTML Normalization ---

_HEADING_RE = re.compile(r"^(#{1,6})\s+(.+?)\s*$")
_VOLATILE_MD_LINE_RE = re.compile(r"^-\s+(?:Version|Updated):\s+.+$")
_CREATED_UPDATED_LINE_RE = re.compile(r"^(-\s+Created:\s+[^|]+?)\s*\|\s*Updated:\s+.+$")
_COLLECTOR_HEADER_MARKER_RE = re.compile(r"^-\s+(?:Page ID|URL):\s+.+$")


def _slugify_heading(text: str, *, fallback: str = "section") -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", text.strip().lower()).strip("-")
    return slug[:120] or fallback


def _has_collector_header_block(lines: list[str]) -> bool:
    for raw in lines:
        stripped = raw.strip()
        if not stripped:
            continue
        if not stripped.startswith("- "):
            return False
        if _COLLECTOR_HEADER_MARKER_RE.match(stripped):
            return True
    return False


def _normalize_md_line(line: str, *, in_header_block: bool) -> str | None:
    trimmed = line.rstrip()
    if in_header_block:
        if _VOLATILE_MD_LINE_RE.match(trimmed):
            return None
        m = _CREATED_UPDATED_LINE_RE.match(trimmed)
        if m:
            return m.group(1).rstrip()
    return trimmed


def _normalize_body_lines(lines: list[str], *, strip_volatile_header: bool) -> str:
    out: list[str] = []
    in_header = strip_volatile_header and _has_collector_header_block(lines)
    prev_blank = True
    for raw in lines:
        if in_header and raw.strip() and not raw.lstrip().startswith("- "):
            in_header = False
        norm = _normalize_md_line(raw, in_header_block=in_header)
        if norm is None:
            continue
        if not norm.strip():
            if not prev_blank:
                out.append("")
                prev_blank = True
            continue
        out.append(norm)
        prev_blank = False
    while out and out[-1] == "":
        out.pop()
    return "\n".join(out)


def normalize_markdown_sections(markdown_text: str) -> list[tuple[str, str]]:
    """Parse Markdown into deterministic (section_slug, sha256) pairs ignoring volatile header noise."""
    normalized_newlines = markdown_text.replace("\r\n", "\n").replace("\r", "\n")
    raw_sections: list[tuple[int, str, list[str]]] = []
    current_level = 0
    current_title = "body"
    current_lines: list[str] = []

    for line in normalized_newlines.split("\n"):
        m = _HEADING_RE.match(line.rstrip())
        if m:
            if current_level > 0 or any(s.strip() for s in current_lines):
                raw_sections.append((current_level, current_title, current_lines))
            current_level = len(m.group(1))
            current_title = " ".join(m.group(2).strip().split())
            current_lines = []
        else:
            current_lines.append(line)

    if current_level > 0 or any(s.strip() for s in current_lines):
        raw_sections.append((current_level, current_title, current_lines))

    if not raw_sections:
        return [("body", sha256_hex(b""))]

    slug_counts: dict[str, int] = {}
    results: list[tuple[str, str]] = []
    for idx, (level, title, lines) in enumerate(raw_sections):
        base_slug = "body" if level == 0 else _slugify_heading(title)
        count = slug_counts.get(base_slug, 0) + 1
        slug_counts[base_slug] = count
        slug = base_slug if count == 1 else f"{base_slug}-{count}"
        norm_body = _normalize_body_lines(lines, strip_volatile_header=(idx == 0 and level <= 1))
        digest_input = f"h{level}:{title}\n{norm_body}".encode()
        results.append((slug, sha256_hex(digest_input)))
    return results


class _StorageXHTMLNormalizer(HTMLParser):
    VOLATILE_ATTRS = frozenset(
        {
            "ac:macro-id",
            "ac:local-id",
            "local-id",
            "ri:version-at-save",
            "data-macro-id",
            "data-local-id",
        }
    )
    HEADING_TAGS = frozenset({"h1", "h2", "h3", "h4", "h5", "h6"})
    PRE_TAGS = frozenset({"pre", "code", "ac:plain-text-body"})
    INLINE_TAGS = frozenset(
        {"a", "strong", "b", "em", "i", "u", "s", "span", "code", "sub", "sup", "ri:page", "ri:user"}
    )
    BLOCK_TAGS = frozenset(
        {
            "p",
            "div",
            "li",
            "ul",
            "ol",
            "tr",
            "td",
            "th",
            "blockquote",
            "h1",
            "h2",
            "h3",
            "h4",
            "h5",
            "h6",
            "ac:rich-text-body",
            "ac:structured-macro",
            "ac:parameter",
        }
    )

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._tokens: list[str] = []
        self._sections: list[tuple[str, list[str]]] = []
        self._current_heading_slug: str = "body"
        self._current_section_tokens: list[str] = []
        self._in_heading: str | None = None
        self._heading_text_parts: list[str] = []
        self._pre_depth: int = 0
        self._last_was_inline: bool = False

    def _emit(self, tok: str) -> None:
        self._tokens.append(tok)
        self._current_section_tokens.append(tok)

    def _rstrip_last_text(self) -> None:
        if self._tokens and not self._tokens[-1].startswith("<"):
            trimmed = self._tokens[-1].rstrip(" ")
            self._tokens[-1] = trimmed
            if self._current_section_tokens and not self._current_section_tokens[-1].startswith("<"):
                self._current_section_tokens[-1] = trimmed

    def _format_clean_attrs(self, attrs: list[tuple[str, str | None]]) -> str:
        clean_attrs: list[str] = []
        for k, v in sorted(attrs, key=lambda item: item[0].lower()):
            k_low = k.lower()
            if k_low in self.VOLATILE_ATTRS:
                continue
            val = " ".join((v or "").split())
            clean_attrs.append(f'{k_low}="{val}"')
        return (" " + " ".join(clean_attrs)) if clean_attrs else ""

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        lower = tag.lower()
        if lower in self.HEADING_TAGS:
            if self._current_section_tokens:
                self._sections.append((self._current_heading_slug, self._current_section_tokens))
            self._current_section_tokens = []
            self._in_heading = lower
            self._heading_text_parts = []
        if lower in self.PRE_TAGS:
            self._pre_depth += 1
        self._emit(f"<{lower}{self._format_clean_attrs(attrs)}>")
        self._last_was_inline = lower in self.INLINE_TAGS

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        lower = tag.lower()
        self._emit(f"<{lower}{self._format_clean_attrs(attrs)}/>")
        self._last_was_inline = lower in self.INLINE_TAGS

    def handle_endtag(self, tag: str) -> None:
        lower = tag.lower()
        if self._pre_depth == 0 and lower in self.BLOCK_TAGS:
            self._rstrip_last_text()
        if lower in self.PRE_TAGS and self._pre_depth > 0:
            self._pre_depth -= 1
        self._emit(f"</{lower}>")
        if self._in_heading == lower:
            heading_title = " ".join("".join(self._heading_text_parts).split())
            self._current_heading_slug = _slugify_heading(heading_title)
            self._in_heading = None
            self._heading_text_parts = []
        self._last_was_inline = lower in self.INLINE_TAGS

    def handle_data(self, data: str) -> None:
        if self._pre_depth > 0:
            if data:
                self._emit(data.replace("\r\n", "\n").replace("\r", "\n"))
            return
        collapsed = " ".join(data.split())
        if not collapsed:
            if data and self._last_was_inline:
                self._emit(" ")
            return
        if self._in_heading is not None:
            self._heading_text_parts.append(collapsed)
        prefix = " " if (data[0].isspace() and self._last_was_inline) else ""
        suffix = " " if data[-1].isspace() else ""
        self._emit(f"{prefix}{collapsed}{suffix}")
        self._last_was_inline = True

    def unknown_decl(self, data: str) -> None:
        norm = data.replace("\r\n", "\n").replace("\r", "\n")
        self._emit(f"<![{norm}]>")

    def finish(self) -> tuple[str, list[tuple[str, str]]]:
        if self._current_section_tokens:
            self._sections.append((self._current_heading_slug, self._current_section_tokens))
        canonical = "".join(self._tokens)
        slug_counts: dict[str, int] = {}
        sec_digests: list[tuple[str, str]] = []
        for base_slug, toks in self._sections:
            count = slug_counts.get(base_slug, 0) + 1
            slug_counts[base_slug] = count
            slug = base_slug if count == 1 else f"{base_slug}-{count}"
            sec_digests.append((slug, sha256_hex("".join(toks).encode("utf-8"))))
        return canonical, sec_digests


def normalize_storage_xhtml(xhtml_text: str) -> tuple[str, list[tuple[str, str]]]:
    """Canonicalize Confluence storage XHTML, stripping volatile macro UUIDs and attribute ordering."""
    parser = _StorageXHTMLNormalizer()
    parser.feed(xhtml_text)
    parser.close()
    return parser.finish()


# --- Source-Aware Receipt Diffing ---


def _effective_connector(receipt: Mapping[str, Any]) -> str:
    """Connector whose diff rules apply: federated receipts diff like their original connector."""
    federation = receipt.get("federation")
    if isinstance(federation, Mapping) and federation.get("origin_connector"):
        return str(federation["origin_connector"])
    return str(receipt["origin"]["connector"])


def _origin_identity_tuple(origin: Mapping[str, Any]) -> tuple[str, str, str, str]:
    return (
        str(origin.get("connector") or ""),
        str(origin.get("system") or ""),
        str(origin.get("instance") or ""),
        str(origin.get("upstream_id") or ""),
    )


def _find_rendition(receipt: Mapping[str, Any], role: str) -> dict[str, Any] | None:
    for item in receipt.get("renditions") or []:
        if isinstance(item, dict) and item.get("role") == role:
            return item
    return None


def _read_text_safe(reader: BlobReader | None, ref: dict[str, Any] | None) -> str | None:
    if reader is None or ref is None:
        return None
    return reader(ref).decode("utf-8", errors="replace")


def _read_json_safe(reader: BlobReader | None, ref: dict[str, Any] | None) -> dict[str, Any] | None:
    text = _read_text_safe(reader, ref)
    if text is None:
        return None
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return None
    return parsed if isinstance(parsed, dict) else None


def _diff_section_lists(
    prev_sections: list[tuple[str, str]],
    curr_sections: list[tuple[str, str]],
) -> list[str]:
    prev_map = dict(prev_sections)
    curr_map = dict(curr_sections)
    changed: list[str] = []
    seen: set[str] = set()
    for slug, digest in curr_sections:
        if prev_map.get(slug) != digest and slug not in seen:
            seen.add(slug)
            changed.append(slug)
    for slug, _ in prev_sections:
        if slug not in curr_map and slug not in seen:
            seen.add(slug)
            changed.append(slug)
    # Detect section reordering across common slugs
    prev_common = [s for s, _ in prev_sections if s in curr_map]
    curr_common = [s for s, _ in curr_sections if s in prev_map]
    if prev_common != curr_common:
        for p_slug, c_slug in zip(prev_common, curr_common, strict=False):
            if p_slug != c_slug:
                for s in (p_slug, c_slug):
                    if s not in seen:
                        seen.add(s)
                        changed.append(s)
    return sorted(changed)


def _extract_named_items(val: Any) -> list[str]:
    if not isinstance(val, list):
        return []
    out: list[str] = []
    for item in val:
        if isinstance(item, dict):
            name = item.get("name") or item.get("value") or item.get("key") or item.get("id")
            if name:
                out.append(str(name))
        elif item is not None:
            out.append(str(item))
    return sorted(out)


def _extract_jira_links(links_raw: Any) -> list[str]:
    if not isinstance(links_raw, list):
        return []
    out: list[str] = []
    for link in links_raw:
        if not isinstance(link, dict):
            continue
        ltype = link.get("type") or {}
        if "outwardIssue" in link and isinstance(link["outwardIssue"], dict):
            rel = str(ltype.get("outward") or "outward")
            key = str(link["outwardIssue"].get("key") or "")
            out.append(f"{rel}:{key}")
        elif "inwardIssue" in link and isinstance(link["inwardIssue"], dict):
            rel = str(ltype.get("inward") or "inward")
            key = str(link["inwardIssue"].get("key") or "")
            out.append(f"{rel}:{key}")
    return sorted(out)


def _empty_attachments_delta() -> dict[str, list[str]]:
    return {"added": [], "removed": [], "modified": []}


def _normalize_multiline_text(text: str) -> str:
    return "\n".join(line.rstrip() for line in text.replace("\r\n", "\n").split("\n"))


def _field_delta(prev_map: Mapping[str, Any], curr_map: Mapping[str, Any]) -> tuple[dict[str, list[str]], bool]:
    """Return the added/removed/modified key lists of two keyed maps and whether any of them is non-empty."""
    delta = {
        "added": sorted(k for k in curr_map if k not in prev_map),
        "removed": sorted(k for k in prev_map if k not in curr_map),
        "modified": sorted(k for k in (set(curr_map) & set(prev_map)) if prev_map[k] != curr_map[k]),
    }
    return delta, any(delta.values())


def _named_or_str(value: Any) -> str | None:
    if value is None:
        return None
    return str(value.get("name")) if isinstance(value, dict) else str(value)


def _build_jira_field_id_map(raw_issue: Any) -> dict[str, str]:
    if not isinstance(raw_issue, dict):
        return {}
    field_id_map: dict[str, str] = {}
    names_obj = raw_issue.get("names")
    if isinstance(names_obj, dict):
        for fid, fname in names_obj.items():
            field_id_map[_canonical_field_token(str(fid))] = _canonical_field_token(str(fname))
    for hist in (raw_issue.get("changelog") or {}).get("histories") or []:
        if not isinstance(hist, dict):
            continue
        for item in hist.get("items") or []:
            if isinstance(item, dict) and item.get("field") and item.get("fieldId"):
                fid_tok = _canonical_field_token(str(item["fieldId"]))
                fname_tok = _canonical_field_token(str(item["field"]))
                if fid_tok and fname_tok:
                    field_id_map[fid_tok] = fname_tok
    return field_id_map


def _extract_jira_comments(norm: Mapping[str, Any], fields: Mapping[str, Any]) -> dict[str, tuple[str, str]]:
    """Map comment id to (author, whitespace-collapsed body), from the normalized ticket else raw fields."""
    raw_comments = norm.get("comments")
    from_norm = isinstance(raw_comments, list)
    comments = raw_comments if from_norm else (fields.get("comment") or {}).get("comments")
    if not isinstance(comments, list):
        return {}
    out: dict[str, tuple[str, str]] = {}
    for idx, c in enumerate(comments, start=1):
        if not isinstance(c, dict):
            continue
        cid = str(c.get("id") or f"idx-{idx}:{c.get('created', '')}")
        if from_norm:
            out[cid] = (str(c.get("author") or ""), " ".join(str(c.get("body_text") or "").split()))
        else:
            out[cid] = (user_display_name(c.get("author")), " ".join(adf_to_text(c.get("body")).split()))
    return out


def _extract_jira_changelog(raw_issue: Any) -> list[tuple[str, list[tuple[str, str]]]]:
    if not isinstance(raw_issue, dict):
        return []
    histories = (raw_issue.get("changelog") or {}).get("histories") or []
    if not isinstance(histories, list):
        return []
    out: list[tuple[str, list[tuple[str, str]]]] = []
    for idx, hist in enumerate(histories, start=1):
        if not isinstance(hist, dict):
            continue
        hid = str(hist.get("id") or f"h-{idx}:{hist.get('created', '')}")
        items = [
            (_canonical_field_token(str(it.get("fieldId") or "")), _canonical_field_token(str(it.get("field") or "")))
            for it in (hist.get("items") or [])
            if isinstance(it, dict)
        ]
        out.append((hid, items))
    return out


def _extract_jira_source_attachments(fields: Mapping[str, Any]) -> dict[str, tuple[str, str, str]]:
    raw_atts = fields.get("attachment")
    if not isinstance(raw_atts, list):
        return {}
    out: dict[str, tuple[str, str, str]] = {}
    for idx, att in enumerate(raw_atts, start=1):
        if isinstance(att, dict):
            aid = str(att.get("id") or att.get("filename") or f"att-{idx}")
            out[aid] = (
                str(att.get("filename") or aid),
                str(att.get("size") if att.get("size") is not None else ""),
                str(att.get("content") or ""),
            )
    return out


_HANDLED_JIRA_RAW_KEYS = frozenset(
    {
        "summary",
        "description",
        "status",
        "resolution",
        "priority",
        "issuetype",
        "issue_type",
        "assignee",
        "reporter",
        "parent",
        "project",
        "labels",
        "fixversions",
        "fix_versions",
        "components",
        "security",
        "issuelinks",
        "issue_links",
        "created",
        "updated",
        "comment",
        "attachment",
    }
)


def _extract_jira_snapshot(
    receipt: Mapping[str, Any],
    reader: BlobReader | None,
) -> dict[str, Any] | None:
    norm_json = _read_json_safe(reader, _find_rendition(receipt, "normalized-ticket"))
    artifact = receipt["artifact"]
    raw_issue = _read_json_safe(reader, artifact) if artifact["mime"] == "application/json" else None
    if norm_json is None and raw_issue is None:
        return None

    raw_fields = raw_issue.get("fields") if isinstance(raw_issue, dict) else None
    fields = raw_fields if isinstance(raw_fields, dict) else {}
    norm = norm_json or {}

    resolution_val = norm.get("resolution")
    if resolution_val is None:
        resolution_val = _named_or_str(fields.get("resolution"))
    security_val = norm.get("security_level")
    if security_val is None:
        security_val = _named_or_str(fields.get("security"))

    description = _normalize_multiline_text(
        str(norm.get("description_text") or adf_to_text(fields.get("description"))).strip()
    )
    acceptance = _normalize_multiline_text(str(norm.get("acceptance_criteria_text") or "").strip())

    standard_fields: dict[str, Any] = {
        "summary": str(norm.get("summary") or fields.get("summary") or "").strip(),
        "description": description,
        "acceptance_criteria": acceptance,
        "status": str(norm.get("status") or (fields.get("status") or {}).get("name") or "").strip(),
        "resolution": str(resolution_val or "").strip(),
        "priority": str(norm.get("priority") or (fields.get("priority") or {}).get("name") or "").strip(),
        "type": str(norm.get("type") or (fields.get("issuetype") or {}).get("name") or "").strip(),
        "assignee": str(norm.get("assignee") or user_display_name(fields.get("assignee")) or "-").strip(),
        "reporter": str(norm.get("reporter") or user_display_name(fields.get("reporter")) or "-").strip(),
        "parent": str(norm.get("parent") or (fields.get("parent") or {}).get("key") or "").strip(),
        "labels": sorted(str(x) for x in (norm.get("labels") or fields.get("labels") or [])),
        "fix_versions": _extract_named_items(norm.get("fix_versions") or fields.get("fixVersions")),
        "components": _extract_named_items(norm.get("components") or fields.get("components")),
        "security": str(security_val or "").strip(),
        "issuelinks": _extract_jira_links(fields.get("issuelinks")),
        "updated": str(norm.get("updated") or fields.get("updated") or "").strip(),
        "export_generated": str(norm.get("export_generated") or "").strip(),
    }

    extra_fields = {
        k_tok: json.dumps(v, sort_keys=True, ensure_ascii=False)
        for k, v in fields.items()
        if (k_tok := _canonical_field_token(str(k))) and k_tok not in _HANDLED_JIRA_RAW_KEYS
    }
    custom_fields_norm = norm.get("custom_fields")
    if isinstance(custom_fields_norm, dict):
        for k, v in custom_fields_norm.items():
            k_tok = _canonical_field_token(str(k))
            if k_tok and k_tok != "acceptance_criteria":
                extra_fields[k_tok] = json.dumps(v, sort_keys=True, ensure_ascii=False)

    prose_parts = ["## Description", "", description or "_(none)_"]
    if acceptance:
        prose_parts.extend(["", "## Acceptance Criteria", "", acceptance])

    return {
        "standard": standard_fields,
        "extra": extra_fields,
        "field_id_map": _build_jira_field_id_map(raw_issue),
        "comments": _extract_jira_comments(norm, fields),
        "source_attachments": _extract_jira_source_attachments(fields),
        "changelog": _extract_jira_changelog(raw_issue),
        "prose_sections": normalize_markdown_sections("\n".join(prose_parts)),
    }


def _diff_jira_snapshots(
    prev_snap: dict[str, Any],
    curr_snap: dict[str, Any],
    policy: DiffPolicy,
) -> dict[str, Any]:
    field_id_map = {**prev_snap["field_id_map"], **curr_snap["field_id_map"]}
    changed_fields: set[str] = set()
    material_fields: set[str] = set()
    changelog_attachment_changed = False

    def _record_jira_field(raw_key: str, human_name: str | None = None) -> None:
        raw_tok = _canonical_field_token(raw_key)
        human_tok = _canonical_field_token(human_name) if human_name else field_id_map.get(raw_tok, "")
        if raw_tok.startswith("customfield_") and human_tok and not policy.is_trivial_field("jira", raw_tok):
            chosen = human_tok
        else:
            chosen = human_tok if (human_tok and policy.is_trivial_field("jira", human_tok)) else (raw_tok or human_tok)
        if not chosen:
            return
        changed_fields.add(chosen)
        is_protected = _is_protected_field(raw_tok) or (bool(human_tok) and _is_protected_field(human_tok))
        is_triv = not is_protected and (
            policy.is_trivial_field("jira", raw_tok)
            or (bool(human_tok) and policy.is_trivial_field("jira", human_tok))
        )
        if not is_triv:
            material_fields.add(chosen)

    for key, curr_val in curr_snap["standard"].items():
        if prev_snap["standard"].get(key) != curr_val:
            _record_jira_field(key)

    for key in set(prev_snap["extra"]) | set(curr_snap["extra"]):
        if prev_snap["extra"].get(key) != curr_snap["extra"].get(key):
            _record_jira_field(key, field_id_map.get(key))

    prev_hist_ids = {hid for hid, _ in prev_snap["changelog"]}
    for hid, items in curr_snap["changelog"]:
        if hid not in prev_hist_ids:
            for f_id, f_name in items:
                if "comment" in (f_id, f_name):
                    continue
                if "attachment" in (f_id, f_name):
                    changelog_attachment_changed = True
                    continue
                _record_jira_field(f_id or f_name, f_name or None)

    source_att_delta, source_att_delta_changed = _field_delta(
        prev_snap["source_attachments"], curr_snap["source_attachments"]
    )
    source_att_changed = changelog_attachment_changed or source_att_delta_changed
    if source_att_changed:
        changed_fields.add("attachments")
        material_fields.add("attachments")

    comment_delta, comments_changed = _field_delta(prev_snap["comments"], curr_snap["comments"])
    if comments_changed:
        changed_fields.add("comments")
        material_fields.add("comments")

    changed_sections = _diff_section_lists(prev_snap["prose_sections"], curr_snap["prose_sections"])
    if comments_changed and "comments" not in changed_sections:
        changed_sections = sorted([*changed_sections, "comments"])

    return {
        "changed_fields": changed_fields,
        "material_fields": material_fields,
        "changed_sections": changed_sections,
        "added_comments_count": len(comment_delta["added"]),
        "comments_changed": comments_changed,
        "source_attachments_delta": source_att_delta,
        "source_attachments_changed": source_att_changed,
    }


@dataclass
class _DiffState:
    changed_fields: set[str] = field(default_factory=set)
    material_fields: set[str] = field(default_factory=set)
    changed_sections: set[str] = field(default_factory=set)
    material_reasons: set[str] = field(default_factory=set)
    trivial_reasons: set[str] = field(default_factory=set)
    added_comments_count: int = 0
    attachments_delta: dict[str, list[str]] = field(default_factory=_empty_attachments_delta)
    has_manifest_attachments: bool = False
    manifest_att_changed: bool = False

    def record_field(self, connector: str, name: str, policy: DiffPolicy) -> str | None:
        tok = _canonical_field_token(name)
        self.changed_fields.add(tok)
        if not policy.is_trivial_field(connector, tok):
            self.material_fields.add(tok)
            return tok
        return None

    def mark_material_field(self, field_name: str, reason: str) -> None:
        self.changed_fields.add(field_name)
        self.material_fields.add(field_name)
        self.material_reasons.add(reason)

    def mark_binary_artifact_changed(self) -> None:
        self.mark_material_field("artifact", "binary_artifact_changed")

    def record_prose_change(self, sections: Iterable[str] = ()) -> None:
        sec_list = list(sections)
        self.changed_sections.update(sec_list or ["body"])
        self.mark_material_field("body", "prose_changed")

    def record_markdown_diff(self, prev_text: str, curr_text: str, policy: DiffPolicy) -> None:
        sec_diff = _diff_section_lists(
            normalize_markdown_sections(prev_text),
            normalize_markdown_sections(curr_text),
        )
        if sec_diff or not policy.ignore_whitespace_and_macro_noise:
            self.record_prose_change(sec_diff)
        else:
            self.trivial_reasons.add("whitespace_or_macro_noise")

    def apply_source_attachments(self, delta: dict[str, list[str]], *, changed: bool) -> None:
        if changed:
            self.material_reasons.add("attachments_changed")
            if not self.has_manifest_attachments:
                self.attachments_delta = delta


def _servicenow_children(receipt: Mapping[str, Any], reader: BlobReader | None) -> dict[str, Any]:
    record = _read_json_safe(reader, _find_rendition(receipt, "structured-record"))
    children = (record or {}).get("children")
    return children if isinstance(children, dict) else {}


def _keyed_rows(rows: Any) -> dict[str, tuple[Any, ...]]:
    if not isinstance(rows, list):
        return {}
    return {
        str(r.get("sys_id")): tuple(sorted((k, str(v)) for k, v in r.items() if k != "sys_id"))
        for r in rows
        if isinstance(r, dict)
    }


def _apply_servicenow_diff(
    previous_receipt: Mapping[str, Any],
    current_receipt: Mapping[str, Any],
    reader: BlobReader | None,
    policy: DiffPolicy,
    state: _DiffState,
) -> None:
    """Diff raw record fields and child records (journals, approvals) of a ServiceNow receipt."""
    prev_row = _read_json_safe(reader, previous_receipt["artifact"])
    curr_row = _read_json_safe(reader, current_receipt["artifact"])
    if prev_row is None or curr_row is None:
        state.mark_binary_artifact_changed()
        return

    row_material: set[str] = set()
    for key in sorted(set(prev_row) | set(curr_row)):
        if prev_row.get(key) != curr_row.get(key):
            if mat := state.record_field("servicenow", key, policy):
                row_material.add(mat)

    prev_kids = _servicenow_children(previous_receipt, reader)
    curr_kids = _servicenow_children(current_receipt, reader)
    j_delta, j_changed = _field_delta(_keyed_rows(prev_kids.get("journals")), _keyed_rows(curr_kids.get("journals")))
    state.added_comments_count = len(j_delta["added"])
    if j_changed:
        state.mark_material_field("comments", "comments_changed")
    if _keyed_rows(prev_kids.get("approvals")) != _keyed_rows(curr_kids.get("approvals")):
        state.mark_material_field("approvals", "approvals_changed")
    if row_material - {"comments", "approvals"}:
        state.material_reasons.add("fields_changed")


def _extract_confluence_labels(page: Mapping[str, Any]) -> list[str]:
    labels: list[str] = []
    meta_labels = ((page.get("metadata") or {}).get("labels") or {}).get("results")
    if isinstance(meta_labels, list):
        labels.extend(str(item["name"]) for item in meta_labels if isinstance(item, dict) and item.get("name"))
    top_labels = page.get("labels")
    if isinstance(top_labels, list):
        for item in top_labels:
            if isinstance(item, dict) and item.get("name"):
                labels.append(str(item["name"]))
            elif isinstance(item, str):
                labels.append(item)
    return sorted(dict.fromkeys(labels))


def _read_confluence_xhtml(receipt: Mapping[str, Any], page: Mapping[str, Any], reader: BlobReader | None) -> str:
    xhtml = _read_text_safe(reader, _find_rendition(receipt, "storage-xhtml"))
    if xhtml is not None:
        return xhtml
    return str(((page.get("body") or {}).get("storage") or {}).get("value") or "")


def _apply_confluence_diff(
    previous_receipt: Mapping[str, Any],
    current_receipt: Mapping[str, Any],
    reader: BlobReader | None,
    policy: DiffPolicy,
    state: _DiffState,
) -> None:
    prev_page = _read_json_safe(reader, previous_receipt["artifact"])
    curr_page = _read_json_safe(reader, current_receipt["artifact"])
    if prev_page is None or curr_page is None:
        state.mark_binary_artifact_changed()
        return

    conf_material: set[str] = set()

    def _add(name: str) -> None:
        if mat := state.record_field("confluence", name, policy):
            conf_material.add(mat)

    if str(prev_page.get("title") or "").strip() != str(curr_page.get("title") or "").strip():
        _add("title")
    if str((prev_page.get("space") or {}).get("key") or "") != str((curr_page.get("space") or {}).get("key") or ""):
        _add("space_key")
    if _extract_confluence_labels(prev_page) != _extract_confluence_labels(curr_page):
        _add("labels")

    prev_anc = [str(a.get("id")) for a in (prev_page.get("ancestors") or []) if isinstance(a, dict) and a.get("id")]
    curr_anc = [str(a.get("id")) for a in (curr_page.get("ancestors") or []) if isinstance(a, dict) and a.get("id")]
    if prev_anc != curr_anc:
        _add("parent")

    prev_ver, curr_ver = prev_page.get("version") or {}, curr_page.get("version") or {}
    if isinstance(prev_ver, dict) and isinstance(curr_ver, dict):
        if str(prev_ver.get("number") or "") != str(curr_ver.get("number") or ""):
            _add("version")
        if str(prev_ver.get("when") or prev_ver.get("createdAt") or "") != str(
            curr_ver.get("when") or curr_ver.get("createdAt") or ""
        ):
            _add("updated")
        if str(prev_ver.get("message") or "") != str(curr_ver.get("message") or ""):
            _add("version_message")
        if bool(curr_ver.get("minorEdit", False)):
            if policy.confluence_minor_edit_trivial:
                _add("minor_edit")
                state.trivial_reasons.add("minor_edit")
            else:
                state.changed_fields.add("minor_edit")
                state.material_fields.add("minor_edit")
                conf_material.add("minor_edit")

    prev_xhtml = _read_confluence_xhtml(previous_receipt, prev_page, reader)
    curr_xhtml = _read_confluence_xhtml(current_receipt, curr_page, reader)
    if prev_xhtml or curr_xhtml:
        norm_prev, sec_prev = normalize_storage_xhtml(prev_xhtml)
        norm_curr, sec_curr = normalize_storage_xhtml(curr_xhtml)
        if (not policy.ignore_whitespace_and_macro_noise and prev_xhtml != curr_xhtml) or norm_prev != norm_curr:
            state.changed_sections.update(_diff_section_lists(sec_prev, sec_curr) or ["body"])
            state.material_reasons.add("prose_changed")
        elif prev_xhtml != curr_xhtml:
            state.trivial_reasons.add("whitespace_or_macro_noise")
    else:
        prev_md = _read_text_safe(reader, _find_rendition(previous_receipt, "markdown")) or ""
        curr_md = _read_text_safe(reader, _find_rendition(current_receipt, "markdown")) or ""
        sec_diff = _diff_section_lists(normalize_markdown_sections(prev_md), normalize_markdown_sections(curr_md))
        if sec_diff:
            state.changed_sections.update(sec_diff)
            state.material_reasons.add("prose_changed")

    if conf_material:
        state.material_reasons.add("fields_changed")


def _extract_email_att_map(msg_obj: Mapping[str, Any]) -> dict[str, tuple[str, str]]:
    out_att: dict[str, tuple[str, str]] = {}
    for idx, item in enumerate(msg_obj.get("attachments") or [], start=1):
        if isinstance(item, dict):
            aid = str(item.get("att") or item.get("name") or f"att-{idx}")
            out_att[aid] = (str(item.get("name") or aid), str(item.get("mime") or ""))
        else:
            aid = str(item)
            out_att[aid] = (aid, "")
    return out_att


def _normalized_email_body(msg_obj: Mapping[str, Any]) -> str:
    raw = str(msg_obj.get("body") or "").strip() or html_to_text(str(msg_obj.get("html") or "")).strip()
    return _normalize_multiline_text(raw).strip()


def _apply_email_diff(
    previous_receipt: Mapping[str, Any],
    current_receipt: Mapping[str, Any],
    reader: BlobReader | None,
    policy: DiffPolicy,
    state: _DiffState,
) -> None:
    connector = _effective_connector(current_receipt)
    prev_json = (
        _read_json_safe(reader, previous_receipt["artifact"])
        if previous_receipt["artifact"]["mime"] == "application/json"
        else None
    )
    curr_json = (
        _read_json_safe(reader, current_receipt["artifact"])
        if current_receipt["artifact"]["mime"] == "application/json"
        else None
    )
    email_material: set[str] = set()
    email_sections: list[str] = []

    def _add(name: str) -> None:
        if mat := state.record_field(connector, name, policy):
            email_material.add(mat)

    if prev_json is not None and curr_json is not None:
        for header_key in ("subject", "from", "to", "cc", "date", "thread"):
            if str(prev_json.get(header_key) or "").strip() != str(curr_json.get(header_key) or "").strip():
                _add(header_key)
        if _normalized_email_body(prev_json) != _normalized_email_body(curr_json):
            _add("body")
            email_sections.append("body")

        att_delta, att_changed = _field_delta(_extract_email_att_map(prev_json), _extract_email_att_map(curr_json))
        if att_changed:
            _add("attachments")
            state.apply_source_attachments(att_delta, changed=True)

        skip_keys = {"id", "subject", "from", "to", "cc", "date", "thread", "body", "html", "attachments"}
        for key in (set(prev_json) | set(curr_json)) - skip_keys:
            if json.dumps(prev_json.get(key), sort_keys=True) != json.dumps(curr_json.get(key), sort_keys=True):
                _add(key)
    else:
        prev_md = _read_text_safe(reader, _find_rendition(previous_receipt, "markdown"))
        curr_md = _read_text_safe(reader, _find_rendition(current_receipt, "markdown"))
        if prev_md is None or curr_md is None:
            if previous_receipt["artifact"]["sha256"] != current_receipt["artifact"]["sha256"]:
                state.mark_binary_artifact_changed()
            return
        if str((previous_receipt.get("metadata") or {}).get("subject") or "") != str(
            (current_receipt.get("metadata") or {}).get("subject") or ""
        ):
            _add("subject")
        sec_diff = _diff_section_lists(normalize_markdown_sections(prev_md), normalize_markdown_sections(curr_md))
        if sec_diff:
            _add("body")
            email_sections.extend(sec_diff)

    if email_sections:
        state.changed_sections.update(email_sections)
        state.material_reasons.add("prose_changed")
    if email_material - {"attachments"}:
        state.material_reasons.add("fields_changed")


def _apply_jira_diff(
    previous_receipt: Mapping[str, Any],
    current_receipt: Mapping[str, Any],
    reader: BlobReader | None,
    policy: DiffPolicy,
    state: _DiffState,
) -> None:
    prev_jira = _extract_jira_snapshot(previous_receipt, reader)
    curr_jira = _extract_jira_snapshot(current_receipt, reader)
    if prev_jira is None or curr_jira is None:
        state.mark_binary_artifact_changed()
        return
    j_diff = _diff_jira_snapshots(prev_jira, curr_jira, policy)
    state.changed_fields.update(j_diff["changed_fields"])
    state.material_fields.update(j_diff["material_fields"])
    state.changed_sections.update(j_diff["changed_sections"])
    state.added_comments_count = j_diff["added_comments_count"]
    state.apply_source_attachments(j_diff["source_attachments_delta"], changed=j_diff["source_attachments_changed"])
    if j_diff["comments_changed"]:
        state.material_reasons.add("comments_changed")
    if set(j_diff["changed_sections"]) - {"comments"}:
        state.material_reasons.add("prose_changed")
    if j_diff["material_fields"] - {"comments", "attachments"}:
        state.material_reasons.add("fields_changed")


def _apply_generic_diff(
    previous_receipt: Mapping[str, Any],
    current_receipt: Mapping[str, Any],
    reader: BlobReader | None,
    policy: DiffPolicy,
    state: _DiffState,
) -> None:
    prev_art = previous_receipt["artifact"]
    curr_art = current_receipt["artifact"]
    if prev_art["sha256"] != curr_art["sha256"]:
        if str(prev_art["mime"]).startswith("text/") and str(curr_art["mime"]).startswith("text/"):
            prev_text = _read_text_safe(reader, prev_art)
            curr_text = _read_text_safe(reader, curr_art)
            if prev_text is not None and curr_text is not None:
                state.record_markdown_diff(prev_text, curr_text, policy)
            else:
                state.mark_binary_artifact_changed()
        else:
            state.mark_binary_artifact_changed()
    elif previous_receipt["origin"]["upstream_version"] != current_receipt["origin"]["upstream_version"]:
        state.changed_fields.add("upstream_version")

    _diff_renditions(previous_receipt, current_receipt, reader, policy, state)


def _apply_gchat_diff(
    previous_receipt: Mapping[str, Any],
    current_receipt: Mapping[str, Any],
    reader: BlobReader | None,
    policy: DiffPolicy,
    state: _DiffState,
) -> None:
    """Chat transcripts are judged on their Markdown rendition: a new reply, edit, or deletion changes it."""
    if previous_receipt["origin"]["upstream_version"] != current_receipt["origin"]["upstream_version"]:
        state.changed_fields.add("upstream_version")
    _diff_renditions(previous_receipt, current_receipt, reader, policy, state)
    if previous_receipt["artifact"]["sha256"] != current_receipt["artifact"]["sha256"] and not state.changed_sections:
        state.mark_binary_artifact_changed()


def _diff_renditions(
    previous_receipt: Mapping[str, Any],
    current_receipt: Mapping[str, Any],
    reader: BlobReader | None,
    policy: DiffPolicy,
    state: _DiffState,
) -> None:
    prev_rends = {str(r["role"]): r for r in (previous_receipt.get("renditions") or [])}
    curr_rends = {str(r["role"]): r for r in (current_receipt.get("renditions") or [])}
    for role in sorted(set(prev_rends) | set(curr_rends)):
        pr, cr = prev_rends.get(role), curr_rends.get(role)
        if pr is None or cr is None:
            state.record_prose_change()
        elif pr["sha256"] != cr["sha256"]:
            p_txt = _read_text_safe(reader, pr)
            c_txt = _read_text_safe(reader, cr)
            if p_txt is not None and c_txt is not None and role in {"markdown", "plain-text"}:
                state.record_markdown_diff(p_txt, c_txt, policy)
            else:
                state.record_prose_change()


_CONNECTOR_DIFF_STRATEGIES = {
    "jira": _apply_jira_diff,
    "confluence": _apply_confluence_diff,
    "servicenow": _apply_servicenow_diff,
    "gmail": _apply_email_diff,
    "eml": _apply_email_diff,
    "gchat": _apply_gchat_diff,
}


def _normalized_handling_tuple(handling: Mapping[str, Any]) -> tuple[Any, ...]:
    return (
        bool(handling.get("cui")),
        tuple(sorted(dict.fromkeys(handling.get("markings") or []))),
        handling.get("detected_banner"),
        handling.get("source_scope"),
    )


def _compare_envelope_invariants(
    previous_receipt: Mapping[str, Any],
    current_receipt: Mapping[str, Any],
    state: _DiffState,
) -> None:
    if previous_receipt["origin"]["upstream_version"] != current_receipt["origin"]["upstream_version"]:
        state.trivial_reasons.add("upstream_version_bumped")
    if _normalized_handling_tuple(previous_receipt["handling"]) != _normalized_handling_tuple(
        current_receipt["handling"]
    ):
        state.mark_material_field("handling", "handling_changed")
    if previous_receipt["scan_completeness"] != current_receipt["scan_completeness"]:
        state.mark_material_field("scan_completeness", "completeness_changed")

    prev_att, curr_att = (
        {str(a["attachment_id"]): (a["sha256"], a["filename"]) for a in (receipt.get("attachments") or [])}
        for receipt in (previous_receipt, current_receipt)
    )
    state.has_manifest_attachments = bool(prev_att or curr_att)
    state.attachments_delta, state.manifest_att_changed = _field_delta(prev_att, curr_att)
    if state.manifest_att_changed:
        state.mark_material_field("attachments", "attachments_changed")


def _finalize_classification(
    previous_receipt: Mapping[str, Any],
    current_receipt: Mapping[str, Any],
    state: _DiffState,
) -> tuple[str, list[str]]:
    if (
        state.material_reasons
        or state.material_fields
        or state.changed_sections
        or state.added_comments_count > 0
        or state.manifest_att_changed
    ):
        if not state.material_reasons:
            state.material_reasons.add("fields_changed")
        return "material", sorted(state.material_reasons)

    raw_changed = (
        previous_receipt["origin"]["upstream_version"] != current_receipt["origin"]["upstream_version"]
        or previous_receipt["artifact"]["sha256"] != current_receipt["artifact"]["sha256"]
        or bool(state.changed_fields)
        or bool(state.trivial_reasons)
    )
    if not raw_changed:
        return "identical", ["unchanged"]

    if state.changed_fields and not (state.trivial_reasons - {"upstream_version_bumped"}):
        if state.changed_fields != {"upstream_version"}:
            state.trivial_reasons.add("trivial_fields_only")
    if not state.trivial_reasons:
        state.trivial_reasons.add("trivial_fields_only")
    return "trivial", sorted(state.trivial_reasons)


def _build_diff_envelope(
    *,
    previous_receipt_id: str | None,
    receipt_id: str,
    previous_upstream_version: str | None,
    upstream_version: str | None,
    classification: str,
    reasons: list[str],
    changed_fields: Iterable[str] = (),
    changed_sections: Iterable[str] = (),
    added_comments_count: int = 0,
    attachments_delta: dict[str, list[str]] | None = None,
) -> dict[str, Any]:
    return validate_diff(
        {
            "schema": DIFF_SCHEMA,
            "previous_receipt_id": previous_receipt_id,
            "receipt_id": receipt_id,
            "previous_upstream_version": previous_upstream_version,
            "upstream_version": upstream_version,
            "classification": classification,
            "reasons": reasons,
            "changed_fields": sorted(changed_fields),
            "changed_sections": sorted(changed_sections),
            "added_comments_count": added_comments_count,
            "attachments_delta": attachments_delta or _empty_attachments_delta(),
        }
    )


def classify_receipt_diff(
    previous_receipt: dict[str, Any] | None,
    current_receipt: dict[str, Any],
    *,
    bucket: CollectorBucket | None = None,
    blob_reader: BlobReader | None = None,
    policy: DiffPolicy | Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Classify the revision transition between two collector.receipt/v1 records."""
    resolved_policy = DiffPolicy.from_mapping(policy)
    reader = blob_reader or (bucket.read_blob if bucket is not None else None)
    curr_id = str(current_receipt["receipt_id"])
    curr_ver = current_receipt["origin"]["upstream_version"]

    if previous_receipt is None:
        return _build_diff_envelope(
            previous_receipt_id=None,
            receipt_id=curr_id,
            previous_upstream_version=None,
            upstream_version=curr_ver,
            classification="initial",
            reasons=["initial_observation"],
        )

    if _origin_identity_tuple(previous_receipt["origin"]) != _origin_identity_tuple(current_receipt["origin"]):
        raise DiffError("Cannot diff receipts with different upstream origin identities")

    prev_id = str(previous_receipt["receipt_id"])
    prev_ver = previous_receipt["origin"]["upstream_version"]
    if prev_id == curr_id:
        return _build_diff_envelope(
            previous_receipt_id=prev_id,
            receipt_id=curr_id,
            previous_upstream_version=prev_ver,
            upstream_version=curr_ver,
            classification="identical",
            reasons=["unchanged"],
        )

    state = _DiffState()
    _compare_envelope_invariants(previous_receipt, current_receipt, state)

    connector = _effective_connector(current_receipt)
    has_normalized_ticket = (
        _find_rendition(previous_receipt, "normalized-ticket") is not None
        or _find_rendition(current_receipt, "normalized-ticket") is not None
    )
    strategy = (
        _apply_jira_diff
        if has_normalized_ticket
        else _CONNECTOR_DIFF_STRATEGIES.get(connector, _apply_generic_diff)
    )
    strategy(previous_receipt, current_receipt, reader, resolved_policy, state)

    classification, reasons = _finalize_classification(previous_receipt, current_receipt, state)
    return _build_diff_envelope(
        previous_receipt_id=prev_id,
        receipt_id=curr_id,
        previous_upstream_version=prev_ver,
        upstream_version=curr_ver,
        classification=classification,
        reasons=reasons,
        changed_fields=state.changed_fields,
        changed_sections=state.changed_sections,
        added_comments_count=state.added_comments_count,
        attachments_delta=state.attachments_delta,
    )
