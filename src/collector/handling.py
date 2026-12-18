"""CUI banner detection, safe filename normalization, MIME guessing, and HTML text extraction."""

from __future__ import annotations

import hashlib
import mimetypes
import re
from collections.abc import Mapping
from dataclasses import dataclass
from html.parser import HTMLParser
from pathlib import Path
from typing import Any, NamedTuple

from collector.constants import SAFE_NAME_RE, SOURCE_SCOPE_RANK, SOURCE_SCOPES

CUI_BANNER_RE = re.compile(
    r"(?im)^\s*(?:banner|marking|classification)?\s*[:=-]?\s*"
    r"(CUI(?://[A-Z0-9][A-Z0-9/_ -]*)?|CONTROLLED UNCLASSIFIED INFORMATION)\b[^\r\n]{0,160}"
)
CUI_TOKEN_RE = re.compile(r"\bCUI//[A-Z0-9][A-Z0-9/_-]*\b")

EXTRA_MIME_TYPES: dict[str, str] = {
    ".md": "text/markdown",
    ".markdown": "text/markdown",
    ".eml": "message/rfc822",
    ".jsonl": "application/x-ndjson",
    ".xhtml": "application/xhtml+xml",
    ".odt": "application/vnd.oasis.opendocument.text",
    ".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    ".pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
}


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def guess_mime(filename: str, fallback: str = "application/octet-stream") -> str:
    ext = Path(filename).suffix.lower()
    if ext in EXTRA_MIME_TYPES:
        return EXTRA_MIME_TYPES[ext]
    guessed, _ = mimetypes.guess_type(filename)
    return guessed or fallback


def sanitize_filename(raw_name: str, *, fallback: str = "artifact.bin") -> str:
    """Produce a safe single-component filename matching Librarian's NAME grammar."""
    leaf = Path(raw_name.replace("\\", "/")).name.strip()
    if not leaf or leaf in {".", ".."}:
        leaf = fallback
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", leaf).lstrip("._-")
    if not cleaned:
        cleaned = fallback
    if len(cleaned) > 200:
        stem, suffix = Path(cleaned).stem, Path(cleaned).suffix[:20]
        digest_tag = hashlib.sha256(leaf.encode("utf-8")).hexdigest()[:8]
        cleaned = f"{stem[: 200 - len(suffix) - 9]}-{digest_tag}{suffix}"
    if not SAFE_NAME_RE.fullmatch(cleaned):
        return fallback
    return cleaned


class FloorViolation(NamedTuple):
    """One way handling is stronger than a floor: `kind` is source_scope, cui or markings; `detail` the excess."""

    kind: str
    detail: Any


@dataclass(frozen=True)
class HandlingFloor:
    """Handling every item must carry at least: scope, CUI flag and markings."""

    source_scope: str = "restricted"
    cui: bool = False
    markings: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_scope": self.source_scope,
            "cui": self.cui,
            "markings": list(self.markings),
        }

    def violations(self, handling: Mapping[str, Any]) -> list[FloorViolation]:
        """How `handling` is stronger than this floor (empty when covered), in scope, CUI, markings order."""
        found: list[FloorViolation] = []
        if SOURCE_SCOPE_RANK[handling["source_scope"]] > SOURCE_SCOPE_RANK[self.source_scope]:
            found.append(FloorViolation("source_scope", handling["source_scope"]))
        if handling["cui"] and not self.cui:
            found.append(FloorViolation("cui", None))
        extra = sorted(set(handling["markings"]) - set(self.markings))
        if extra:
            found.append(FloorViolation("markings", extra))
        return found


DEFAULT_FLOOR = HandlingFloor()


def detect_handling(
    payload_bytes: bytes,
    *,
    mime: str = "application/octet-stream",
    floor: HandlingFloor = DEFAULT_FLOOR,
) -> dict[str, object]:
    """Inspect textual bytes for CUI banners and combine with the operator's handling floor."""
    source_scope = floor.source_scope
    if source_scope not in SOURCE_SCOPES:
        raise ValueError(f"Unsupported source_scope: {source_scope!r}")

    markings: list[str] = []
    seen: set[str] = set()
    for item in floor.markings:
        cleaned = item.strip()
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            markings.append(cleaned)

    detected_banner: str | None = None
    is_textual = mime.startswith("text/") or mime in {
        "application/json",
        "application/xml",
        "application/xhtml+xml",
        "message/rfc822",
    }
    if is_textual and payload_bytes:
        # Inspect bounded header/footer regions to avoid multi-megabyte regex scans on binary blobs.
        sample = payload_bytes[:65536].decode("utf-8", errors="ignore")
        if len(payload_bytes) > 65536:
            sample += "\n" + payload_bytes[-16384:].decode("utf-8", errors="ignore")
        banner_match = CUI_BANNER_RE.search(sample)
        if banner_match:
            detected_banner = " ".join(banner_match.group(0).strip().split())[:300]
        for token in CUI_TOKEN_RE.findall(sample):
            if token not in seen:
                seen.add(token)
                markings.append(token)

    cui = bool(floor.cui or detected_banner is not None or any(m.upper().startswith("CUI") for m in markings))
    if cui and "CUI" not in seen and not any(m.upper().startswith("CUI//") for m in markings):
        markings.insert(0, "CUI")

    return {
        "cui": cui,
        "markings": markings,
        "detected_banner": detected_banner,
        "source_scope": source_scope,
    }


class _HTMLBlockExtractor(HTMLParser):
    BLOCK_TAGS = frozenset(
        {"p", "div", "br", "li", "ul", "ol", "tr", "h1", "h2", "h3", "h4", "h5", "h6", "blockquote", "pre"}
    )
    SKIP_TAGS = frozenset({"script", "style"})

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._parts: list[str] = []
        self._skip_depth = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        lower = tag.lower()
        if lower in self.SKIP_TAGS:
            self._skip_depth += 1
            return
        if self._skip_depth:
            return
        if lower in self.BLOCK_TAGS:
            self._parts.append("\0")
        if lower == "li":
            self._parts.append("- ")

    def handle_endtag(self, tag: str) -> None:
        lower = tag.lower()
        if lower in self.SKIP_TAGS and self._skip_depth > 0:
            self._skip_depth -= 1
            return
        if not self._skip_depth and lower in self.BLOCK_TAGS:
            self._parts.append("\0")

    def handle_data(self, data: str) -> None:
        if not self._skip_depth:
            self._parts.append(data)

    def get_text(self) -> str:
        raw = "".join(self._parts)
        blocks = (" ".join(chunk.split()) for chunk in raw.split("\0"))
        return "\n\n".join(block for block in blocks if block)


def html_to_text(markup: str | None) -> str:
    if not markup:
        return ""
    parser = _HTMLBlockExtractor()
    parser.feed(markup)
    parser.close()
    return parser.get_text()


def adf_to_text(node: Any) -> str:
    """Flatten Atlassian Document Format (v3) or plain strings into readable text."""
    if node is None:
        return ""
    if isinstance(node, str):
        return node
    if isinstance(node, list):
        return "".join(adf_to_text(item) for item in node)
    if not isinstance(node, dict):
        return str(node)
    node_type = node.get("type")
    if node_type == "text":
        return str(node.get("text") or "")
    if node_type == "hardBreak":
        return "\n"
    children = adf_to_text(node.get("content") or [])
    if node_type in {"paragraph", "heading", "blockquote", "codeBlock", "panel"}:
        return children.strip() + "\n\n"
    if node_type == "listItem":
        return "- " + children.strip() + "\n"
    return children


def user_display_name(user: Any, *, default: str = "") -> str:
    """Return an Atlassian user's display name, name or email; `default` when none is available."""
    if isinstance(user, dict):
        return str(user.get("displayName") or user.get("name") or user.get("emailAddress") or default)
    return str(user) if user else default
