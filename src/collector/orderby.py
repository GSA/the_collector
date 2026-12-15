"""Leaf helpers shared by JQL/CQL incremental building and instance scope enforcement."""

from __future__ import annotations

import re

_ORDER_RE = re.compile(r"^ORDER\s+BY\b", flags=re.IGNORECASE)


def mask_quoted_literals(query: str) -> str:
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


def split_order_by(query: str) -> tuple[str, str | None]:
    """Split a JQL/CQL query on the outermost unquoted ORDER BY clause."""
    s = query.strip()
    masked = mask_quoted_literals(s)
    depth = 0
    for i, ch in enumerate(masked):
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth = max(0, depth - 1)
        elif depth == 0 and (i == 0 or not (s[i - 1].isalnum() or s[i - 1] == "_")):
            m = _ORDER_RE.match(masked[i:])
            if m:
                return s[:i].strip(), s[i + m.end() :].strip() or None
    return s, None
