"""Which file of a receipt is its docbank primary (docs/docbank-primary-mode.md).

One selector serves `collector export docbank` and every later consumer of its planned files (such as checkpoint
adoption), so the byte selection is defined in exactly one place.

- `prose` (default): the Librarian's prose selection, shared with `export librarian-drop`. A JSON receipt publishes its
  Markdown rendition, and structured-record JSON publishes nothing.
- `original`: the retained original artifact, byte for byte, with its own filename, MIME, size and SHA-256. JSON with
  a Markdown rendition, structured-only JSON and binary files all publish the artifact itself.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from collector.bucket import BucketError, blob_is_retained
from collector.constants import DOCBANK_DEFAULT_PRIMARY_MODE, DOCBANK_PRIMARY_MODES
from collector.export import select_primary_file


def validate_primary_mode(mode: str) -> str:
    if mode not in DOCBANK_PRIMARY_MODES:
        raise BucketError(f"Unknown primary mode {mode!r}; expected one of {', '.join(DOCBANK_PRIMARY_MODES)}")
    return mode


def select_primary(receipt: Mapping[str, Any], mode: str = DOCBANK_DEFAULT_PRIMARY_MODE) -> Mapping[str, Any] | None:
    """The retained blob reference a receipt publishes as its primary file under `mode`, or None."""
    validate_primary_mode(mode)
    primary: Mapping[str, Any] | None
    if mode == "original":
        primary = receipt["artifact"]
    else:
        primary = select_primary_file(dict(receipt), lambda _name: True)
    return primary if primary is not None and blob_is_retained(primary) else None
