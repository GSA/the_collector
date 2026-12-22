"""Bounded shared-with-me selector for Google Meet transcripts and Gemini notes organized by others.

When someone else organizes a meeting, Meet saves its transcript and Gemini notes as Google Docs in the
organizer's My Drive and shares them with the attendees. No folder we own covers them, so the profile names the
organizers it trusts (`gdrive.shared_with_me.organizers`) and a file is selected only when all of these hold:

- it was shared with the caller directly (Drive sets `sharedWithMeTime`) and is not trashed;
- it is a native Google Doc whose name ends in a Meet suffix (transcript or Gemini notes);
- its single owner is one of the listed organizers (email compared case-insensitively).

Anything else is not selected, so an unknown owner fails closed. Receipts carry the organizer's profile ID, never
an email address or display name. The selector only reads metadata; it makes no Drive call.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from collector.constants import (
    GDRIVE_MEET_DOC_MIME,
    GDRIVE_MEET_NAME_RE,
    GDRIVE_MEET_ROLES,
    GDRIVE_ORGANIZER_EMAIL_RE,
    GDRIVE_ORGANIZER_ID_RE,
)


class OrganizerError(ValueError):
    """Raised for an invalid organizer entry. Messages never echo the offending value."""


@dataclass(frozen=True)
class Selection:
    organizer: str
    role: str


@dataclass(frozen=True)
class SharedWithMeSelector:
    organizers: tuple[tuple[str, str], ...]  # (profile ID, lowercase email)

    @classmethod
    def from_entries(cls, raw: Any) -> SharedWithMeSelector:
        """Validate profile entries `[{"id": ..., "email": ...}]`; duplicates and malformed entries are errors."""
        if not isinstance(raw, list):
            raise OrganizerError("organizers must be a list of {id, email} objects")
        seen_ids: set[str] = set()
        seen_emails: set[str] = set()
        entries: list[tuple[str, str]] = []
        for index, item in enumerate(raw):
            if not isinstance(item, Mapping) or set(item) != {"id", "email"}:
                raise OrganizerError(f"organizers[{index}] must have exactly the keys id and email")
            org_id, email = item["id"], item["email"]
            if not isinstance(org_id, str) or not GDRIVE_ORGANIZER_ID_RE.fullmatch(org_id):
                raise OrganizerError(f"organizers[{index}].id must match {GDRIVE_ORGANIZER_ID_RE.pattern}")
            if not isinstance(email, str) or not GDRIVE_ORGANIZER_EMAIL_RE.fullmatch(email.strip()):
                raise OrganizerError(f"organizers[{index}].email must be a plain email address")
            email = email.strip().lower()
            if org_id in seen_ids or email in seen_emails:
                raise OrganizerError(f"organizers[{index}] repeats an earlier id or email")
            seen_ids.add(org_id)
            seen_emails.add(email)
            entries.append((org_id, email))
        return cls(tuple(entries))

    def __bool__(self) -> bool:
        return bool(self.organizers)

    @property
    def ids(self) -> tuple[str, ...]:
        return tuple(org_id for org_id, _email in self.organizers)

    def fingerprint(self) -> str:
        """Stable digest of the allowlist, saved in the feed cursor so a changed allowlist triggers a backfill."""
        text = "\n".join(f"{i}\t{e}" for i, e in sorted(self.organizers))
        return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]

    def list_queries(self) -> list[str]:
        """One bounded `files.list` query per organizer. Drive's `name contains` is a word-prefix match, so the
        suffix is checked locally by `classify`, which decides every result."""
        suffix = " and ".join(
            [
                "sharedWithMe = true",
                "trashed = false",
                f"mimeType = '{GDRIVE_MEET_DOC_MIME}'",
            ]
        )
        return [f"{suffix} and '{email}' in owners" for _id, email in self.organizers]

    def classify(self, meta: Mapping[str, Any]) -> Selection | None:
        if meta.get("trashed") or not meta.get("sharedWithMeTime") or meta.get("mimeType") != GDRIVE_MEET_DOC_MIME:
            return None
        role = meeting_role(str(meta.get("name") or ""))
        owners = meta.get("owners") or []
        if role is None or len(owners) != 1 or not isinstance(owners[0], Mapping):
            return None
        owner = str(owners[0].get("emailAddress") or "").strip().lower()
        for org_id, email in self.organizers:
            if owner == email:
                return Selection(org_id, role)
        return None


def meeting_role(name: str) -> str | None:
    """Return `transcript` or `gemini-notes` when the file name ends in a Meet suffix."""
    match = GDRIVE_MEET_NAME_RE.search(name)
    if match is None:
        return None
    return GDRIVE_MEET_ROLES[match.group(1).lower()]


def parse_shared_with_me(raw: Any) -> SharedWithMeSelector:
    """Parse a profile `gdrive.shared_with_me` section (`{"organizers": [...]}`)."""
    if raw is None:
        return SharedWithMeSelector(())
    if not isinstance(raw, dict) or set(raw) - {"organizers"}:
        raise OrganizerError("shared_with_me must be an object with only an organizers list")
    return SharedWithMeSelector.from_entries(raw.get("organizers", []))


def iter_selected(
    selector: SharedWithMeSelector, files: Iterable[Mapping[str, Any]]
) -> Iterable[tuple[Mapping[str, Any], Selection]]:
    for meta in files:
        chosen = selector.classify(meta)
        if chosen is not None:
            yield meta, chosen
