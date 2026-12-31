"""Strictly read-only Google Chat REST API v1 client and conversation collector.

Messages are grouped into one receipt per conversation: a thread in threaded spaces, a UTC calendar day in
unthreaded spaces and direct messages. Each receipt keeps canonical JSON, a Markdown transcript rendition, and
uploaded attachment bytes. Drive attachments stay references (`metadata.related_ids`); Drive bytes are never read.
"""

from __future__ import annotations

import copy
import datetime as dt
import hashlib
import itertools
import time
import urllib.parse
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from collector.bucket import (
    AttachmentInput,
    CollectorBucket,
    RenditionInput,
    StoredReceipt,
    canonical_json_bytes,
)
from collector.connectors import (
    ConnectorError,
    HttpOpener,
    IncrementalRun,
    http_get_bytes,
    http_get_json,
    record_remote_receipt,
)
from collector.constants import (
    DEFAULT_OVERLAP_SECONDS,
    GCHAT_API_BASE,
    GCHAT_CONNECTOR,
    GCHAT_EVENT_MESSAGE_DELETED,
    GCHAT_EVENT_MESSAGE_UPDATED,
    GCHAT_INSTANCE,
    GCHAT_MAX_ATTACHMENT_BYTES,
    GCHAT_MAX_BACKOFF_SECONDS,
    GCHAT_MAX_CONVERSATION_MESSAGES,
    GCHAT_MAX_PAGE_SIZE,
    GCHAT_PAGE_SIZE,
    GCHAT_RETRY_STATUSES,
    GCHAT_SPACE_RE,
    GCHAT_THREAD_RE,
    GCHAT_THREADED_STATES,
    GCHAT_WEB_BASE,
    GDRIVE_CONNECTOR,
    GDRIVE_FILE_VIEW_URL,
)
from collector.cursors import (
    CursorStore,
    build_scope_key,
    compute_effective_watermark,
    normalize_watermark_iso,
    parse_upstream_timestamp,
    preflight_upstream_version,
)
from collector.handling import DEFAULT_FLOOR, HandlingFloor, guess_mime, sanitize_filename
from collector.instance import assert_gchat_space_allowed
from collector.versions import VersionError, build_gchat_version, parse_chat_timestamp

# Attachment URIs are signed, time-limited links; they are dropped from retained JSON.
_VOLATILE_ATTACHMENT_KEYS = ("downloadUri", "thumbnailUri")
_EVENT_DATA_KEYS = {
    GCHAT_EVENT_MESSAGE_UPDATED: "messageUpdatedEventData",
    GCHAT_EVENT_MESSAGE_DELETED: "messageDeletedEventData",
}


class GchatError(ConnectorError):
    """Raised when Google Chat transport, payloads, or scope rules fail."""


class GchatRestClient:
    """Read-only Google Chat REST API v1 client (GET only; `chat.*.readonly` scopes)."""

    def __init__(
        self,
        *,
        token_provider: Callable[[], str],
        api_base: str = GCHAT_API_BASE,
        opener: HttpOpener | None = None,
        retries: int = 0,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        self.api_base = api_base.rstrip("/")
        self._token_provider = token_provider
        self._opener = opener
        self._retries = max(0, retries)
        self._sleep = sleeper
        self.api_calls = 0

    def _auth(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self._token_provider()}", "Accept": "application/json"}

    def _retrying[T](self, call: Callable[[], T]) -> T:
        """Retry transient connection drops, 429, and 5xx with bounded exponential backoff."""
        for attempt in range(self._retries + 1):
            self.api_calls += 1
            try:
                return call()
            except GchatError as exc:
                retryable = exc.status in GCHAT_RETRY_STATUSES or exc.status is None
                if not retryable or attempt >= self._retries:
                    raise
                self._sleep(float(min(2**attempt, GCHAT_MAX_BACKOFF_SECONDS)))
        raise AssertionError("unreachable")  # pragma: no cover

    def _get(self, path: str, params: Mapping[str, Any] | None = None) -> dict[str, Any]:
        url = f"{self.api_base}/{path.lstrip('/')}"
        payload = self._retrying(
            lambda: http_get_json(
                url,
                params=params,
                headers=self._auth(),
                opener=self._opener,
                timeout=60,
                error_cls=GchatError,
                non_json_message=f"Non-JSON response from Google Chat API {path}",
            )
        )
        if not isinstance(payload, dict):
            raise GchatError(f"Unexpected payload from Google Chat API {path}")
        return payload

    def _iter_paged(self, path: str, key: str, params: Mapping[str, Any]) -> Iterator[dict[str, Any]]:
        token: str | None = None
        seen_tokens: set[str] = set()
        while True:
            page = self._get(path, {**params, "pageSize": GCHAT_MAX_PAGE_SIZE, "pageToken": token})
            yield from (item for item in page.get(key) or [] if isinstance(item, dict))
            token = str(page.get("nextPageToken") or "") or None
            if token is None or token in seen_tokens:
                return
            seen_tokens.add(token)

    def _paged(self, path: str, key: str, params: Mapping[str, Any], *, limit: int) -> list[dict[str, Any]]:
        return list(itertools.islice(self._iter_paged(path, key, params), limit))

    def list_spaces(self, *, limit: int = 100, space_type: str | None = None) -> list[dict[str, Any]]:
        params = {"filter": f'space_type = "{space_type}"' if space_type else None}
        return self._paged("/spaces", "spaces", params, limit=limit)

    def get_space(self, space: str) -> dict[str, Any]:
        return self._get(f"/{_checked_space(space)}")

    def get_message(self, name: str) -> dict[str, Any]:
        if not name.startswith("spaces/") or "/messages/" not in name:
            raise GchatError(f"Invalid Google Chat message name: {name!r}")
        return self._get(f"/{name}")

    def list_members(self, space: str) -> dict[str, dict[str, str]]:
        """`users/<id>` -> `{displayName, role}`; empty when memberships are not readable."""
        try:
            rows = self._paged(
                f"/{_checked_space(space)}/members", "memberships", {}, limit=GCHAT_MAX_CONVERSATION_MESSAGES
            )
        except GchatError as exc:
            if exc.status in {403, 404}:
                return {}
            raise
        members: dict[str, dict[str, str]] = {}
        for row in rows:
            member = row.get("member") if isinstance(row.get("member"), dict) else {}
            name = str(member.get("name") or "")
            if name:
                members[name] = {
                    "displayName": str(member.get("displayName") or ""),
                    "role": str(row.get("role") or ""),
                }
        return members

    def _message_params(
        self, *, after: str | None, before: str | None, thread: str | None, newest_first: bool
    ) -> dict[str, Any]:
        clauses: list[str] = []
        if after:
            clauses.append(f'createTime > "{after}"')
        if before:
            clauses.append(f'createTime < "{before}"')
        if thread:
            if not GCHAT_THREAD_RE.fullmatch(thread):
                raise GchatError(f"Invalid Google Chat thread name: {thread!r}")
            clauses.append(f'thread.name = "{thread}"')
        return {
            "filter": " AND ".join(clauses) or None,
            "orderBy": "createTime DESC" if newest_first else "createTime ASC",
            "showDeleted": "true",
        }

    def iter_messages(
        self, space: str, *, after: str | None = None, before: str | None = None, thread: str | None = None
    ) -> Iterator[dict[str, Any]]:
        """Lazily yield messages (deleted ones included) oldest first, optionally in a time window or thread."""
        params = self._message_params(after=after, before=before, thread=thread, newest_first=False)
        return self._iter_paged(f"/{_checked_space(space)}/messages", "messages", params)

    def list_messages(
        self,
        space: str,
        *,
        after: str | None = None,
        before: str | None = None,
        thread: str | None = None,
        limit: int = GCHAT_MAX_CONVERSATION_MESSAGES,
        newest_first: bool = False,
    ) -> list[dict[str, Any]]:
        """List up to `limit` messages oldest first (or the newest `limit`, still oldest first)."""
        params = self._message_params(after=after, before=before, thread=thread, newest_first=newest_first)
        rows = self._paged(f"/{_checked_space(space)}/messages", "messages", params, limit=limit)
        return list(reversed(rows)) if newest_first else rows

    def list_space_event_messages(self, space: str, *, start_time: str) -> list[dict[str, Any]] | None:
        """Messages edited or deleted since `start_time`, or `None` when `spaceEvents` is unavailable.

        Projects that enabled the Chat API for user OAuth without an interactive Chat app get HTTP 404 (or 403);
        callers then fall back to scanning `messages.list` by `createTime`.
        """
        found: dict[str, dict[str, Any]] = {}
        for event_type, data_key in _EVENT_DATA_KEYS.items():
            token: str | None = None
            seen_tokens: set[str] = set()
            while True:
                try:
                    page = self._get(
                        f"/{_checked_space(space)}/spaceEvents",
                        {
                            "filter": f'start_time="{start_time}" AND event_types:"{event_type}"',
                            "pageSize": GCHAT_PAGE_SIZE,
                            "pageToken": token,
                        },
                    )
                except GchatError as exc:
                    if exc.status in {400, 403, 404}:
                        return None
                    raise
                for event in page.get("spaceEvents") or []:
                    data = event.get(data_key) if isinstance(event, dict) else None
                    msg = data.get("message") if isinstance(data, dict) else None
                    if isinstance(msg, dict) and msg.get("name"):
                        found[str(msg["name"])] = msg
                token = str(page.get("nextPageToken") or "") or None
                if token is None or token in seen_tokens:
                    break
                seen_tokens.add(token)
        return list(found.values())

    def download_media(self, resource_name: str) -> bytes:
        """Download uploaded attachment bytes: `GET /v1/media/{resourceName}?alt=media`."""
        url = f"{self.api_base}/media/{urllib.parse.quote(resource_name, safe='/')}?alt=media"
        return self._retrying(
            lambda: http_get_bytes(
                url,
                headers={"Authorization": f"Bearer {self._token_provider()}"},
                opener=self._opener,
                timeout=120,
                error_cls=GchatError,
            )
        )


def _checked_space(space: str) -> str:
    cleaned = space.strip()
    if not GCHAT_SPACE_RE.fullmatch(cleaned):
        raise GchatError(f"Invalid Google Chat space (expected spaces/<id>): {space!r}")
    return cleaned


def space_id(space: str) -> str:
    return _checked_space(space).split("/", 1)[1]


@dataclass(frozen=True)
class Conversation:
    """One receipt unit: a thread (`kind="thread"`), a UTC day (`"day"`), or a recent-messages view (`"recent"`)."""

    upstream_id: str
    kind: str
    space: str
    anchor: str  # thread name, or `YYYY-MM-DD`


def conversation_for(message: Mapping[str, Any], space: Mapping[str, Any]) -> Conversation:
    """Group a message by thread in threaded spaces, otherwise by the UTC day it was created."""
    space_name = str(space["name"])
    thread = message.get("thread")
    thread_name = str(thread.get("name") or "") if isinstance(thread, Mapping) else ""
    if space.get("spaceThreadingState") in GCHAT_THREADED_STATES and GCHAT_THREAD_RE.fullmatch(thread_name):
        return Conversation(thread_name, "thread", space_name, thread_name)
    try:
        day = parse_chat_timestamp(message.get("createTime")).date().isoformat()
    except VersionError as exc:
        raise GchatError(f"Message {message.get('name')!r} has no usable createTime") from exc
    return Conversation(f"{space_name}/days/{day}", "day", space_name, day)


def _message_sort_key(message: Mapping[str, Any]) -> tuple[dt.datetime, str]:
    return parse_chat_timestamp(message.get("createTime")), str(message.get("name") or "")


def _day_bounds(day: str) -> tuple[str, str]:
    start = dt.date.fromisoformat(day)
    return (
        f"{(start - dt.timedelta(days=1)).isoformat()}T23:59:59Z",
        f"{(start + dt.timedelta(days=1)).isoformat()}T00:00:00Z",
    )


def _hydrate(client: GchatRestClient, conv: Conversation, *, cap: int) -> tuple[list[dict[str, Any]], bool]:
    """Fetch every message of a conversation, oldest first; the flag is set when more than `cap` exist."""
    if conv.kind == "thread":
        fetched = client.list_messages(conv.space, thread=conv.anchor, limit=cap + 1)
        fetched = [m for m in fetched if (m.get("thread") or {}).get("name") == conv.anchor]
    else:
        after, before = _day_bounds(conv.anchor)
        fetched = client.list_messages(conv.space, after=after, before=before, limit=cap + 1)
        fetched = [m for m in fetched if conversation_for(m, {"name": conv.space}).anchor == conv.anchor]
    ordered = sorted(fetched, key=_message_sort_key)
    return ordered[:cap], len(ordered) > cap


def _sender_name(message: Mapping[str, Any]) -> str:
    sender = message.get("sender")
    return str(sender.get("name") or "") if isinstance(sender, Mapping) else ""


def display_name(message: Mapping[str, Any], members: Mapping[str, Mapping[str, str]]) -> str:
    """Resolved sender display name, falling back to `users/<id>`."""
    sender = message.get("sender") if isinstance(message.get("sender"), Mapping) else {}
    name = _sender_name(message)
    return (
        (members.get(name) or {}).get("displayName")
        or str(sender.get("displayName") or "")  # type: ignore[union-attr]
        or name
        or "unknown"
    )


def drive_file_ids(message: Mapping[str, Any]) -> list[str]:
    """Drive file IDs a message references through attachments or rich links, sorted and unique."""
    ids: set[str] = set()
    for att in message.get("attachment") or ():
        ref = att.get("driveDataRef") if isinstance(att, Mapping) else None
        if isinstance(ref, Mapping) and ref.get("driveFileId"):
            ids.add(str(ref["driveFileId"]))
    for ann in message.get("annotations") or ():
        link = ann.get("richLinkMetadata") if isinstance(ann, Mapping) else None
        if not isinstance(link, Mapping):
            continue
        ref = (link.get("driveLinkData") or {}).get("driveDataRef") or {}
        if isinstance(ref, Mapping) and ref.get("driveFileId"):
            ids.add(str(ref["driveFileId"]))
    return sorted(ids)


def uploaded_attachments(message: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Attachments whose bytes Chat serves (`UPLOADED_CONTENT` with an `attachmentDataRef.resourceName`)."""
    out: list[dict[str, Any]] = []
    for att in message.get("attachment") or ():
        if not isinstance(att, Mapping) or att.get("source") != "UPLOADED_CONTENT":
            continue
        ref = att.get("attachmentDataRef")
        if isinstance(ref, Mapping) and ref.get("resourceName"):
            out.append(dict(att))
    return out


def _attachment_id(att: Mapping[str, Any]) -> str:
    raw = str(att.get("name") or att["attachmentDataRef"]["resourceName"])
    return raw if len(raw) <= 200 else hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _quote_block(text: str) -> list[str]:
    return [f"> {line}" if line else ">" for line in text.splitlines()] or [">"]


def render_conversation_markdown(
    space: Mapping[str, Any],
    conv: Conversation,
    messages: Sequence[Mapping[str, Any]],
    members: Mapping[str, Mapping[str, str]],
) -> str:
    """Deterministic chronological Markdown transcript of one conversation."""
    ordered = sorted(messages, key=_message_sort_key)
    label = "Thread" if conv.kind == "thread" else "Window"
    scope = f"{conv.anchor} (UTC day)" if conv.kind == "day" else conv.anchor
    first = str(ordered[0].get("createTime") or "") if ordered else ""
    last = str(ordered[-1].get("createTime") or "") if ordered else ""
    title = str(space.get("displayName") or space.get("name") or "")
    lines = [
        f"# Google Chat: {title}",
        "",
        f"- Space: {space.get('name', '')}",
        f"- Space Type: {space.get('spaceType') or space.get('type') or ''}",
        f"- {label}: {scope}",
        f"- Message Count: {len(ordered)}",
        f"- Time Span: {first} to {last}",
        "",
    ]
    for msg in ordered:
        sender = display_name(msg, members)
        sender_id = _sender_name(msg)
        who = sender if sender == sender_id or not sender_id else f"{sender} ({sender_id})"
        lines.append(f"## {msg.get('createTime', '')} - {who}")
        lines.append("")
        if msg.get("deleteTime"):
            lines.append(f"_Deleted at {msg['deleteTime']}._")
        else:
            lines.extend(_quote_block(str(msg.get("formattedText") or msg.get("text") or "")))
            if msg.get("lastUpdateTime"):
                lines.append("")
                lines.append(f"_Edited at {msg['lastUpdateTime']}._")
        quoted = msg.get("quotedMessageMetadata")
        if isinstance(quoted, Mapping) and quoted.get("name"):
            lines.extend(["", f"Quotes: {quoted['name']}"])
        att_lines = [
            f"- {att.get('contentName') or att.get('name') or 'attachment'} "
            f"({att.get('contentType') or 'unknown type'})"
            for att in msg.get("attachment") or ()
            if isinstance(att, Mapping) and att.get("source") != "DRIVE_FILE"
        ]
        att_lines += [f"- Drive file: {GDRIVE_FILE_VIEW_URL.format(file_id=fid)}" for fid in drive_file_ids(msg)]
        if att_lines:
            lines.extend(["", "Attachments:", *att_lines])
        lines.append("")
    return "\n".join(lines).rstrip("\n") + "\n"


def _stable_message(message: Mapping[str, Any]) -> dict[str, Any]:
    """Copy a message without signed attachment URIs so re-reads produce identical bytes."""
    clean = copy.deepcopy(dict(message))
    for att in clean.get("attachment") or ():
        if isinstance(att, dict):
            for key in _VOLATILE_ATTACHMENT_KEYS:
                att.pop(key, None)
    return clean


def _conversation_locator(conv: Conversation) -> str:
    base = f"{GCHAT_WEB_BASE}/{space_id(conv.space)}"
    if conv.kind == "thread":
        return f"{base}/{conv.anchor.rsplit('/', 1)[1]}"
    return f"{base}?day={conv.anchor}"


def _prior_attachments(bucket: CollectorBucket, conv: Conversation) -> dict[str, dict[str, Any]]:
    """Attachment refs retained by the latest complete receipt of this conversation, by attachment ID."""
    try:
        entry = bucket.get_upstream_index(
            {
                "connector": GCHAT_CONNECTOR,
                "system": "gchat",
                "instance": GCHAT_INSTANCE,
                "upstream_id": conv.upstream_id,
            }
        )
        if entry is None:
            return {}
        receipt = bucket.get_receipt(str(entry["latest_receipt_id"]))
    except Exception:
        return {}
    return {str(ref["attachment_id"]): ref for ref in receipt.get("attachments") or ()}


def _collect_attachments(
    client: GchatRestClient,
    bucket: CollectorBucket,
    conv: Conversation,
    messages: Iterable[Mapping[str, Any]],
    *,
    max_bytes: int,
) -> tuple[list[AttachmentInput], list[str], list[str]]:
    retained = _prior_attachments(bucket, conv)
    attachments: list[AttachmentInput] = []
    errors: list[str] = []
    oversize: list[str] = []
    seen: set[str] = set()
    for msg in messages:
        if msg.get("deleteTime"):
            continue
        for att in uploaded_attachments(msg):
            att_id = _attachment_id(att)
            if att_id in seen:
                continue
            seen.add(att_id)
            filename = sanitize_filename(str(att.get("contentName") or f"attachment-{len(seen)}.bin"))
            mime = str(att.get("contentType") or guess_mime(filename))
            ref = retained.get(att_id)
            data: bytes | None = None
            if ref is not None:
                try:
                    data = bucket.read_blob(ref)
                except Exception:
                    data = None
            if data is None:
                try:
                    data = client.download_media(str(att["attachmentDataRef"]["resourceName"]))
                except GchatError as exc:
                    errors.append(f"attachment {att_id} ({filename}): {exc}")
                    continue
            if len(data) > max_bytes:
                oversize.append(att_id)
                continue
            attachments.append(AttachmentInput(attachment_id=att_id, filename=filename, data=data, mime=mime))
    return attachments, errors, oversize


def record_conversation(
    client: GchatRestClient,
    bucket: CollectorBucket,
    space: Mapping[str, Any],
    conv: Conversation,
    messages: Sequence[Mapping[str, Any]],
    members: Mapping[str, Mapping[str, str]],
    *,
    version: str,
    include_attachments: bool,
    floor: HandlingFloor,
    max_attachment_bytes: int,
    truncated_at: int | None = None,
) -> StoredReceipt:
    ordered = sorted(messages, key=_message_sort_key)
    member_map: dict[str, dict[str, str]] = {}
    for msg in ordered:
        sender = _sender_name(msg)
        if sender and sender not in member_map:
            role = (members.get(sender) or {}).get("role", "")
            member_map[sender] = {"displayName": display_name(msg, members), **({"role": role} if role else {})}
    artifact = {
        "space": {
            "name": space.get("name"),
            "displayName": space.get("displayName"),
            "spaceType": space.get("spaceType") or space.get("type"),
            "spaceThreadingState": space.get("spaceThreadingState"),
        },
        "conversation": {"id": conv.upstream_id, "kind": conv.kind},
        "members": member_map,
        "messages": [_stable_message(m) for m in ordered],
    }
    markdown = render_conversation_markdown(space, conv, ordered, members).encode("utf-8")
    attachments: list[AttachmentInput] = []
    errors: list[str] = []
    oversize: list[str] = []
    if include_attachments:
        attachments, errors, oversize = _collect_attachments(
            client, bucket, conv, ordered, max_bytes=max_attachment_bytes
        )
    drive_ids = sorted({fid for m in ordered for fid in drive_file_ids(m)})
    metadata: dict[str, Any] = {
        "space": space.get("name"),
        "space_display_name": str(space.get("displayName") or ""),
        "conversation_kind": conv.kind,
        "message_count": len(ordered),
        "related_ids": [{"system": GDRIVE_CONNECTOR, "id": fid, "relationship": "references"} for fid in drive_ids],
    }
    if oversize:
        metadata["attachments_oversize"] = oversize
    if truncated_at is not None:
        errors = [
            *errors,
            f"conversation has more than {truncated_at} messages; transcript holds the oldest {truncated_at}",
        ]
    safe_id = sanitize_filename(conv.upstream_id.replace("/", "-"))
    return record_remote_receipt(
        bucket,
        connector=GCHAT_CONNECTOR,
        system="gchat",
        instance=GCHAT_INSTANCE,
        upstream_id=conv.upstream_id,
        upstream_version=version,
        locator=_conversation_locator(conv),
        artifact_bytes=canonical_json_bytes(artifact),
        artifact_filename=f"gchat-{safe_id}.json",
        markdown_bytes=markdown,
        floor=floor,
        base_metadata=metadata,
        renditions=[
            RenditionInput(role="markdown", data=markdown, filename=f"gchat-{safe_id}.md", mime="text/markdown")
        ],
        attachments=attachments,
        include_attachments=include_attachments,
        errors=errors,
    )


def _event_conversation(
    client: GchatRestClient, space: Mapping[str, Any], event_message: Mapping[str, Any]
) -> Conversation | None:
    """Conversation of an edited or deleted message; `None` when the message can no longer be read."""
    candidate: Mapping[str, Any] = event_message
    if not event_message.get("createTime") or not event_message.get("thread"):
        try:
            candidate = client.get_message(str(event_message["name"]))
        except GchatError as exc:
            if exc.status in {403, 404}:
                return None
            raise
    return conversation_for(candidate, space)


def collect_gchat_space(
    client: GchatRestClient,
    bucket: CollectorBucket,
    space_name: str,
    *,
    limit: int,
    since: str | None = None,
    include_attachments: bool = True,
    floor: HandlingFloor = DEFAULT_FLOOR,
    full_rescan: bool = False,
    overlap_seconds: int = DEFAULT_OVERLAP_SECONDS,
    profile: str = "default",
    cursor_store: CursorStore | None = None,
    max_attachment_bytes: int = GCHAT_MAX_ATTACHMENT_BYTES,
    max_conversation_messages: int = GCHAT_MAX_CONVERSATION_MESSAGES,
) -> list[StoredReceipt]:
    space = client.get_space(space_name)
    space = {**space, "name": space_name}
    run = IncrementalRun.start(
        bucket,
        GCHAT_CONNECTOR,
        build_scope_key(
            GCHAT_CONNECTOR,
            instance=GCHAT_INSTANCE,
            extra=f"space:{space_name}",
            include_attachments=include_attachments,
        ),
        incremental=since is None,  # an explicit window never moves the stored watermark
        full_rescan=full_rescan,
        profile=profile,
        overlap_seconds=overlap_seconds,
        cursor_store=cursor_store,
    )
    watermark = run.watermark
    if since is not None:
        after = normalize_watermark_iso(since)
        if after is None:
            raise GchatError(f"--since must be an ISO-8601 timestamp, got {since!r}")
    else:
        after = compute_effective_watermark(watermark, overlap_seconds=overlap_seconds)

    # `limit` bounds messages newer than the watermark. The overlap window before it is always read in full, so
    # already-retained messages there can never starve new ones.
    new_since = parse_upstream_timestamp(watermark) if after is not None and since is None else None
    budget = max(1, limit)
    listed: list[dict[str, Any]] = []
    conversations: dict[str, tuple[Conversation, list[dict[str, Any]]]] = {}
    new_count = 0
    exhausted = True
    for msg in client.iter_messages(space_name, after=after):
        created = parse_chat_timestamp(msg.get("createTime"))
        is_new = new_since is None or created.replace(microsecond=0) > new_since
        if is_new and new_count >= budget:
            exhausted = False
            break
        new_count += is_new
        listed.append(msg)
        conv = conversation_for(msg, space)
        conversations.setdefault(conv.upstream_id, (conv, []))[1].append(msg)
        run.observe(str(msg.get("createTime") or ""))
    listing_is_complete = after is None and exhausted

    if after is not None and watermark is not None:
        events = client.list_space_event_messages(space_name, start_time=after)
        for event_msg in events or ():
            conv = _event_conversation(client, space, event_msg)
            if conv is not None:
                conversations.setdefault(conv.upstream_id, (conv, []))

    members: Mapping[str, Mapping[str, str]] | None = None
    for conv, listed_messages in conversations.values():
        truncated = False
        if listing_is_complete and len(listed_messages) <= max_conversation_messages:
            messages = sorted(listed_messages, key=_message_sort_key)
        else:
            messages, truncated = _hydrate(client, conv, cap=max_conversation_messages)
        if not messages:
            continue
        version = build_gchat_version(messages)
        if run.preflight:
            hit = preflight_upstream_version(
                bucket,
                connector=GCHAT_CONNECTOR,
                system="gchat",
                instance=GCHAT_INSTANCE,
                upstream_id=conv.upstream_id,
                upstream_version=version,
                require_attachments_collected=include_attachments,
                floor=floor,
            )
            if hit is not None:
                run.reuse(hit)
                continue
        if members is None:
            members = client.list_members(space_name)
        run.record(
            record_conversation(
                client,
                bucket,
                space,
                conv,
                messages,
                members,
                version=version,
                include_attachments=include_attachments,
                floor=floor,
                max_attachment_bytes=max_attachment_bytes,
                truncated_at=max_conversation_messages if truncated else None,
            )
        )
    return run.commit(
        has_work=True,
        seen_ids=[conv.upstream_id for conv, _ in conversations.values()],
        metadata={"space": space_name},
    )


def collect_gchat(
    client: GchatRestClient,
    bucket: CollectorBucket,
    *,
    spaces: Sequence[str],
    allow_spaces: Sequence[str] | None = None,
    **options: Any,
) -> list[StoredReceipt]:
    """Collect each space into the bucket. With `allow_spaces` (an active profile) every space must be listed."""
    names = list(dict.fromkeys(assert_gchat_space_allowed(s, allow_spaces, error_cls=GchatError) for s in spaces))
    if not names:
        raise GchatError("Specify at least one Google Chat space (--space spaces/<id> or profile gchat.allow_spaces)")
    stored: list[StoredReceipt] = []
    for name in names:
        stored.extend(collect_gchat_space(client, bucket, name, **options))
    return stored


def fetch_conversation_markdown(
    client: GchatRestClient,
    target: str,
    *,
    allow_spaces: Sequence[str] | None = None,
    limit: int = 25,
) -> str:
    """Markdown for `spaces/<id>/threads/<id>` or the newest `limit` messages of `spaces/<id>` (read only)."""
    cleaned = target.strip()
    space_name = cleaned.split("/threads/", 1)[0]
    assert_gchat_space_allowed(space_name, allow_spaces, error_cls=GchatError)
    space = {**client.get_space(space_name), "name": space_name}
    members = client.list_members(space_name)
    if "/threads/" in cleaned:
        if not GCHAT_THREAD_RE.fullmatch(cleaned):
            raise GchatError(f"Invalid Google Chat thread (expected spaces/<id>/threads/<id>): {target!r}")
        conv = Conversation(cleaned, "thread", space_name, cleaned)
        messages, _ = _hydrate(client, conv, cap=GCHAT_MAX_CONVERSATION_MESSAGES)
    else:
        conv = Conversation(f"{space_name}/recent", "recent", space_name, f"newest {limit} messages")
        messages = client.list_messages(space_name, limit=max(1, limit), newest_first=True)
    if not messages:
        raise GchatError(f"No readable messages found for {target}")
    return render_conversation_markdown(space, conv, messages, members)
