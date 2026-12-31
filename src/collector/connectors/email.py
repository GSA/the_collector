"""Read-only Gmail Apps Script web-app client and RFC 5322 .eml connector."""

from __future__ import annotations

import base64
import codecs
import email
import email.policy
import json
import re
import time
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from typing import Any

from collector.bucket import (
    AttachmentInput,
    CollectorBucket,
    RenditionInput,
    StoredReceipt,
    assert_safe_storage_path,
    canonical_json_bytes,
    read_regular_file_bytes,
)
from collector.config import primary_config_dir, write_private_env_file
from collector.connectors import (
    ConnectorError,
    HttpOpener,
    IncrementalRun,
    dedupe_nonempty_ids,
    http_get_json,
    iter_local_source_files,
    record_remote_receipt,
    select_unretained,
)
from collector.constants import (
    DEFAULT_OVERLAP_SECONDS,
    EML_CONNECTOR,
    ENV_MAIL_RCLONE_REMOTE,
    ENV_MAIL_WEBAPP_URL,
    GMAIL_API_BASE,
    GMAIL_CONNECTOR,
    GMAIL_MAX_BACKOFF_SECONDS,
    GMAIL_RETRY_STATUSES,
    MAIL_ENV_FILENAMES,
)
from collector.cursors import CursorStore, build_scope_key, preflight_upstream_version
from collector.handling import (
    DEFAULT_FLOOR,
    HandlingFloor,
    detect_handling,
    guess_mime,
    html_to_text,
    sanitize_filename,
    sha256_hex,
)

WEBAPP_URL_RE = re.compile(r"^https://script\.google\.com/.+/exec$")


class EmailConnectorError(ConnectorError):
    """Raised when Gmail web-app authentication, transport, or .eml parsing fails."""


class GmailHistoryExpiredError(EmailConnectorError):
    """Raised when a Gmail startHistoryId is too old (HTTP 404) and requires a bounded fallback scan."""


def _decode_urlsafe_b64(encoded: str) -> bytes:
    normalized = encoded.strip().replace("-", "+").replace("_", "/")
    padding = "=" * (-len(normalized) % 4)
    return base64.b64decode(normalized + padding)


def _gmail_headers_map(payload: Mapping[str, Any] | None) -> dict[str, str]:
    headers: dict[str, str] = {}
    for entry in (payload or {}).get("headers") or []:
        if isinstance(entry, Mapping) and entry.get("name"):
            headers[str(entry["name"]).lower()] = str(entry.get("value") or "")
    return headers


def _gmail_part_charset(part: Mapping[str, Any]) -> str | None:
    """Return the `charset` parameter of a Gmail API part's Content-Type header, if any."""
    content_type = _gmail_headers_map(part).get("content-type")
    if not content_type:
        return None
    return email.message_from_string(f"Content-Type: {content_type}\n\n").get_content_charset()


def _decode_text(data: bytes, charset: str | None) -> str:
    """Decode MIME part bytes with their declared charset; missing or unusable codecs fall back to UTF-8."""
    if charset:
        try:
            codec = codecs.lookup(charset)
            if getattr(codec, "_is_text_encoding", True):
                return data.decode(codec.name, errors="replace")
        except (LookupError, ValueError):
            pass
    return data.decode("utf-8", errors="replace")


def parse_gmail_api_message(
    raw: Mapping[str, Any],
    *,
    fetch_attachment: Callable[[str], bytes] | None = None,
) -> dict[str, Any]:
    """Normalize a Gmail REST API `format=full` message into the collector's canonical message dict."""
    payload = raw.get("payload") if isinstance(raw.get("payload"), Mapping) else {}
    headers = _gmail_headers_map(payload)
    plain = ""
    html = ""
    attachments: list[dict[str, Any]] = []

    def _part_text(body: Mapping[str, Any], charset: str | None) -> str:
        if body.get("data"):
            return _decode_text(_decode_urlsafe_b64(str(body["data"])), charset)
        att_id = body.get("attachmentId")
        if att_id and fetch_attachment is not None:
            return _decode_text(fetch_attachment(str(att_id)), charset)
        return ""

    def walk(part: Mapping[str, Any] | None, inherited_charset: str | None = None) -> None:
        nonlocal plain, html
        if not isinstance(part, Mapping):
            return
        charset = _gmail_part_charset(part) or inherited_charset
        body = part.get("body") if isinstance(part.get("body"), Mapping) else {}
        filename = str(part.get("filename") or "")
        att_id = body.get("attachmentId")
        if filename and att_id:
            attachments.append(
                {
                    "name": filename,
                    "mime": str(part.get("mimeType") or "application/octet-stream"),
                    "size": int(body.get("size") or 0),
                    "att": str(att_id),
                }
            )
        elif part.get("mimeType") == "text/plain" and not plain:
            plain = _part_text(body, charset)
        elif part.get("mimeType") == "text/html" and not html:
            html = _part_text(body, charset)
        for sub in part.get("parts") or []:
            if isinstance(sub, Mapping):
                walk(sub, charset)

    walk(payload)
    return {
        "id": str(raw.get("id") or ""),
        "thread": str(raw.get("threadId") or ""),
        "internalDate": str(raw["internalDate"]) if raw.get("internalDate") is not None else None,
        "historyId": str(raw["historyId"]) if raw.get("historyId") is not None else None,
        "labels": list(raw.get("labelIds") or []),
        "date": headers.get("date", ""),
        "from": headers.get("from", ""),
        "to": headers.get("to", ""),
        "cc": headers.get("cc", ""),
        "subject": headers.get("subject", ""),
        "body": plain,
        "html": "" if plain else html,
        "attachments": attachments,
    }


def message_to_markdown(message: dict[str, Any]) -> str:
    subject = str(message.get("subject") or "(no subject)")
    lines = [f"# {subject}", ""]
    for field in ("from", "to", "cc", "date", "id", "thread"):
        value = message.get(field)
        if value:
            lines.append(f"- {field.title()}: {value}")
    attachments = message.get("attachments") or []
    if attachments:
        names = [a["name"] if isinstance(a, dict) else str(a) for a in attachments]
        lines.append(f"- Attachments: {', '.join(names)}")
    body_text = str(message.get("body") or "").strip()
    if not body_text and message.get("html"):
        body_text = html_to_text(str(message["html"])).strip()
    lines.extend(["", body_text])
    return "\n".join(lines).rstrip() + "\n"


def save_mail_setup(
    webapp_url: str,
    *,
    rclone_remote: str | None = None,
    config_file: Path | str | None = None,
) -> Path:
    if not WEBAPP_URL_RE.fullmatch(webapp_url.strip()):
        raise EmailConnectorError("Gmail web-app URL must match https://script.google.com/.../exec")
    dest = Path(config_file).expanduser() if config_file is not None else (primary_config_dir() / MAIL_ENV_FILENAMES[0])
    entries = {ENV_MAIL_WEBAPP_URL[0]: webapp_url.strip()}
    if rclone_remote:
        entries[ENV_MAIL_RCLONE_REMOTE[0]] = rclone_remote.strip()
    write_private_env_file(dest, entries)
    return dest


class GmailWebAppClient:
    """Read-only client for the self-deployed gmail.readonly Apps Script web app."""

    def __init__(
        self,
        *,
        webapp_url: str,
        token_provider: Callable[[], str],
        opener: HttpOpener | None = None,
    ) -> None:
        if not webapp_url or not WEBAPP_URL_RE.fullmatch(webapp_url.strip()):
            raise EmailConnectorError(
                "Missing or invalid Gmail web-app URL (expected https://script.google.com/.../exec)"
            )
        self.webapp_url = webapp_url.strip()
        self._token_provider = token_provider
        self._opener = opener

    def call(self, **params: Any) -> Any:
        payload = http_get_json(
            self.webapp_url,
            params=params,
            headers={"Authorization": f"Bearer {self._token_provider()}"},
            opener=self._opener,
            timeout=120,
            error_cls=EmailConnectorError,
            http_error_hint="verify Gmail web-app deployment access is 'Only myself' and OAuth token is active",
            non_json_message="Gmail web app returned non-JSON (likely an unauthenticated sign-in redirect)",
        )
        if isinstance(payload, dict) and payload.get("error"):
            raise EmailConnectorError(f"Gmail web-app error: {payload['error']}")
        return payload

    def whoami(self) -> dict[str, Any]:
        return self.call(action="whoami")

    def search(self, query: str, *, max_results: int = 25, page_token: str | None = None) -> dict[str, Any]:
        return self.call(action="search", q=query, max=max_results, page=page_token)

    def search_messages(
        self,
        query: str,
        *,
        max_results: int = 25,
        page_size: int = 100,
        exclude_ids: set[str] | None = None,
    ) -> list[dict[str, Any]]:
        if max_results <= 0:
            return []
        req_cap = max(1, min(page_size, 100))
        seen = set(exclude_ids or ())
        collected: list[dict[str, Any]] = []
        next_token: str | None = None
        seen_tokens: set[str] = set()
        while len(collected) < max_results:
            req_max = min(req_cap, max_results - len(collected))
            res = self.search(query, max_results=req_max, page_token=next_token)
            batch = list(res.get("messages") or [])
            if not batch:
                break
            for item in batch:
                mid = str(item["id"])
                if mid not in seen:
                    seen.add(mid)
                    collected.append(item)
                    if len(collected) >= max_results:
                        break
            raw_next = res.get("next")
            next_token = str(raw_next) if raw_next else None
            if not next_token or next_token in seen_tokens:
                break
            seen_tokens.add(next_token)
        return collected[:max_results]

    def get_message(self, message_id: str) -> dict[str, Any]:
        try:
            return self.call(action="get", id=message_id)
        except EmailConnectorError as exc:
            # The Apps Script returns caught Gmail API errors as HTTP 200 `{"error": ...}`; map a missing message
            # (permanently deleted) to 404 so `collect_history` skips it. Auth, quota and transport errors still raise.
            if exc.status is None and "not found" in str(exc).lower():
                raise EmailConnectorError(str(exc), status=404, detail=exc.detail) from exc
            raise

    def get_thread(self, thread_id: str) -> list[dict[str, Any]]:
        result = self.call(action="thread", id=thread_id)
        if not isinstance(result, list):
            raise EmailConnectorError("Unexpected thread payload from Gmail web app")
        return result

    def get_attachment_bytes(self, message_id: str, attachment_id: str) -> bytes:
        res = self.call(action="attachment", id=message_id, att=attachment_id)
        encoded = res.get("data") if isinstance(res, dict) else None
        if not isinstance(encoded, str):
            raise EmailConnectorError(f"Missing attachment data for {message_id}/{attachment_id}")
        return _decode_urlsafe_b64(encoded)

    def _search_messages_incremental(
        self,
        bucket: CollectorBucket,
        query: str,
        *,
        max_results: int,
        page_size: int,
        instance: str | None,
        include_attachments: bool,
        floor: HandlingFloor,
        seen_ids: set[str],
    ) -> tuple[list[str], dict[str, StoredReceipt]]:
        """Paginate Gmail search until `max_results` unretained messages are found or pages end."""
        req_max = max(1, min(page_size, 100, max_results))

        def fetch_page(token: str | None) -> tuple[list[dict[str, Any]], str | None]:
            res = self.search(query, max_results=req_max, page_token=token)
            return list(res.get("messages") or []), (str(res["next"]) if res.get("next") else None)

        def preflight(item: dict[str, Any]) -> StoredReceipt | None:
            hit = preflight_upstream_version(
                bucket,
                connector=GMAIL_CONNECTOR,
                system="gmail",
                instance=instance,
                upstream_id=str(item["id"]),
                allow_unversioned_immutable=True,
                require_attachments_collected=include_attachments,
                floor=floor,
            )
            if hit is None:
                return None
            try:
                stored_msg = json.loads(bucket.read_blob(hit.receipt["artifact"]).decode("utf-8"))
                if "labels" in item:
                    return hit if stored_msg.get("labels") == item.get("labels") else None
                # Older web-app search response without labels: cannot certify mutable labels unchanged
                return None if "labels" in stored_msg else hit
            except Exception:
                return None

        selected, preflight_hits = select_unretained(
            fetch_page,
            limit=max_results,
            item_id=lambda item: str(item["id"]),
            seen_ids=seen_ids,
            preflight=preflight,
        )
        return [str(item["id"]) for item in selected], preflight_hits

    def _resolve_mailbox_instance(self, mailbox_instance: str | None, *, has_work: bool) -> str | None:
        if mailbox_instance is not None or not has_work:
            return mailbox_instance
        try:
            return str(self.whoami().get("emailAddress") or "") or None
        except EmailConnectorError:
            return None

    def _discover_message_targets(
        self,
        bucket: CollectorBucket,
        *,
        base_ids: list[str],
        query: str | None,
        max_results: int,
        search_page_size: int,
        use_incremental: bool,
        instance: str | None,
        include_attachments: bool,
        floor: HandlingFloor,
    ) -> tuple[list[str], set[str], dict[str, StoredReceipt]]:
        target_ids = list(base_ids)
        query_ids: set[str] = set()
        preflight_hits: dict[str, StoredReceipt] = {}
        if not query or max_results <= 0:
            return target_ids, query_ids, preflight_hits
        if use_incremental:
            disc_ids, preflight_hits = self._search_messages_incremental(
                bucket,
                query,
                max_results=max_results,
                page_size=search_page_size,
                instance=instance,
                include_attachments=include_attachments,
                floor=floor,
                seen_ids=set(target_ids),
            )
            for mid in disc_ids:
                query_ids.add(mid)
                if mid not in target_ids:
                    target_ids.append(mid)
            return target_ids, query_ids, preflight_hits

        for item in self.search_messages(
            query,
            max_results=max_results,
            page_size=search_page_size,
            exclude_ids=set(target_ids),
        ):
            mid = str(item["id"])
            query_ids.add(mid)
            target_ids.append(mid)
        return target_ids, query_ids, preflight_hits

    def _collect_gmail_attachments(
        self,
        bucket: CollectorBucket,
        mid: str,
        raw_attachments: Iterable[dict[str, Any]],
        *,
        prior_complete: StoredReceipt | None,
    ) -> tuple[list[AttachmentInput], list[str]]:
        retained_by_key = {
            (str(ref["attachment_id"]), str(ref["filename"])): ref
            for ref in ((prior_complete.receipt.get("attachments") or []) if prior_complete is not None else ())
        }
        attachments: list[AttachmentInput] = []
        errors: list[str] = []
        for idx, att in enumerate(raw_attachments, start=1):
            att_id = str(att.get("att") or f"att-{idx}")
            att_name = sanitize_filename(str(att.get("name") or f"attachment-{idx}.bin"))
            cached_ref = retained_by_key.get((att_id, att_name))
            if cached_ref is not None:
                try:
                    attachments.append(
                        AttachmentInput(
                            attachment_id=att_id,
                            filename=att_name,
                            data=bucket.read_blob(cached_ref),
                            mime=str(att.get("mime") or cached_ref.get("mime") or guess_mime(att_name)),
                        )
                    )
                    continue
                except Exception:
                    pass
            try:
                attachments.append(
                    AttachmentInput(
                        attachment_id=att_id,
                        filename=att_name,
                        data=self.get_attachment_bytes(mid, att_id),
                        mime=str(att.get("mime") or guess_mime(att_name)),
                    )
                )
            except EmailConnectorError as exc:
                errors.append(f"attachment {att_id} ({att_name}): {exc}")
        return attachments, errors

    def _preflight_gmail_message(
        self,
        bucket: CollectorBucket,
        *,
        mid: str,
        msg: dict[str, Any],
        internal_date: str | None,
        raw_sha256: str,
        instance: str | None,
        include_attachments: bool,
        floor: HandlingFloor,
    ) -> tuple[StoredReceipt | None, StoredReceipt | None]:
        exp_atts = (
            [str(a.get("att") or f"att-{idx}") for idx, a in enumerate(msg.get("attachments") or [], start=1)]
            if include_attachments
            else []
        )
        exact_hit = preflight_upstream_version(
            bucket,
            connector=GMAIL_CONNECTOR,
            system="gmail",
            instance=instance,
            upstream_id=mid,
            upstream_version=internal_date,
            allow_unversioned_immutable=True,
            expected_artifact_sha256=raw_sha256,
            expected_attachment_ids=exp_atts,
            require_attachments_collected=include_attachments,
            floor=floor,
        )
        if exact_hit is not None:
            return exact_hit, None
        prior_complete = preflight_upstream_version(
            bucket,
            connector=GMAIL_CONNECTOR,
            system="gmail",
            instance=instance,
            upstream_id=mid,
            upstream_version=internal_date,
            allow_unversioned_immutable=True,
            expected_attachment_ids=exp_atts,
            require_attachments_collected=include_attachments,
        )
        return None, prior_complete

    def _record_gmail_message(
        self,
        bucket: CollectorBucket,
        *,
        mid: str,
        msg: dict[str, Any],
        internal_date: str | None,
        raw_json: bytes,
        instance: str | None,
        include_attachments: bool,
        prior_complete: StoredReceipt | None,
        floor: HandlingFloor,
    ) -> StoredReceipt:
        md_bytes = message_to_markdown(msg).encode("utf-8")
        attachments, errors = (
            self._collect_gmail_attachments(
                bucket,
                mid,
                msg.get("attachments") or [],
                prior_complete=prior_complete,
            )
            if include_attachments
            else ([], [])
        )
        safe_mid = sanitize_filename(mid)
        return record_remote_receipt(
            bucket,
            connector=GMAIL_CONNECTOR,
            system="gmail",
            instance=instance,
            upstream_id=mid,
            upstream_version=internal_date,
            locator=f"https://mail.google.com/mail/u/0/#inbox/{mid}",
            artifact_bytes=raw_json,
            artifact_filename=f"gmail-{safe_mid}.json",
            markdown_bytes=md_bytes,
            floor=floor,
            base_metadata={
                "message_id": mid,
                "thread_id": str(msg.get("thread") or ""),
                "subject": str(msg.get("subject") or ""),
            },
            renditions=[
                RenditionInput(
                    role="markdown",
                    data=md_bytes,
                    filename=f"gmail-{safe_mid}.md",
                    mime="text/markdown",
                )
            ],
            attachments=attachments,
            include_attachments=include_attachments,
            errors=errors,
        )

    def collect_messages(
        self,
        bucket: CollectorBucket,
        *,
        message_ids: Iterable[str] = (),
        query: str | None = None,
        max_results: int = 25,
        search_page_size: int = 100,
        mailbox_instance: str | None = None,
        include_attachments: bool = True,
        floor: HandlingFloor = DEFAULT_FLOOR,
        incremental: bool = False,
        full_rescan: bool = False,
        overlap_seconds: int = DEFAULT_OVERLAP_SECONDS,
        profile: str = "default",
        cursor_store: CursorStore | None = None,
    ) -> list[StoredReceipt]:
        mid_list = dedupe_nonempty_ids(message_ids)
        has_work = bool(mid_list or (query and max_results > 0))
        instance = self._resolve_mailbox_instance(mailbox_instance, has_work=has_work)
        run = IncrementalRun.start(
            bucket,
            GMAIL_CONNECTOR,
            build_scope_key(
                "gmail",
                instance=instance or self._scope_origin(),
                query=query,
                message_ids=mid_list,
                include_attachments=include_attachments,
            ),
            incremental=incremental,
            full_rescan=full_rescan,
            profile=profile,
            overlap_seconds=overlap_seconds,
            cursor_store=cursor_store,
        )
        target_ids, query_ids, preflight_hits = self._discover_message_targets(
            bucket,
            base_ids=mid_list,
            query=query,
            max_results=max_results,
            search_page_size=search_page_size,
            use_incremental=run.incremental,
            instance=instance,
            include_attachments=include_attachments,
            floor=floor,
        )

        latest_history_id: str | None = None
        for mid in target_ids:
            if run.incremental and mid in preflight_hits:
                hit = preflight_hits[mid]
                run.reuse(hit)
                if mid in query_ids:
                    run.observe(hit.receipt["origin"].get("upstream_version"))
                continue

            msg = self.get_message(mid)
            internal_date = str(msg.get("internalDate") or "").strip() or None
            if mid in query_ids:
                run.observe(internal_date)
            if msg_history_id := (str(msg.get("historyId") or "").strip() or None):
                latest_history_id = msg_history_id

            raw_json = canonical_json_bytes(msg)
            prior_complete: StoredReceipt | None = None
            if run.preflight:
                exact_hit, prior_complete = self._preflight_gmail_message(
                    bucket,
                    mid=mid,
                    msg=msg,
                    internal_date=internal_date,
                    raw_sha256=sha256_hex(raw_json),
                    instance=instance,
                    include_attachments=include_attachments,
                    floor=floor,
                )
                if exact_hit is not None:
                    run.reuse(exact_hit)
                    continue

            run.record(
                self._record_gmail_message(
                    bucket,
                    mid=mid,
                    msg=msg,
                    internal_date=internal_date,
                    raw_json=raw_json,
                    instance=instance,
                    include_attachments=include_attachments,
                    prior_complete=prior_complete,
                    floor=floor,
                )
            )

        return run.commit(
            has_work=has_work,
            history_id=latest_history_id,
            seen_ids=target_ids,
            metadata={"instance": instance} if instance else None,
        )

    def _scope_origin(self) -> str:
        return self.webapp_url

    def list_history(
        self,
        start_history_id: str,
        *,
        max_results: int = 100,
        page_token: str | None = None,
    ) -> dict[str, Any]:
        """List message IDs added since `start_history_id` via Apps Script `action=history`."""
        try:
            res = self.call(
                action="history",
                startHistoryId=str(start_history_id),
                max=max(1, min(max_results, 500)),
                page=page_token,
            )
        except EmailConnectorError as exc:
            text = str(exc).lower()
            if exc.status == 404 or "not found" in text or "starthistoryid" in text:
                raise GmailHistoryExpiredError(str(exc), status=exc.status or 404, detail=exc.detail) from exc
            raise
        if not isinstance(res, dict):
            raise EmailConnectorError("Unexpected history payload from Gmail web app")
        raw_ids = [str(mid) for mid in (res.get("messageIds") or []) if str(mid).strip()]
        return {
            "message_ids": list(dict.fromkeys(raw_ids)),
            "history_id": str(res["historyId"]) if res.get("historyId") is not None else None,
            "next_page_token": str(res["next"]) if res.get("next") else None,
        }

    def collect_history(
        self,
        bucket: CollectorBucket,
        *,
        fallback_query: str = "",
        max_results: int = 100,
        mailbox_instance: str | None = None,
        include_attachments: bool = True,
        floor: HandlingFloor = DEFAULT_FLOOR,
        full_rescan: bool = False,
        overlap_seconds: int = DEFAULT_OVERLAP_SECONDS,
        profile: str = "default",
        cursor_store: CursorStore | None = None,
    ) -> dict[str, Any]:
        """Collect newly added Gmail messages using the `historyId` feed with bounded fallback on expiry.

        On first run, `--full-rescan`, or HTTP 404 (expired `historyId`), snapshots `profile.historyId`
        before running a bounded fallback search (`fallback_query`, up to `max_results`) so messages
        arriving during backfill are never skipped. Advances `history_id` only after all fetches succeed.
        """
        profile_info = self.whoami()
        instance = mailbox_instance or str(profile_info.get("emailAddress") or "").strip() or None
        current_history_id = str(profile_info.get("historyId") or "").strip() or None

        store = cursor_store or CursorStore(bucket)
        scope_key = build_scope_key(
            GMAIL_CONNECTOR,
            instance=instance or self._scope_origin(),
            query=fallback_query or None,
            include_attachments=include_attachments,
            extra="history",
        )
        prior = None if full_rescan else store.get_cursor(GMAIL_CONNECTOR, scope_key, profile=profile)
        start_history_id = prior.history_id if prior and prior.history_id else None

        mode = "history"
        fallback_reason: str | None = None
        new_history_id = current_history_id
        target_ids: list[str] = []

        if start_history_id is None:
            mode = "fallback"
            fallback_reason = "full-rescan" if full_rescan else "initial-cursor"
        else:
            try:
                next_token: str | None = None
                seen_tokens: set[str] = set()
                seen_mids: set[str] = set()
                while True:
                    page = self.list_history(start_history_id, max_results=100, page_token=next_token)
                    for mid in page["message_ids"]:
                        if mid not in seen_mids:
                            seen_mids.add(mid)
                            target_ids.append(mid)
                    if page["history_id"]:
                        new_history_id = page["history_id"]
                    next_token = page["next_page_token"]
                    if not next_token or next_token in seen_tokens:
                        break
                    seen_tokens.add(next_token)
            except GmailHistoryExpiredError:
                mode = "fallback"
                fallback_reason = "history-expired"
                target_ids = []
                new_history_id = current_history_id

        if mode == "fallback" and max_results > 0:
            found = self.search_messages(fallback_query, max_results=max_results)
            target_ids = dedupe_nonempty_ids(item["id"] for item in found if item.get("id"))

        stored: list[StoredReceipt] = []
        observed_versions: list[str | None] = []
        skipped_count = 0
        deleted_skipped = 0
        for mid in target_ids:
            try:
                msg = self.get_message(mid)
            except EmailConnectorError as exc:
                if mode == "history" and exc.status == 404:
                    deleted_skipped += 1
                    continue
                raise
            internal_date = str(msg.get("internalDate") or "").strip() or None
            observed_versions.append(internal_date)
            raw_json = canonical_json_bytes(msg)
            prior_complete: StoredReceipt | None = None
            if not full_rescan:
                exact_hit, prior_complete = self._preflight_gmail_message(
                    bucket,
                    mid=mid,
                    msg=msg,
                    internal_date=internal_date,
                    raw_sha256=sha256_hex(raw_json),
                    instance=instance,
                    include_attachments=include_attachments,
                    floor=floor,
                )
                if exact_hit is not None:
                    stored.append(exact_hit)
                    skipped_count += 1
                    continue
            stored.append(
                self._record_gmail_message(
                    bucket,
                    mid=mid,
                    msg=msg,
                    internal_date=internal_date,
                    raw_json=raw_json,
                    instance=instance,
                    include_attachments=include_attachments,
                    prior_complete=prior_complete,
                    floor=floor,
                )
            )

        store.commit_batch(
            GMAIL_CONNECTOR,
            scope_key,
            profile=profile,
            observed_versions=observed_versions,
            stored_receipts=stored,
            skipped_count=skipped_count,
            overlap_seconds=overlap_seconds,
            history_id=new_history_id,
            seen_ids=target_ids,
            metadata={"instance": instance, "mode": mode} if instance else {"mode": mode},
        )
        return {
            "mode": mode,
            "fallback_reason": fallback_reason,
            "start_history_id": start_history_id,
            "history_id": new_history_id,
            "collected": len(stored),
            "created": sum(1 for item in stored if item.created),
            "skipped": skipped_count,
            "deleted_skipped": deleted_skipped,
            "receipts": [
                {
                    "receipt_id": item.receipt["receipt_id"],
                    "message_id": item.receipt["origin"]["upstream_id"],
                    "created": item.created,
                    "scan_completeness": item.receipt["scan_completeness"],
                    "attachments": len(item.receipt["attachments"]),
                }
                for item in stored
            ],
        }


class GmailRestClient(GmailWebAppClient):
    """Strictly read-only direct Gmail REST API v1 client (GET only; `gmail.readonly` scope)."""

    def __init__(
        self,
        *,
        token_provider: Callable[[], str],
        api_base: str = GMAIL_API_BASE,
        opener: HttpOpener | None = None,
        retries: int = 0,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        self.webapp_url = ""
        self.api_base = api_base.rstrip("/")
        self._token_provider = token_provider
        self._opener = opener
        self._retries = max(0, retries)
        self._sleep = sleeper
        self.api_calls = 0

    def _scope_origin(self) -> str:
        return self.api_base

    def _auth(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self._token_provider()}", "Accept": "application/json"}

    def _get(self, path: str, params: Mapping[str, Any] | None = None) -> Any:
        url = f"{self.api_base}/{path.lstrip('/')}"
        for attempt in range(self._retries + 1):
            self.api_calls += 1
            try:
                return http_get_json(
                    url,
                    params=params,
                    headers=self._auth(),
                    opener=self._opener,
                    timeout=60,
                    error_cls=EmailConnectorError,
                    non_json_message=f"Non-JSON response from Gmail API {path}",
                )
            except EmailConnectorError as exc:
                retryable = exc.status in GMAIL_RETRY_STATUSES or exc.status is None
                if not retryable or attempt >= self._retries:
                    raise
                self._sleep(float(min(2**attempt, GMAIL_MAX_BACKOFF_SECONDS)))
        raise AssertionError("unreachable")  # pragma: no cover

    def whoami(self) -> dict[str, Any]:
        res = self._get("/users/me/profile")
        if not isinstance(res, dict):
            raise EmailConnectorError("Unexpected profile payload from Gmail API")
        return res

    def search(self, query: str, *, max_results: int = 25, page_token: str | None = None) -> dict[str, Any]:
        res = self._get(
            "/users/me/messages",
            {
                "q": query or None,
                "maxResults": max(1, min(max_results, 100)),
                "pageToken": page_token,
            },
        )
        if not isinstance(res, dict):
            raise EmailConnectorError("Unexpected search payload from Gmail API")
        messages: list[dict[str, Any]] = []
        for entry in res.get("messages") or []:
            mid = str(entry.get("id") or "").strip()
            if not mid:
                continue
            meta = self._get(f"/users/me/messages/{mid}", {"format": "metadata"})
            headers = _gmail_headers_map(meta.get("payload") if isinstance(meta, Mapping) else None)
            messages.append(
                {
                    "id": mid,
                    "thread": str(meta.get("threadId") or entry.get("threadId") or ""),
                    "internalDate": str(meta["internalDate"]) if meta.get("internalDate") is not None else None,
                    "labels": list(meta.get("labelIds") or []),
                    "date": headers.get("date", ""),
                    "from": headers.get("from", ""),
                    "to": headers.get("to", ""),
                    "subject": headers.get("subject", ""),
                    "snippet": str(meta.get("snippet") or ""),
                }
            )
        return {
            "messages": messages,
            "next": str(res["nextPageToken"]) if res.get("nextPageToken") else None,
            "estimate": int(res.get("resultSizeEstimate") or 0),
        }

    def get_message(self, message_id: str) -> dict[str, Any]:
        raw = self._get(f"/users/me/messages/{message_id}", {"format": "full"})
        if not isinstance(raw, Mapping):
            raise EmailConnectorError(f"Unexpected message payload for {message_id}")
        return parse_gmail_api_message(
            raw,
            fetch_attachment=lambda att_id: self.get_attachment_bytes(message_id, att_id),
        )

    def get_thread(self, thread_id: str) -> list[dict[str, Any]]:
        raw = self._get(f"/users/me/threads/{thread_id}", {"format": "full"})
        if not isinstance(raw, Mapping):
            raise EmailConnectorError(f"Unexpected thread payload for {thread_id}")
        messages: list[dict[str, Any]] = []
        for entry in raw.get("messages") or []:
            if not isinstance(entry, Mapping):
                continue
            mid = str(entry.get("id") or "")
            messages.append(
                parse_gmail_api_message(
                    entry,
                    fetch_attachment=(lambda att_id, m=mid: self.get_attachment_bytes(m, att_id)) if mid else None,
                )
            )
        return messages

    def get_attachment_bytes(self, message_id: str, attachment_id: str) -> bytes:
        res = self._get(f"/users/me/messages/{message_id}/attachments/{attachment_id}")
        encoded = res.get("data") if isinstance(res, Mapping) else None
        if not isinstance(encoded, str):
            raise EmailConnectorError(f"Missing attachment data for {message_id}/{attachment_id}")
        return _decode_urlsafe_b64(encoded)

    def list_history(
        self,
        start_history_id: str,
        *,
        max_results: int = 100,
        page_token: str | None = None,
    ) -> dict[str, Any]:
        """List message IDs added since `start_history_id` via `GET /users/me/history`."""
        try:
            res = self._get(
                "/users/me/history",
                {
                    "startHistoryId": str(start_history_id),
                    "historyTypes": "messageAdded",
                    "maxResults": max(1, min(max_results, 500)),
                    "pageToken": page_token,
                },
            )
        except EmailConnectorError as exc:
            if exc.status == 404:
                raise GmailHistoryExpiredError(str(exc), status=404, detail=exc.detail) from exc
            raise
        if not isinstance(res, Mapping):
            raise EmailConnectorError("Unexpected history payload from Gmail API")
        ids: list[str] = []
        seen: set[str] = set()
        for record in res.get("history") or []:
            if not isinstance(record, Mapping):
                continue
            for added in record.get("messagesAdded") or []:
                msg = added.get("message") if isinstance(added, Mapping) else None
                mid = str(msg.get("id") or "").strip() if isinstance(msg, Mapping) else ""
                if mid and mid not in seen:
                    seen.add(mid)
                    ids.append(mid)
        return {
            "message_ids": ids,
            "history_id": str(res["historyId"]) if res.get("historyId") is not None else None,
            "next_page_token": str(res["nextPageToken"]) if res.get("nextPageToken") else None,
        }


def parse_eml_bytes(raw_bytes: bytes, *, default_id: str = "message") -> tuple[dict[str, Any], list[AttachmentInput]]:
    """Parse RFC 5322 .eml bytes into normalized message metadata and extracted binary attachments."""
    msg = email.message_from_bytes(raw_bytes, policy=email.policy.default)
    body_part = msg.get_body(preferencelist=("plain", "html"))
    body_text = ""
    if body_part is not None:
        content = body_part.get_content()
        raw_text = content if isinstance(content, str) else content.decode("utf-8", errors="replace")
        body_text = html_to_text(raw_text) if body_part.get_content_type() == "text/html" else raw_text

    attachments: list[AttachmentInput] = []
    att_names: list[str] = []
    for idx, part in enumerate(msg.iter_attachments(), start=1):
        raw_filename = part.get_filename() or f"attachment-{idx}.bin"
        safe_name = sanitize_filename(raw_filename)
        payload = part.get_payload(decode=True)
        if payload is None:
            content = part.get_content()
            payload = content.encode("utf-8") if isinstance(content, str) else bytes(content)
        mime = part.get_content_type() or guess_mime(safe_name)
        attachments.append(
            AttachmentInput(
                attachment_id=f"part-{idx}",
                filename=safe_name,
                data=payload,
                mime=mime,
            )
        )
        att_names.append(safe_name)

    msg_id_header = str(msg.get("message-id") or "").strip()
    parsed = {
        "id": default_id,
        "message_id_header": msg_id_header or None,
        "date": str(msg.get("date") or ""),
        "from": str(msg.get("from") or ""),
        "to": str(msg.get("to") or ""),
        "cc": str(msg.get("cc") or ""),
        "subject": str(msg.get("subject") or ""),
        "body": body_text,
        "attachments": att_names,
    }
    return parsed, attachments


def list_local_eml(inbox_dir: Path | str, *, limit: int = 50) -> list[dict[str, Any]]:
    root = assert_safe_storage_path(inbox_dir, error_cls=EmailConnectorError)
    if not root.is_dir():
        raise EmailConnectorError(f"Invalid .eml directory: {inbox_dir}")
    records: list[dict[str, Any]] = []
    for path in sorted(root.glob("*.eml")):
        if path.is_symlink() or not path.is_file():
            continue
        parsed, _ = parse_eml_bytes(read_regular_file_bytes(path, error_cls=EmailConnectorError), default_id=path.stem)
        records.append(parsed)
        if len(records) >= limit:
            break
    return records


def collect_local_eml(
    bucket: CollectorBucket,
    source_path: Path | str,
    *,
    system: str = "email-inbox",
    include_attachments: bool = True,
    floor: HandlingFloor = DEFAULT_FLOOR,
) -> list[StoredReceipt]:
    """Ingest a single .eml file or directory of .eml files with extracted attachments."""
    root_dir, eml_files = iter_local_source_files(
        source_path,
        glob_pattern="*.eml",
        recursive=True,
        error_cls=EmailConnectorError,
    )
    stored: list[StoredReceipt] = []
    for eml_file in eml_files:
        rel_posix = eml_file.relative_to(root_dir).as_posix()
        raw_bytes = read_regular_file_bytes(eml_file, error_cls=EmailConnectorError)
        parsed, extracted_attachments = parse_eml_bytes(raw_bytes, default_id=eml_file.stem)
        md_bytes = message_to_markdown(parsed).encode("utf-8")
        handling = detect_handling(
            md_bytes,
            mime="text/markdown",
            floor=floor,
        )
        safe_stem = sanitize_filename(eml_file.stem, fallback="message")
        stored.append(
            bucket.record(
                connector=EML_CONNECTOR,
                origin_kind="local-path",
                system=system,
                instance=None,
                upstream_id=rel_posix,
                upstream_version=None,
                locator=rel_posix,
                artifact_bytes=raw_bytes,
                artifact_filename=sanitize_filename(eml_file.name, fallback=f"{safe_stem}.eml"),
                artifact_mime="message/rfc822",
                renditions=[
                    RenditionInput(
                        role="markdown",
                        data=md_bytes,
                        filename=f"{safe_stem}.md",
                        mime="text/markdown",
                    )
                ],
                attachments=extracted_attachments if include_attachments else [],
                handling=handling,
                metadata={
                    "relative_path": rel_posix,
                    "subject": parsed["subject"],
                    "message_id_header": parsed["message_id_header"],
                },
            )
        )
    return stored
