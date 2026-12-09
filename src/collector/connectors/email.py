"""Read-only Gmail Apps Script web-app client and RFC 5322 .eml connector."""

from __future__ import annotations

import base64
import datetime as dt
import email
import email.policy
import json
import os
import re
import stat
import subprocess
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

from collector.bucket import AttachmentInput, CollectorBucket, RenditionInput, StoredReceipt
from collector.config import primary_config_dir, write_private_env_file
from collector.constants import ENV_MAIL_RCLONE_REMOTE, ENV_MAIL_WEBAPP_URL, MAIL_ENV_FILENAMES
from collector.handling import detect_handling, guess_mime, html_to_text, sanitize_filename

WEBAPP_URL_RE = re.compile(r"^https://script\.google\.com/.+/exec$")


class EmailConnectorError(RuntimeError):
    """Raised when Gmail web-app authentication, transport, or .eml parsing fails."""


def _canonical_json(payload: Any) -> bytes:
    return (json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=False) + "\n").encode("utf-8")


def _decode_urlsafe_b64(encoded: str) -> bytes:
    normalized = encoded.strip().replace("-", "+").replace("_", "/")
    padding = "=" * (-len(normalized) % 4)
    return base64.b64decode(normalized + padding)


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


def resolve_rclone_bearer_token(
    remote: str,
    *,
    runner: Callable[[list[str]], subprocess.CompletedProcess[str]] | None = None,
) -> str:
    if not remote or not re.fullmatch(r"[A-Za-z0-9._-]+", remote):
        raise EmailConnectorError(f"Invalid or missing rclone remote name: {remote!r}")
    run_cmd = runner or (lambda cmd: subprocess.run(cmd, capture_output=True, text=True, check=False, timeout=60))

    def _read_token() -> dict[str, Any]:
        proc = run_cmd(["rclone", "config", "dump"])
        if proc.returncode != 0:
            raise EmailConnectorError(f"rclone config dump failed: {proc.stderr.strip()}")
        dump = json.loads(proc.stdout)
        if remote not in dump or "token" not in dump[remote]:
            raise EmailConnectorError(f"rclone remote {remote!r} has no OAuth token")
        raw_tok = dump[remote]["token"]
        return json.loads(raw_tok) if isinstance(raw_tok, str) else dict(raw_tok)

    tok = _read_token()
    expiry_raw = str(tok.get("expiry") or "")
    if expiry_raw:
        trimmed = re.sub(r"(\.\d{6})\d+", r"\1", expiry_raw)
        expiry = dt.datetime.fromisoformat(trimmed)
        if expiry.tzinfo is None:
            expiry = expiry.replace(tzinfo=dt.UTC)
        if expiry < dt.datetime.now(dt.UTC) + dt.timedelta(minutes=2):
            refresh = run_cmd(["rclone", "lsd", f"{remote}:", "--max-depth", "1", "-q"])
            if refresh.returncode != 0:
                raise EmailConnectorError(f"Google OAuth token refresh failed. Run: rclone config reconnect {remote}:")
            tok = _read_token()
    access_token = str(tok.get("access_token") or "").strip()
    if not access_token:
        raise EmailConnectorError(f"rclone remote {remote!r} token has no access_token")
    return access_token


def save_mail_setup(
    webapp_url: str,
    *,
    rclone_remote: str | None = None,
    config_file: Path | None = None,
) -> Path:
    if not WEBAPP_URL_RE.fullmatch(webapp_url.strip()):
        raise EmailConnectorError("Gmail web-app URL must match https://script.google.com/.../exec")
    dest = config_file or (primary_config_dir() / MAIL_ENV_FILENAMES[0])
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
        opener: Callable[[urllib.request.Request, int], bytes] | None = None,
    ) -> None:
        if not webapp_url or not WEBAPP_URL_RE.fullmatch(webapp_url.strip()):
            raise EmailConnectorError(
                "Missing or invalid Gmail web-app URL (expected https://script.google.com/.../exec)"
            )
        self.webapp_url = webapp_url.strip()
        self._token_provider = token_provider
        self._opener = opener or self._default_opener

    @staticmethod
    def _default_opener(req: urllib.request.Request, timeout: int) -> bytes:
        with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
            return resp.read()

    def call(self, **params: Any) -> Any:
        clean_params = {k: v for k, v in params.items() if v is not None}
        url = f"{self.webapp_url}?{urllib.parse.urlencode(clean_params)}"
        req = urllib.request.Request(
            url,
            method="GET",
            headers={"Authorization": f"Bearer {self._token_provider()}"},
        )
        try:
            raw = self._opener(req, 120)
        except urllib.error.HTTPError as exc:
            raise EmailConnectorError(
                f"HTTP {exc.code} from Gmail web app "
                "(verify deployment access is 'Only myself' and OAuth token is active)"
            ) from exc
        except urllib.error.URLError as exc:
            raise EmailConnectorError(f"Network error calling Gmail web app: {exc.reason}") from exc

        try:
            payload = json.loads(raw.decode("utf-8"))
        except json.JSONDecodeError as exc:
            raise EmailConnectorError(
                "Gmail web app returned non-JSON (likely an unauthenticated sign-in redirect)"
            ) from exc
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
        return self.call(action="get", id=message_id)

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
        explicit_cui: bool = False,
        explicit_markings: Iterable[str] = (),
    ) -> list[StoredReceipt]:
        target_ids = list(dict.fromkeys(mid.strip() for mid in message_ids if mid.strip()))
        if query and max_results > 0:
            for item in self.search_messages(
                query,
                max_results=max_results,
                page_size=search_page_size,
                exclude_ids=set(target_ids),
            ):
                target_ids.append(str(item["id"]))

        instance = mailbox_instance
        if instance is None and target_ids:
            try:
                profile = self.whoami()
                instance = str(profile.get("emailAddress") or "") or None
            except EmailConnectorError:
                instance = None

        stored: list[StoredReceipt] = []
        for mid in target_ids:
            msg = self.get_message(mid)
            raw_json = _canonical_json(msg)
            md_bytes = message_to_markdown(msg).encode("utf-8")

            attachments: list[AttachmentInput] = []
            errors: list[str] = []
            if include_attachments:
                for idx, att in enumerate(msg.get("attachments") or [], start=1):
                    att_id = str(att.get("att") or f"att-{idx}")
                    att_name = sanitize_filename(str(att.get("name") or f"attachment-{idx}.bin"))
                    try:
                        att_bytes = self.get_attachment_bytes(mid, att_id)
                        attachments.append(
                            AttachmentInput(
                                attachment_id=att_id,
                                filename=att_name,
                                data=att_bytes,
                                mime=str(att.get("mime") or guess_mime(att_name)),
                            )
                        )
                    except EmailConnectorError as exc:
                        errors.append(f"attachment {att_id} ({att_name}): {exc}")

            handling = detect_handling(
                md_bytes,
                mime="text/markdown",
                explicit_cui=explicit_cui,
                explicit_markings=explicit_markings,
            )
            completeness = "partial" if errors else "complete"
            metadata: dict[str, Any] = {
                "message_id": mid,
                "thread_id": str(msg.get("thread") or ""),
                "subject": str(msg.get("subject") or ""),
            }
            if errors:
                metadata["errors"] = errors

            internal_date = str(msg.get("internalDate") or "").strip() or None
            stored.append(
                bucket.record(
                    connector="gmail",
                    origin_kind="declared-remote",
                    system="gmail",
                    instance=instance,
                    upstream_id=mid,
                    upstream_version=internal_date,
                    locator=f"https://mail.google.com/mail/u/0/#inbox/{mid}",
                    artifact_bytes=raw_json,
                    artifact_filename=f"gmail-{sanitize_filename(mid)}.json",
                    artifact_mime="application/json",
                    renditions=[
                        RenditionInput(
                            role="markdown",
                            data=md_bytes,
                            filename=f"gmail-{sanitize_filename(mid)}.md",
                            mime="text/markdown",
                        )
                    ],
                    attachments=attachments,
                    handling=handling,
                    metadata=metadata,
                    scan_completeness=completeness,
                )
            )
        return stored


def _read_regular_eml_bytes(path: Path) -> bytes:
    resolved = path.expanduser().absolute()
    if ".." in path.parts or any(p.is_symlink() for p in (resolved, *resolved.parents)):
        raise EmailConnectorError(f"Unsafe or symlinked .eml path refused: {path}")
    before = resolved.stat(follow_symlinks=False)
    if not stat.S_ISREG(before.st_mode):
        raise EmailConnectorError(f"Not a regular file: {path}")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(resolved, flags)
    with os.fdopen(fd, "rb") as handle:
        data = handle.read()
        after = os.fstat(handle.fileno())
    if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (
        after.st_dev,
        after.st_ino,
        len(data),
        after.st_mtime_ns,
    ):
        raise EmailConnectorError(f"Concurrent mutation detected reading {path}")
    return data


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
    root = Path(inbox_dir).expanduser().absolute()
    if not root.is_dir() or root.is_symlink():
        raise EmailConnectorError(f"Invalid .eml directory: {inbox_dir}")
    records: list[dict[str, Any]] = []
    for path in sorted(root.glob("*.eml")):
        if path.is_symlink() or not path.is_file():
            continue
        parsed, _ = parse_eml_bytes(_read_regular_eml_bytes(path), default_id=path.stem)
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
    explicit_cui: bool = False,
    explicit_markings: Iterable[str] = (),
) -> list[StoredReceipt]:
    """Ingest a single .eml file or directory of .eml files with extracted attachments."""
    target = Path(source_path).expanduser().absolute()
    if any(p.is_symlink() for p in (target, *target.parents)):
        raise EmailConnectorError(f"Refusing symlinked .eml source path: {source_path}")

    if target.is_dir():
        root_dir = target
        eml_files = sorted(p for p in target.rglob("*.eml") if p.is_file() and not p.is_symlink())
    else:
        root_dir = target.parent
        eml_files = [target]

    stored: list[StoredReceipt] = []
    for eml_file in eml_files:
        rel_posix = eml_file.relative_to(root_dir).as_posix()
        raw_bytes = _read_regular_eml_bytes(eml_file)
        parsed, extracted_attachments = parse_eml_bytes(raw_bytes, default_id=eml_file.stem)
        md_bytes = message_to_markdown(parsed).encode("utf-8")
        handling = detect_handling(
            md_bytes,
            mime="text/markdown",
            explicit_cui=explicit_cui,
            explicit_markings=explicit_markings,
        )
        safe_stem = sanitize_filename(eml_file.stem, fallback="message")
        stored.append(
            bucket.record(
                connector="eml",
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
