"""Command-line interface for The Collector."""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any, NamedTuple

from collector.backup import backup_bucket, parse_remote, restore_verify
from collector.bucket import (
    BucketError,
    CollectorBucket,
    StoredReceipt,
    assert_safe_storage_path,
    read_regular_file_bytes,
)
from collector.catalog import Catalog
from collector.changes import ack_consumer, list_changes
from collector.config import (
    ConfigError,
    load_atlassian_config,
    load_docbank_api_key,
    load_gdrive_config,
    load_mail_config,
    load_servicenow_config,
    token_provider,
)
from collector.connectors import KeepAliveHttpOpener
from collector.connectors.atlassian import (
    AtlassianClient,
    AtlassianError,
    collect_jira_xml,
    confluence_page_to_markdown,
    format_jira_row,
    jira_issue_to_markdown,
)
from collector.connectors.dropbox import DropboxError, scan_dropbox
from collector.connectors.email import (
    EmailConnectorError,
    GmailRestClient,
    GmailWebAppClient,
    collect_local_eml,
    list_local_eml,
    message_to_markdown,
    parse_eml_bytes,
    save_mail_setup,
)
from collector.connectors.gchat import (
    GchatError,
    GchatRestClient,
    collect_gchat,
    fetch_conversation_markdown,
)
from collector.connectors.gdrive import DriveClient, DriveError
from collector.connectors.gdrive_collect import collect_gdrive, collect_gdrive_changes
from collector.connectors.servicenow import ServiceNowClient, ServiceNowError, record_to_markdown
from collector.constants import (
    APP_VERSION,
    DEFAULT_OVERLAP_SECONDS,
    DOCBANK_DEFAULT_HISTORY_MODE,
    DOCBANK_DEFAULT_PARENT_PATH,
    DOCBANK_DEFAULT_POLICY_MODE,
    DOCBANK_DEFAULT_PRIMARY_MODE,
    DOCBANK_DEPRECATION,
    DOCBANK_HISTORY_MODES,
    DOCBANK_POLICY_MODES,
    DOCBANK_PRIMARY_MODES,
    ENV_DEFAULT_BUCKET,
    ENV_DOCBANK_API_KEY_FILE,
    ENV_DOCBANK_URL,
    ENV_PROFILE,
    GCHAT_DEFAULT_COLLECT_LIMIT,
    GCHAT_MAX_RETRIES,
    GCHAT_SPACE_TYPES,
    GDRIVE_COLLECTIONS,
    GDRIVE_DEFAULT_COLLECT_LIMIT,
    GDRIVE_MAX_RETRIES,
    GMAIL_MAX_RETRIES,
    GOOGLE_CHAT_READONLY_SCOPES,
    GOOGLE_DEFAULT_MAX_AGE_SECONDS,
    GOOGLE_DRIVE_READONLY_SCOPE,
    GOOGLE_GMAIL_READONLY_SCOPE,
    INVENTORY_DEFAULT_LIMIT,
    INVENTORY_PLATFORMS,
    INVENTORY_STATES,
    SCAN_COMPLETENESS,
    SERVICENOW_CHILD_TABLES,
    SERVICENOW_DEFAULT_PAGE_SIZE,
    SERVICENOW_TABLES,
    SOURCE_SCOPE_RANK,
    SOURCE_SCOPES,
)
from collector.cursors import CursorStore
from collector.docbank_client import DocbankClient, DocbankError, DocbankTransportError
from collector.docbank_legacy import adopt_legacy_checkpoint
from collector.docbank_publish import PublishError, publish_to_docbank
from collector.evidence_batch import export_evidence_batch
from collector.export import export_cohort_inbox, export_jira_ticket, export_librarian_drop
from collector.federation import (
    FederationError,
    load_peer_registry,
    locate,
    probe_peers,
    publish_manifest,
    resolve,
    sync_peers,
    validate_peers,
)
from collector.google_auth import (
    GoogleOAuthTokenProvider,
    google_health_report,
    has_google_oauth_token,
    interactive_google_login,
)
from collector.handling import HandlingFloor
from collector.instance import (
    ProfileConfig,
    init_instance,
    load_profiles_manifest,
    merge_handling_floor,
    resolve_profile,
)
from collector.inventory import InventoryError, format_item_line, get_item, list_items
from collector.inventory_scan import scan_gdrive


def _print_json(payload: Any) -> None:
    print(json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=False))


def _stored_receipt_rows(
    stored: list[StoredReceipt],
    *,
    id_field: str = "upstream_id",
    include_completeness: bool = True,
    include_version: bool = False,
    include_attachments: bool = False,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for item in stored:
        row: dict[str, Any] = {
            "receipt_id": item.receipt["receipt_id"],
            id_field: item.receipt["origin"]["upstream_id"],
            "created": item.created,
        }
        if include_version:
            row["upstream_version"] = item.receipt["origin"]["upstream_version"]
        if include_completeness:
            row["scan_completeness"] = item.receipt["scan_completeness"]
        if include_attachments:
            row["attachments"] = len(item.receipt["attachments"])
        rows.append(row)
    return rows


def _print_stored_receipts(
    stored: list[StoredReceipt],
    *,
    id_field: str = "upstream_id",
    include_completeness: bool = True,
    include_version: bool = False,
    include_attachments: bool = False,
) -> None:
    _print_json(
        _stored_receipt_rows(
            stored,
            id_field=id_field,
            include_completeness=include_completeness,
            include_version=include_version,
            include_attachments=include_attachments,
        )
    )


def _resolve_active_profile(args: argparse.Namespace, *, required: bool = False) -> ProfileConfig | None:
    explicit = (args.profile or os.environ.get(ENV_PROFILE, "")).strip()
    if not explicit and not required:
        return None
    return resolve_profile(
        explicit or None,
        instance_root=args.root,
        profiles_config=args.profiles_config,
    )


def _resolve_bucket(explicit_bucket: str | None, *, profile: ProfileConfig | None = None) -> CollectorBucket:
    if profile is not None:
        if explicit_bucket:
            candidate = assert_safe_storage_path(explicit_bucket, error_cls=ConfigError)
            if candidate != profile.bucket_dir:
                raise ConfigError(
                    f"--bucket {candidate} does not match profile {profile.name!r} bucket ({profile.bucket_dir})"
                )
        return CollectorBucket(profile.bucket_dir)
    raw = (explicit_bucket or os.environ.get(ENV_DEFAULT_BUCKET, "")).strip()
    if not raw:
        raise BucketError(f"Specify --bucket PATH, --profile NAME, or set {ENV_DEFAULT_BUCKET}")
    return CollectorBucket(Path(raw))


def _resolve_export_out(
    explicit_out: str | None,
    *,
    action: str,
    profile: ProfileConfig | None,
    receipt_id: str | None = None,
) -> tuple[Path, str | None, str | None, bool]:
    if profile is None:
        if not explicit_out:
            raise ConfigError("Specify --out DIR or --profile NAME")
        return assert_safe_storage_path(explicit_out, error_cls=ConfigError), None, None, True

    matched_consumer = next((c for c in profile.consumers if c.kind == action), None)
    if explicit_out:
        out_path = assert_safe_storage_path(explicit_out, error_cls=ConfigError)
        if out_path != profile.outbox_dir and profile.outbox_dir not in out_path.parents:
            raise ConfigError(
                f"Export --out ({out_path}) must reside inside profile {profile.name!r} "
                f"outbox_dir ({profile.outbox_dir})"
            )
    elif matched_consumer is not None:
        out_path = matched_consumer.out_dir
    elif action == "jira-ticket" and receipt_id:
        out_path = profile.outbox_dir / f"jira-ticket-{receipt_id}"
    else:
        out_path = profile.outbox_dir / action

    actor = matched_consumer.actor if matched_consumer is not None else f"collector:{profile.name}"
    reason = matched_consumer.reason if matched_consumer is not None else f"Profile export for {profile.name}"
    include_att = matched_consumer.include_attachments if matched_consumer is not None else True
    return out_path, actor, reason, include_att


def _profile_receipt_identity(profile: ProfileConfig | None) -> bool:
    """Whether the profile's librarian-drop consumer enables receipt identity descriptor fields."""
    consumer = next((c for c in profile.consumers if c.kind == "librarian-drop"), None) if profile else None
    return consumer is not None and consumer.receipt_identity


def _parent(*flags: tuple[str, dict[str, Any]]) -> argparse.ArgumentParser:
    """Build an `add_help=False` parser that sub-parsers inherit through `parents=[...]`."""
    parent = argparse.ArgumentParser(add_help=False)
    for flag, kwargs in flags:
        parent.add_argument(flag, **kwargs)
    return parent


# Instance flags default to SUPPRESS so a value parsed before the subcommand survives the sub-parser.
_ROOT_FLAGS = (
    ("--root", {"default": argparse.SUPPRESS, "help": "Instance root directory"}),
    ("--profiles-config", {"default": argparse.SUPPRESS, "help": "Path to profiles.local.json (mode 0600)"}),
)
_PROFILE_FLAG = ("--profile", {"default": argparse.SUPPRESS, "help": "Named collection profile"})
_CURSOR_STATE_FLAG = (
    "--cursor-state",
    {"help": "Optional path to cursors.json (defaults to <bucket>/state/cursors.json)"},
)
_P_ROOT = _parent(*_ROOT_FLAGS)
_P_PROFILE = _parent(*_ROOT_FLAGS, _PROFILE_FLAG)
_P_BUCKET = _parent(("--bucket", {"help": "Bucket root directory"}))
_P_RCLONE = _parent(("--rclone-remote", {"default": argparse.SUPPRESS, "help": "Override rclone OAuth remote name"}))
_P_NO_ATTACH = _parent(("--no-attachments", {"action": "store_true", "help": "Skip attachment downloads"}))
_P_HANDLING = _parent(
    ("--cui", {"action": "store_true", "help": "Mark collected items as CUI"}),
    (
        "--marking",
        {"action": "append", "default": [], "help": "Explicit handling marking (repeatable, e.g. CUI//SP-PRVCY)"},
    ),
)
_P_INCREMENTAL = _parent(
    (
        "--incremental",
        {
            "action": "store_true",
            "help": "Use persisted per-scope cursor watermark and lightweight upstream version preflight",
        },
    ),
    (
        "--full-rescan",
        {
            "action": "store_true",
            "help": "Ignore persisted watermarks and version preflight to force a full rescan",
        },
    ),
    (
        "--overlap-seconds",
        {
            "type": int,
            "default": DEFAULT_OVERLAP_SECONDS,
            "help": f"Clock-skew safety overlap window in seconds (default: {DEFAULT_OVERLAP_SECONDS})",
        },
    ),
    _CURSOR_STATE_FLAG,
)
_P_STATUS = _parent(("--connector", {"help": "Filter by connector name"}), _CURSOR_STATE_FLAG)
_CMDB_CLASS_HELP = "Allowlisted CMDB class (repeatable; required for cmdb_ci and cmdb_rel_ci)"


def _resolve_cursor_store(
    bucket: CollectorBucket | None,
    cursor_state: str | None,
    *,
    profile: ProfileConfig | None = None,
) -> CursorStore:
    if cursor_state:
        return CursorStore(bucket, state_path=Path(cursor_state))
    if bucket is None and profile is not None:
        bucket = CollectorBucket(profile.bucket_dir)
    if bucket is None:
        raise BucketError(f"Specify --bucket PATH, --profile NAME, --cursor-state PATH, or set {ENV_DEFAULT_BUCKET}")
    return CursorStore(bucket)


# Ordered sync domains: parser choices, the default set, and summary keys all derive from this tuple.
SYNC_DOMAINS = ("dropbox", "email", "jira", "confluence", "gdrive", "gchat", "servicenow", "collector")
# Domains whose summary rows report `scan_completeness`.
_SYNC_SCANNED_DOMAINS = ("email", "jira", "confluence", "servicenow", "gdrive", "gchat")

# Per-connector receipt row shapes shared by `sync` summaries and leaf `collect` output.
_GMAIL_ROWS: dict[str, Any] = {}
_EML_ROWS: dict[str, Any] = {"include_completeness": False, "include_attachments": True}
_GCHAT_ROWS: dict[str, Any] = {"include_attachments": True}
_JIRA_ROWS: dict[str, Any] = {"id_field": "key"}
_CONFLUENCE_ROWS: dict[str, Any] = {"id_field": "page_id", "include_version": True}
_SERVICENOW_ROWS: dict[str, Any] = {"id_field": "record", "include_version": True}


class CollectContext(NamedTuple):
    """`(bucket, cursor_store, floor)`, built once per CLI invocation for `sync` and leaf `collect`."""

    bucket: CollectorBucket
    cursor_store: CursorStore | None
    floor: HandlingFloor


def _collect_context(
    args: argparse.Namespace, profile: ProfileConfig | None, *, cursors: bool = True
) -> CollectContext:
    """Resolve the bucket, cursor store, and handling floor shared by every collect path.

    `sync` carries no handling or `--bucket` flags; absent arguments mean "profile floor only".
    """
    bucket = _resolve_bucket(getattr(args, "bucket", None), profile=profile)
    store = _resolve_cursor_store(bucket, getattr(args, "cursor_state", None), profile=profile) if cursors else None
    floor = merge_handling_floor(
        profile,
        explicit_cui=getattr(args, "cui", False),
        explicit_markings=getattr(args, "marking", ()),
        source_scope=getattr(args, "source_scope", None),
    )
    return CollectContext(bucket, store, floor)


def _scan_kwargs(
    args: argparse.Namespace, ctx: CollectContext, profile_name: str, *, incremental: bool
) -> dict[str, Any]:
    """Handling floor and cursor settings common to the cursor-aware connector collectors."""
    return {
        "floor": ctx.floor,
        "incremental": incremental,
        "full_rescan": args.full_rescan,
        "overlap_seconds": args.overlap_seconds,
        "profile": profile_name,
        "cursor_store": ctx.cursor_store,
    }


def _collect_gmail(
    client: GmailWebAppClient,
    ctx: CollectContext,
    args: argparse.Namespace,
    profile_name: str,
    *,
    incremental: bool,
    **scope: Any,
) -> list[StoredReceipt]:
    """Gmail collection shared by `sync` and `email collect`."""
    return client.collect_messages(
        ctx.bucket,
        include_attachments=not args.no_attachments,
        **scope,
        **_scan_kwargs(args, ctx, profile_name, incremental=incremental),
    )


def _collect_jira(
    client: AtlassianClient,
    ctx: CollectContext,
    args: argparse.Namespace,
    profile: ProfileConfig | None,
    profile_name: str,
    *,
    incremental: bool,
    **scope: Any,
) -> list[StoredReceipt]:
    """Jira collection shared by `sync` and `jira collect`; projects stay bound to the profile allowlist."""
    return client.collect_jira_issues(
        ctx.bucket,
        limit=args.limit,
        include_attachments=not args.no_attachments,
        allow_projects=profile.jira_allow_projects if profile is not None else None,
        **scope,
        **_scan_kwargs(args, ctx, profile_name, incremental=incremental),
    )


def _collect_confluence(
    client: AtlassianClient,
    ctx: CollectContext,
    args: argparse.Namespace,
    profile: ProfileConfig | None,
    profile_name: str,
    *,
    incremental: bool,
    **scope: Any,
) -> list[StoredReceipt]:
    """Confluence collection shared by `sync` and `confluence collect`; spaces stay bound to the profile allowlist."""
    return client.collect_confluence(
        ctx.bucket,
        limit=args.limit,
        include_attachments=not args.no_attachments,
        allow_spaces=profile.confluence_allow_spaces if profile is not None else None,
        **scope,
        **_scan_kwargs(args, ctx, profile_name, incremental=incremental),
    )


def _collect_and_print(
    args: argparse.Namespace,
    profile: ProfileConfig | None,
    collect: Callable[[CollectContext], list[StoredReceipt]],
    rows: dict[str, Any],
) -> None:
    """Leaf `collect` plumbing shared by Gmail, Jira, and Confluence: context, collection, receipt rows."""
    _print_stored_receipts(collect(_collect_context(args, profile)), **rows)


def _build_gmail_client(config_file: str | None, rclone_remote_override: str | None) -> GmailWebAppClient:
    cfg = load_mail_config(config_file=config_file)
    opener = KeepAliveHttpOpener()
    if not rclone_remote_override and has_google_oauth_token(required_scope=GOOGLE_GMAIL_READONLY_SCOPE):
        provider = GoogleOAuthTokenProvider(required_scopes=(GOOGLE_GMAIL_READONLY_SCOPE,))
        return GmailRestClient(token_provider=provider, opener=opener, retries=GMAIL_MAX_RETRIES)

    webapp_url = cfg.get("webapp_url")
    if not webapp_url and cfg.get("bearer_token"):
        return GmailRestClient(
            token_provider=lambda: str(cfg["bearer_token"]),
            opener=opener,
            retries=GMAIL_MAX_RETRIES,
        )
    if not webapp_url:
        raise EmailConnectorError(
            "Gmail not configured. Run: collector google login (direct Gmail API) "
            "or collector email setup <https://script.google.com/.../exec>"
        )
    if not rclone_remote_override and not cfg.get("bearer_token") and not cfg.get("rclone_remote"):
        if has_google_oauth_token():
            provider = GoogleOAuthTokenProvider()
            return GmailWebAppClient(webapp_url=webapp_url, token_provider=provider, opener=opener)
    token_fn = token_provider(
        bearer_token=cfg.get("bearer_token"),
        rclone_remote=rclone_remote_override or cfg.get("rclone_remote"),
        error_cls=EmailConnectorError,
        missing=(
            "No Gmail OAuth token source configured. Run collector google login, or set "
            "COLLECTOR_MAIL_RCLONE_REMOTE (or MAIL_RCLONE_REMOTE) or COLLECTOR_MAIL_BEARER_TOKEN."
        ),
    )
    return GmailWebAppClient(webapp_url=webapp_url, token_provider=token_fn, opener=opener)


def _build_gchat_client() -> GchatRestClient:
    """Direct Chat API client; needs a token carrying all three read-only Chat scopes."""
    if not all(has_google_oauth_token(required_scope=scope) for scope in GOOGLE_CHAT_READONLY_SCOPES):
        raise GchatError(
            "Google Chat not configured. Run: collector google login --with-chat "
            "(add --manual on WSL, SSH, or a remote host)"
        )
    provider = GoogleOAuthTokenProvider(required_scopes=GOOGLE_CHAT_READONLY_SCOPES)
    return GchatRestClient(token_provider=provider, opener=KeepAliveHttpOpener(), retries=GCHAT_MAX_RETRIES)


def _collect_gchat(
    client: GchatRestClient,
    ctx: CollectContext,
    args: argparse.Namespace,
    profile: ProfileConfig | None,
    profile_name: str,
    *,
    spaces: list[str],
    **extra: Any,
) -> list[StoredReceipt]:
    """Chat collection shared by `sync` and `gchat collect`; spaces stay bound to the profile allowlist."""
    return collect_gchat(
        client,
        ctx.bucket,
        spaces=spaces,
        allow_spaces=profile.gchat_allow_spaces if profile is not None else None,
        include_attachments=not args.no_attachments,
        limit=args.limit,
        **extra,
        **{k: v for k, v in _scan_kwargs(args, ctx, profile_name, incremental=True).items() if k != "incremental"},
    )


def _build_atlassian_client(config_file: str | None) -> AtlassianClient:
    cfg = load_atlassian_config(config_file=config_file)
    return AtlassianClient(
        base_url=str(cfg["base_url"]),
        email=str(cfg["email"]),
        token=str(cfg["token"]),
        confluence_base=cfg.get("confluence_base"),
    )


def _build_servicenow_client(config_file: str | None) -> ServiceNowClient:
    cfg = load_servicenow_config(config_file=config_file)
    return ServiceNowClient(
        base_url=str(cfg["base_url"]),
        user=cfg.get("user"),
        password=cfg.get("password"),
        bearer_token=cfg.get("bearer_token"),
    )


def _build_gdrive_client(config_file: str | None, rclone_remote_override: str | None) -> DriveClient:
    cfg = load_gdrive_config(config_file=config_file)
    opener = KeepAliveHttpOpener()
    if (
        not rclone_remote_override
        and not cfg.get("bearer_token")
        and not cfg.get("rclone_remote")
        and has_google_oauth_token(required_scope=GOOGLE_DRIVE_READONLY_SCOPE)
    ):
        provider = GoogleOAuthTokenProvider(required_scopes=(GOOGLE_DRIVE_READONLY_SCOPE,))
        return DriveClient(token_provider=provider, opener=opener, retries=GDRIVE_MAX_RETRIES)
    token_fn = token_provider(
        bearer_token=cfg.get("bearer_token"),
        rclone_remote=rclone_remote_override or cfg.get("rclone_remote"),
        error_cls=ConfigError,
        missing=(
            "No Google Drive read-only token source configured. Run collector google login, or set "
            "COLLECTOR_GDRIVE_RCLONE_REMOTE or COLLECTOR_GDRIVE_BEARER_TOKEN (gdrive.env, mode 0600)."
        ),
    )
    return DriveClient(token_provider=token_fn, opener=opener, retries=GDRIVE_MAX_RETRIES)


def _gdrive_allowed_roots(profile: ProfileConfig | None) -> list[str] | None:
    """Roots a profile may collect: exactly its `gdrive.collect_roots` (None when no profile is active)."""
    return list(profile.gdrive_collect_roots) if profile is not None else None


def _add_inventory_filters(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--platform", choices=sorted(INVENTORY_PLATFORMS), help="Filter by platform")
    parser.add_argument("--collection", help="Filter by collection (for example my-drive, shared-with-me)")
    parser.add_argument("--container", help="Filter by container (shared-drive ID, space, project)")
    parser.add_argument("--mime", help="Filter by MIME type")
    parser.add_argument("--state", choices=sorted(INVENTORY_STATES), help="observed or unobserved")
    parser.add_argument(
        "--trashed", action=argparse.BooleanOptionalAction, default=None, help="Filter by trashed state"
    )
    parser.add_argument(
        "--collected", action=argparse.BooleanOptionalAction, default=None, help="Filter by receipt presence"
    )
    parser.add_argument("--limit", type=int, default=INVENTORY_DEFAULT_LIMIT, help="Page size")
    parser.add_argument("--offset", type=int, default=0, help="Page offset")
    parser.add_argument("--include-cui", action="store_true", help="Include CUI items (authorized local audience only)")
    parser.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON")


def _inventory_filters(args: argparse.Namespace, profile: ProfileConfig | None) -> dict[str, Any]:
    return {
        "platform": args.platform,
        "collection": args.collection,
        "container": args.container,
        "mime": args.mime,
        "state": args.state,
        "trashed": args.trashed,
        "collected": args.collected,
        "profile": profile.name if profile is not None else None,
        "limit": args.limit,
        "offset": args.offset,
        "include_cui": args.include_cui,
    }


def _run_inventory(args: argparse.Namespace, profile: ProfileConfig | None) -> None:
    bucket = _resolve_bucket(args.bucket, profile=profile)
    if args.action == "scan":
        bucket.initialize()
        platforms = args.platforms or ["gdrive"]
        floor = merge_handling_floor(profile, explicit_cui=args.cui, explicit_markings=args.marking)
        report: list[dict[str, Any]] = []
        errors: list[str] = []
        if "gdrive" in platforms:
            collections = args.collection or (list(profile.gdrive_collections) if profile else [])
            try:
                client = _build_gdrive_client(args.gdrive_config, args.rclone_remote)
                report.extend(
                    scan_gdrive(
                        bucket,
                        client,
                        collections=collections,
                        drive_ids=args.drive_id,
                        allow_drives=list(profile.gdrive_allow_drives) if profile else None,
                        floor=floor,
                        profile=profile.name if profile else None,
                        full_rescan=args.full_rescan,
                        overlap_seconds=args.overlap_seconds,
                    )
                )
            except (ConfigError, DriveError, InventoryError) as exc:
                errors.append(f"gdrive: {exc}")
        _print_json({"scans": report, "errors": errors})
        if errors or any(r["scan_completeness"] != "complete" for r in report):
            raise InventoryError("inventory scan did not complete; see the report above")
        return
    include_cui = args.include_cui
    if args.action == "get":
        item = get_item(bucket, args.platform, args.item_id, include_cui=include_cui)
        if item is None:
            raise InventoryError(f"No inventory item {args.platform}:{args.item_id}")
        _print_json(item)
        return
    filters = _inventory_filters(args, profile)
    if args.action == "search":
        filters["q"] = args.query
    page = list_items(bucket, **filters)
    if args.as_json:
        _print_json(page)
        return
    for item in page["items"]:
        print(format_item_line(item))
    print(f"total={page['total']} offset={page['offset']} next_offset={page['next_offset']}")


def _register_instance_commands(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """`init-instance` and `profile`."""
    p_init_inst = sub.add_parser(
        "init-instance",
        help="Initialize private .local/ instance layout and config/profiles.local.json",
        parents=[_P_ROOT],
    )
    p_init_inst.add_argument("--instance-name", help="Logical instance name recorded in .local/instance.json")

    p_prof = sub.add_parser("profile", help="List, inspect, and validate multi-project profiles", parents=[_P_ROOT])
    prof_sub = p_prof.add_subparsers(dest="action", required=True)

    prof_sub.add_parser("list", help="List configured profiles", parents=[_P_ROOT])

    prof_show = prof_sub.add_parser("show", help="Show one profile configuration", parents=[_P_ROOT])
    prof_show.add_argument("profile_name", nargs="?", help="Profile name (defaults to default_profile)")

    prof_sub.add_parser("validate", help="Validate config/profiles.local.json", parents=[_P_ROOT])


def _register_sync_command(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """`sync`: allowlisted collection and outbox exports for a profile."""
    p_sync = sub.add_parser(
        "sync", help="Run allowlisted collection and outbox exports for a profile", parents=[_P_PROFILE]
    )
    p_sync.add_argument(
        "--connector",
        action="append",
        choices=SYNC_DOMAINS,
        default=[],
        dest="connectors",
        help="Restrict sync to specific connector(s) (repeatable)",
    )
    p_sync.add_argument("--config", help="Optional path to atlassian.env (mode 0600)")
    p_sync.add_argument("--servicenow-config", help="Optional path to servicenow.env (mode 0600)")
    p_sync.add_argument("--mail-config", help="Optional path to mail.env (mode 0600)")
    p_sync.add_argument("--gdrive-config", help="Optional path to gdrive.env (mode 0600)")
    p_sync.add_argument("--rclone-remote", help="Override rclone OAuth remote name for Gmail and Drive")
    p_sync.add_argument("--max", type=int, default=50, dest="limit", help="Maximum items per remote scope")
    p_sync.add_argument("--no-attachments", action="store_true", help="Skip attachment downloads")
    p_sync.add_argument(
        "--full-rescan",
        action="store_true",
        help="Force full rescan instead of incremental cursor sync",
    )
    p_sync.add_argument(
        "--overlap-seconds",
        type=int,
        default=DEFAULT_OVERLAP_SECONDS,
        help=f"Clock-skew safety overlap window in seconds (default: {DEFAULT_OVERLAP_SECONDS})",
    )
    p_sync.add_argument("--export", action="store_true", help="Stage configured consumer exports after collection")
    p_sync.add_argument(
        "--material-only",
        action="store_true",
        help="With --export, stage only initial/material revisions and skip trivial churn",
    )


def _register_federation_commands(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """`manifest`, `peers`, `locate`, and `resolve` (read-only federation)."""
    p_manifest = sub.add_parser(
        "manifest",
        help="Publish and print this collector's collector.manifest/v1 self-description",
        parents=[_P_PROFILE],
    )
    p_manifest.add_argument("--json", action="store_true", dest="as_json", help="Emit the full manifest JSON")

    p_peers = sub.add_parser(
        "peers",
        help="Inspect and validate federated peer collectors (read-only)",
        parents=[_P_PROFILE],
    )
    pe_sub = p_peers.add_subparsers(dest="action", required=True)
    for name, text in (
        ("list", "List declared peers"),
        ("show", "Show one peer with its published manifest"),
        ("validate", "Check locators, identity, handling floor, cycles, and depth"),
        ("probe", "Report each peer's feed position and pending events"),
    ):
        pe_parser = pe_sub.add_parser(name, help=text, parents=[_P_PROFILE])
        if name == "show":
            pe_parser.add_argument("peer_name", help="Peer name from the peers registry")

    p_locate = sub.add_parser(
        "locate",
        help="Find references to items across this collector and its peers",
        parents=[_P_PROFILE],
    )
    p_locate.add_argument("query", help="Upstream item key, receipt id, SHA-256, or text fragment")
    p_locate.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON (default)")
    p_locate.add_argument("--max-depth", type=int, default=None, help="Limit peer traversal depth")

    p_resolve = sub.add_parser(
        "resolve",
        help="Walk a receipt's via chain to the collector that retains the bytes",
        parents=[_P_PROFILE],
    )
    p_resolve.add_argument("receipt_id", help="Receipt ID (rcpt-...) in this collector")
    p_resolve.add_argument("--max-depth", type=int, default=None, help="Limit via-chain depth")


def _register_inventory_commands(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """`inventory scan|list|search|get`."""
    p_inv = sub.add_parser(
        "inventory",
        help="Read-only inventory of upstream files and their locations (metadata only)",
        parents=[_P_PROFILE],
    )
    inv_sub = p_inv.add_subparsers(dest="action", required=True)

    inv_scan = inv_sub.add_parser(
        "scan",
        help="Scan upstream platforms into index/inventory.sqlite",
        parents=[_P_BUCKET, _P_PROFILE, _P_HANDLING],
    )
    inv_scan.add_argument(
        "--platform", action="append", choices=("gdrive",), dest="platforms", help="Platform to scan (repeatable)"
    )
    inv_scan.add_argument(
        "--collection",
        action="append",
        choices=GDRIVE_COLLECTIONS,
        help="Drive collection to scan (repeatable; defaults to the profile gdrive.collections)",
    )
    inv_scan.add_argument("--drive-id", action="append", default=[], help="Shared-drive ID (repeatable)")
    inv_scan.add_argument("--gdrive-config", help="Optional path to gdrive.env (mode 0600)")
    inv_scan.add_argument("--rclone-remote", help="Override the rclone read-only OAuth remote for Drive")
    inv_scan.add_argument("--full-rescan", action="store_true", help="Ignore the changes cursor and relist everything")
    inv_scan.add_argument(
        "--overlap-seconds", type=int, default=DEFAULT_OVERLAP_SECONDS, help="Clock-skew overlap recorded in cursors"
    )

    inv_list = inv_sub.add_parser("list", help="List inventory items", parents=[_P_BUCKET, _P_PROFILE])
    _add_inventory_filters(inv_list)

    inv_search = inv_sub.add_parser(
        "search",
        help="Search inventory items by name, path, ID, container, or owner",
        parents=[_P_BUCKET, _P_PROFILE],
    )
    inv_search.add_argument("query", help="Case-insensitive text fragment")
    _add_inventory_filters(inv_search)

    inv_get = inv_sub.add_parser(
        "get",
        help="Show one inventory item by platform and durable ID",
        parents=[_P_BUCKET, _P_PROFILE],
    )
    inv_get.add_argument("platform", choices=sorted(INVENTORY_PLATFORMS))
    inv_get.add_argument("item_id", help="Durable upstream ID")
    inv_get.add_argument("--include-cui", action="store_true", help="Include CUI items (authorized audience only)")
    inv_get.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON (default)")


def _register_bucket_commands(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """`bucket ...`, including `bucket status`."""
    p_bucket = sub.add_parser("bucket", help="Initialize, inspect, and verify a collector bucket", parents=[_P_PROFILE])
    b_sub = p_bucket.add_subparsers(dest="action", required=True)

    b_sub.add_parser("init", help="Initialize a private content-addressed bucket", parents=[_P_BUCKET, _P_PROFILE])

    b_list = b_sub.add_parser("list", help="List receipts in a bucket", parents=[_P_BUCKET, _P_PROFILE])
    b_list.add_argument("--connector", help="Filter by connector name")
    b_list.add_argument("--system", help="Filter by origin.system")
    b_list.add_argument("--latest-only", action="store_true", help="Return only the latest receipt per upstream item")

    b_show = b_sub.add_parser("show", help="Show one collector.receipt/v1 JSON record", parents=[_P_BUCKET, _P_PROFILE])
    b_show.add_argument("receipt_id", help="Receipt ID (rcpt-...)")

    b_sub.add_parser(
        "verify",
        help="Verify all receipts and SHA-256 blobs in a bucket",
        parents=[_P_BUCKET, _P_PROFILE],
    )

    b_sub.add_parser(
        "reindex",
        help="Rebuild the disposable SQLite lookup catalog (index/catalog.sqlite) from receipts",
        parents=[_P_BUCKET, _P_PROFILE],
    )

    b_query = b_sub.add_parser(
        "query",
        help="Query receipts through the SQLite lookup catalog",
        parents=[_P_BUCKET, _P_PROFILE],
    )
    b_query.add_argument("--connector", help="Filter by connector name")
    b_query.add_argument("--system", help="Filter by origin.system")
    b_query.add_argument("--upstream-key", help="Filter by 24-hex upstream key")
    b_query.add_argument("--upstream-id", help="Filter by origin.upstream_id")
    b_query.add_argument("--cui", action=argparse.BooleanOptionalAction, default=None, help="Filter by handling.cui")
    b_query.add_argument("--marking", help="Filter by one handling marking")
    b_query.add_argument("--source-scope", choices=sorted(SOURCE_SCOPES), help="Filter by handling.source_scope")
    b_query.add_argument("--scan-completeness", choices=sorted(SCAN_COMPLETENESS), help="Filter by completeness")
    b_query.add_argument("--since", help="Earliest observed_at (YYYY-MM-DDTHH:MM:SSZ, inclusive)")
    b_query.add_argument("--until", help="Latest observed_at (YYYY-MM-DDTHH:MM:SSZ, inclusive)")
    b_query.add_argument("--latest-only", action="store_true", help="Return only the latest receipt per upstream item")
    b_query.add_argument(
        "--no-rebuild", action="store_true", help="Fail instead of rebuilding a missing or stale catalog"
    )

    b_sub.add_parser(
        "check-index",
        help="Assert parity between receipts/ and the SQLite catalog (exit 1 on mismatch)",
        parents=[_P_BUCKET, _P_PROFILE],
    )
    b_backup = b_sub.add_parser(
        "backup",
        help="Non-destructively copy blobs, receipts, and a hashed snapshot manifest to an off-host remote",
        parents=[_P_BUCKET, _P_PROFILE],
    )
    b_backup.add_argument(
        "--remote", required=True, help="Local directory or s3://bucket/prefix (one prefix per profile)"
    )
    b_backup.add_argument("--kms-key-id", help="SSE-KMS key id/ARN for s3:// uploads")

    b_restore = b_sub.add_parser(
        "restore-verify",
        help="Restore a snapshot into an isolated private directory and verify every byte",
        parents=[_P_BUCKET, _P_PROFILE],
    )
    b_restore.add_argument("--remote", required=True, help="Local directory or s3://bucket/prefix")
    b_restore.add_argument("--dest", required=True, help="New or empty directory to restore into (kept for inspection)")
    b_restore.add_argument("--snapshot", help="Snapshot id (default: latest complete snapshot)")
    b_restore.add_argument("--expect-manifest-sha256", help="Pinned manifest SHA-256 printed by 'bucket backup'")

    b_sub.add_parser(
        "status",
        help="Report per-scope watch watermarks and sync lag",
        parents=[_P_BUCKET, _P_PROFILE, _P_STATUS],
    )


def _register_status_command(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Top-level `status`; shares its shape and `_run_status_domain` with `bucket status`."""
    sub.add_parser(
        "status",
        help="Report per-scope watch watermarks and sync lag",
        parents=[_P_BUCKET, _P_PROFILE, _P_STATUS],
    )


def _register_dropbox_command(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """`dropbox scan`."""
    p_drop = sub.add_parser("dropbox", help="Local file dropbox (human-dropbox) intake", parents=[_P_PROFILE])
    d_sub = p_drop.add_subparsers(dest="action", required=True)

    d_scan = d_sub.add_parser(
        "scan",
        help="Scan a local dropbox folder into the bucket",
        parents=[_P_BUCKET, _P_PROFILE, _P_HANDLING],
    )
    d_scan.add_argument("dropbox_dir", help="Local directory to scan")
    d_scan.add_argument("--system", default="human-dropbox", help="Origin system label (default: human-dropbox)")
    d_scan.add_argument(
        "--source-scope",
        default=None,
        choices=("restricted", "internal", "public"),
        help="Default handling source_scope (default: profile scope or restricted)",
    )


def _register_google_commands(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """`google login` and `google status`: shared read-only Google OAuth client and unified health check."""
    p_google = sub.add_parser(
        "google",
        help="Shared read-only Google OAuth (Drive, Gmail, Chat) login and unified health status",
        parents=[_P_PROFILE],
    )
    g_sub = p_google.add_subparsers(dest="action", required=True)

    g_login = g_sub.add_parser(
        "login",
        help="Sign in once with read-only Google OAuth scopes (drive.readonly, gmail.readonly)",
        parents=[_P_PROFILE],
    )
    g_login.add_argument(
        "--credentials",
        help="Path to 0600 Google OAuth client JSON (default: ~/.config/the_collector/google-oauth.json)",
    )
    g_login.add_argument(
        "--token",
        help="Path to write 0600 Google OAuth token JSON (default: ~/.config/the_collector/google-token.json)",
    )
    g_login.add_argument(
        "--scope",
        action="append",
        default=[],
        dest="scopes",
        help="Read-only scope to request (repeatable: drive.readonly, gmail.readonly; default: both)",
    )
    g_login.add_argument(
        "--no-browser",
        action="store_true",
        help="Print the authorization URL instead of launching a local browser",
    )
    g_login.add_argument(
        "--with-chat",
        action="store_true",
        help="Also request the three read-only Google Chat scopes (spaces, messages, memberships)",
    )
    g_login.add_argument(
        "--manual",
        action="store_true",
        help="For WSL, SSH, and remote hosts: print the URL, then paste the redirected 127.0.0.1 URL back "
        "(no local listener or browser)",
    )

    g_status = g_sub.add_parser(
        "status",
        help="Report unified ok / stale / needs-login health for Google Drive and Gmail",
        parents=[_P_BUCKET, _P_PROFILE],
    )
    g_status.add_argument("--token", help="Path to 0600 Google OAuth token JSON")
    g_status.add_argument(*_CURSOR_STATE_FLAG[:1], **_CURSOR_STATE_FLAG[1])
    g_status.add_argument(
        "--max-age-minutes",
        type=int,
        default=GOOGLE_DEFAULT_MAX_AGE_SECONDS // 60,
        help="Maximum cursor age in minutes before a source is marked stale (default: 60)",
    )


def _register_gdrive_command(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """`gdrive collect`."""
    p_gdrive = sub.add_parser(
        "gdrive", help="Read-only Google Drive collection (folders and shared drives)", parents=[_P_PROFILE]
    )
    g_sub = p_gdrive.add_subparsers(dest="action", required=True)
    g_collect = g_sub.add_parser(
        "collect",
        help="Collect files under approved folders or shared drives into the bucket",
        parents=[_P_BUCKET, _P_PROFILE, _P_HANDLING],
    )
    g_collect.add_argument("--folder", action="append", default=[], dest="roots", help="Drive folder ID (repeatable)")
    g_collect.add_argument("--drive-id", action="append", default=[], dest="roots", help="Shared-drive ID (repeatable)")
    g_collect.add_argument(
        "--max",
        type=int,
        default=GDRIVE_DEFAULT_COLLECT_LIMIT,
        dest="limit",
        help=f"Maximum files per run (default: {GDRIVE_DEFAULT_COLLECT_LIMIT})",
    )
    g_collect.add_argument("--gdrive-config", help="Optional path to gdrive.env (mode 0600)")
    g_collect.add_argument("--rclone-remote", help="Override the rclone read-only OAuth remote for Drive")
    g_collect.add_argument(
        "--changes",
        action="store_true",
        help="Poll the Drive changes feed and collect only changes under the approved roots "
        "(first run, expired token or --full-rescan: one full listing)",
    )
    g_collect.add_argument(
        "--full-rescan", action="store_true", help="With --changes, list every approved root instead of the feed"
    )
    g_collect.add_argument(
        "--retry-omitted",
        action="store_true",
        help="Request again each Google Doc whose current version Drive refused to export for size "
        "(see `export_omissions` in the report)",
    )
    g_collect.add_argument(*_CURSOR_STATE_FLAG[:1], **_CURSOR_STATE_FLAG[1])


def _register_gchat_command(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """`gchat spaces|get|collect`."""
    p_chat = sub.add_parser("gchat", help="Read-only Google Chat connector (spaces and threads)", parents=[_P_PROFILE])
    c_sub = p_chat.add_subparsers(dest="action", required=True)

    c_spaces = c_sub.add_parser(
        "spaces", help="List accessible spaces and whether the active profile allows them", parents=[_P_PROFILE]
    )
    c_spaces.add_argument("--max", type=int, default=100, dest="limit")
    c_spaces.add_argument("--type", choices=GCHAT_SPACE_TYPES, dest="space_type", help="Only this space type")
    c_spaces.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON")

    c_get = c_sub.add_parser(
        "get",
        help="Print a thread (spaces/<id>/threads/<id>) or a space's recent messages as Markdown",
        parents=[_P_PROFILE],
    )
    c_get.add_argument("target", help="spaces/<id>/threads/<id> or spaces/<id>")
    c_get.add_argument("--max", type=int, default=25, dest="limit", help="Messages shown for a space (newest)")

    c_collect = c_sub.add_parser(
        "collect",
        help="Collect conversations (threads, or UTC days in unthreaded spaces) into the bucket",
        parents=[_P_BUCKET, _P_PROFILE, _P_NO_ATTACH, _P_HANDLING],
    )
    c_collect.add_argument(
        "--space",
        action="append",
        default=[],
        dest="spaces",
        help="spaces/<id> (repeatable; default: gchat.allow_spaces)",
    )
    c_collect.add_argument("--since", help="Collect messages created after this ISO-8601 time")
    c_collect.add_argument(
        "--full-rescan", action="store_true", help="Ignore the stored watermark and relist each space"
    )
    c_collect.add_argument(
        "--overlap-seconds",
        type=int,
        default=DEFAULT_OVERLAP_SECONDS,
        help=f"Clock-skew safety overlap window in seconds (default: {DEFAULT_OVERLAP_SECONDS})",
    )
    c_collect.add_argument(
        "--max",
        type=int,
        default=GCHAT_DEFAULT_COLLECT_LIMIT,
        dest="limit",
        help=f"Maximum new messages read per space per run (default: {GCHAT_DEFAULT_COLLECT_LIMIT})",
    )
    c_collect.add_argument(*_CURSOR_STATE_FLAG[:1], **_CURSOR_STATE_FLAG[1])


def _register_email_commands(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """`email ...`: Gmail web app and local `.eml` files."""
    p_email = sub.add_parser("email", help="Read-only Gmail web app and .eml file connector", parents=[_P_PROFILE])
    p_email.add_argument("--config", help="Optional path to mail.env (mode 0600)")
    p_email.add_argument("--rclone-remote", help="Override rclone OAuth remote name")
    e_sub = p_email.add_subparsers(dest="action", required=True)

    e_setup = e_sub.add_parser(
        "setup", help="Save Gmail Apps Script /exec URL and verify whoami", parents=[_P_PROFILE, _P_RCLONE]
    )
    e_setup.add_argument("webapp_url", help="https://script.google.com/.../exec URL")

    e_sub.add_parser("whoami", help="Verify read-only Gmail profile", parents=[_P_PROFILE, _P_RCLONE])

    e_search = e_sub.add_parser("search", help="Search Gmail messages", parents=[_P_PROFILE, _P_RCLONE])
    e_search.add_argument("query", help="Gmail search query")
    e_search.add_argument("--max", type=int, default=25, dest="limit")

    e_get = e_sub.add_parser("get", help="Print a Gmail message as Markdown", parents=[_P_PROFILE, _P_RCLONE])
    e_get.add_argument("message_id", help="Gmail message ID")

    e_thread = e_sub.add_parser("thread", help="Print a Gmail thread as Markdown", parents=[_P_PROFILE, _P_RCLONE])
    e_thread.add_argument("thread_id", help="Gmail thread ID")

    e_collect = e_sub.add_parser(
        "collect",
        help="Collect Gmail messages and attachments into the bucket",
        parents=[_P_BUCKET, _P_PROFILE, _P_NO_ATTACH, _P_HANDLING, _P_INCREMENTAL, _P_RCLONE],
    )
    e_collect.add_argument("--id", action="append", default=[], dest="message_ids", help="Message ID (repeatable)")
    e_collect.add_argument("--query", help="Gmail query to collect (or fallback query when using --history)")
    e_collect.add_argument(
        "--history",
        action="store_true",
        help="Poll the Gmail historyId feed incrementally (falls back to bounded --query on first run or expiry)",
    )
    e_collect.add_argument("--max", type=int, default=25, dest="limit")

    e_eml_list = e_sub.add_parser("eml-list", help="List local .eml files in a directory", parents=[_P_PROFILE])
    e_eml_list.add_argument("inbox_dir", help="Directory containing .eml files")
    e_eml_list.add_argument("--max", type=int, default=50, dest="limit")

    e_eml_get = e_sub.add_parser("eml-get", help="Render one local .eml file as Markdown", parents=[_P_PROFILE])
    e_eml_get.add_argument("eml_path", help="Path to .eml file")

    e_eml_collect = e_sub.add_parser(
        "eml-collect",
        help="Collect local .eml file(s) and attachments into the bucket",
        parents=[_P_BUCKET, _P_PROFILE, _P_NO_ATTACH, _P_HANDLING],
    )
    e_eml_collect.add_argument("source_path", help=".eml file or directory")
    e_eml_collect.add_argument("--system", default="email-inbox", help="Origin system label")


def _register_jira_commands(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """`jira ...`."""
    p_jira = sub.add_parser("jira", help="Read-only Jira REST and XML export connector", parents=[_P_PROFILE])
    p_jira.add_argument("--config", help="Optional path to atlassian.env (mode 0600)")
    j_sub = p_jira.add_subparsers(dest="action", required=True)

    j_sub.add_parser("whoami", help="Verify Atlassian account identity", parents=[_P_PROFILE])

    j_sub.add_parser("mine", help="List unresolved issues assigned to the current user", parents=[_P_PROFILE])

    j_search = j_sub.add_parser("search", help="Search Jira issues with JQL", parents=[_P_PROFILE])
    j_search.add_argument("jql", help="JQL query string")
    j_search.add_argument("--max", type=int, default=50, dest="limit")

    j_get = j_sub.add_parser("get", help="Print a Jira issue as Markdown", parents=[_P_PROFILE])
    j_get.add_argument("key", help="Issue key (e.g. PROJ-123)")

    j_collect = j_sub.add_parser(
        "collect",
        help="Collect Jira issues and attachments into the bucket",
        parents=[_P_BUCKET, _P_PROFILE, _P_NO_ATTACH, _P_HANDLING, _P_INCREMENTAL],
    )
    j_collect.add_argument("--key", action="append", default=[], dest="keys", help="Issue key (repeatable)")
    j_collect.add_argument("--jql", help="JQL query to collect")
    j_collect.add_argument("--max", type=int, default=50, dest="limit")

    j_xml = j_sub.add_parser(
        "collect-xml",
        help="Collect local Jira single-issue RSS/XML export(s)",
        parents=[_P_BUCKET, _P_PROFILE, _P_HANDLING],
    )
    j_xml.add_argument("source_path", help="XML file or directory")


def _register_confluence_commands(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """`confluence ...`."""
    p_conf = sub.add_parser(
        "confluence", help="Read-only Confluence REST space and page connector", parents=[_P_PROFILE]
    )
    p_conf.add_argument("--config", help="Optional path to atlassian.env (mode 0600)")
    c_sub = p_conf.add_subparsers(dest="action", required=True)

    c_spaces = c_sub.add_parser("spaces", help="List accessible Confluence spaces", parents=[_P_PROFILE])
    c_spaces.add_argument("--max", type=int, default=50, dest="limit")

    c_search = c_sub.add_parser("search", help="Search Confluence pages with CQL", parents=[_P_PROFILE])
    c_search.add_argument("cql", help="CQL query string")
    c_search.add_argument("--max", type=int, default=50, dest="limit")

    c_get = c_sub.add_parser("get", help="Print a Confluence page as Markdown", parents=[_P_PROFILE])
    c_get.add_argument("page_id", help="Numeric Confluence page ID")

    c_collect = c_sub.add_parser(
        "collect",
        help="Collect Confluence pages and attachments into the bucket",
        parents=[_P_BUCKET, _P_PROFILE, _P_NO_ATTACH, _P_HANDLING, _P_INCREMENTAL],
    )
    c_collect.add_argument(
        "--page-id", action="append", default=[], dest="page_ids", help="Numeric page ID (repeatable)"
    )
    c_collect.add_argument("--space", dest="space_key", help="Collect pages in a Confluence space key")
    c_collect.add_argument("--cql", help="Collect pages matching CQL")
    c_collect.add_argument("--max", type=int, default=50, dest="limit")


def _register_servicenow_commands(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """`servicenow search|get|collect`."""
    p_snow = sub.add_parser(
        "servicenow", help="Read-only ServiceNow Table API connector (tickets, knowledge, CMDB)", parents=[_P_PROFILE]
    )
    p_snow.add_argument("--config", help="Optional path to servicenow.env (mode 0600)")
    n_sub = p_snow.add_subparsers(dest="action", required=True)

    n_search = n_sub.add_parser("search", help="List records of an allowed table (keyset-paged)", parents=[_P_PROFILE])
    n_search.add_argument("table", choices=SERVICENOW_TABLES)
    n_search.add_argument("--query", help="Encoded query (AND-ed conditions only)")
    n_search.add_argument("--max", type=int, default=50, dest="limit")
    n_search.add_argument("--include-drafts", action="store_true", help="Include unpublished knowledge articles")
    n_search.add_argument("--cmdb-class", action="append", default=[], dest="cmdb_classes", help=_CMDB_CLASS_HELP)

    n_get = n_sub.add_parser("get", help="Print one record as Markdown", parents=[_P_PROFILE])
    n_get.add_argument("table", choices=SERVICENOW_TABLES)
    n_get.add_argument("sys_id", help="32-character record sys_id")
    n_get.add_argument("--include-drafts", action="store_true", help="Allow an unpublished knowledge article")
    n_get.add_argument("--cmdb-class", action="append", default=[], dest="cmdb_classes", help=_CMDB_CLASS_HELP)

    n_collect = n_sub.add_parser(
        "collect",
        help="Collect records into the bucket",
        parents=[_P_BUCKET, _P_PROFILE, _P_HANDLING, _P_INCREMENTAL],
    )
    n_collect.add_argument("table", choices=SERVICENOW_TABLES)
    n_collect.add_argument("--sys-id", action="append", default=[], dest="sys_ids", help="Record sys_id (repeatable)")
    n_collect.add_argument("--query", help="Encoded query (AND-ed conditions only)")
    n_collect.add_argument("--max", type=int, default=SERVICENOW_DEFAULT_PAGE_SIZE, dest="limit")
    n_collect.add_argument(
        "--all",
        action="store_true",
        dest="unbounded",
        help="Scan the whole scope with no --max budget (a complete full scan can report unobserved records)",
    )
    n_collect.add_argument("--page-size", type=int, default=SERVICENOW_DEFAULT_PAGE_SIZE)
    n_collect.add_argument("--include-drafts", action="store_true", help="Include unpublished knowledge articles")
    n_collect.add_argument("--cmdb-class", action="append", default=[], dest="cmdb_classes", help=_CMDB_CLASS_HELP)
    n_collect.add_argument(
        "--child-table",
        action="append",
        default=[],
        choices=SERVICENOW_CHILD_TABLES,
        dest="child_tables",
        help="Also read this child table for each ticket (repeatable; with a profile, list it in allow_tables)",
    )


def _register_changes_commands(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """`changes list|ack`."""
    p_changes = sub.add_parser(
        "changes", help="Inspect append-only change feed and manage consumer cursors", parents=[_P_PROFILE]
    )
    ch_sub = p_changes.add_subparsers(dest="action", required=True)

    ch_list = ch_sub.add_parser("list", help="List append-only change events", parents=[_P_BUCKET, _P_PROFILE])
    ch_list.add_argument("--since-seq", type=int, default=None, help="Only events with seq > N")
    ch_list.add_argument("--consumer", help="Read starting cursor from state/consumers/<consumer>.json")
    ch_list.add_argument(
        "--material-only",
        action="store_true",
        help="Exclude trivial and identical revisions",
    )
    ch_list.add_argument("--connector", help="Filter by connector name")
    ch_list.add_argument("--system", help="Filter by origin.system")
    ch_list.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON array")

    ch_ack = ch_sub.add_parser("ack", help="Advance consumer cursor to sequence N", parents=[_P_BUCKET, _P_PROFILE])
    ch_ack.add_argument("--consumer", required=True, help="Consumer name (e.g. falcon-librarian, engineer)")
    ch_ack.add_argument("--seq", required=True, type=int, help="Acknowledge through sequence number N")


def _register_docbank_exports(x_sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """`export docbank` and `export docbank-adopt`."""
    x_docbank = x_sub.add_parser(
        "docbank",
        help=f"({DOCBANK_DEPRECATION}) Publish retained items into a docbank vault over its public HTTP API "
        "(generic; not the Librarian drop)",
        parents=[_P_BUCKET, _P_PROFILE],
    )
    x_docbank.add_argument("--consumer", required=True, help="Publisher name; keeps the cursor and per-file state")
    x_docbank.add_argument("--url", help=f"Vault API base URL (or {ENV_DOCBANK_URL[0]})")
    x_docbank.add_argument(
        "--api-key-file", help=f"0600 file holding the vault API key (or {ENV_DOCBANK_API_KEY_FILE[0]})"
    )
    x_docbank.add_argument("--parent-path", default=DOCBANK_DEFAULT_PARENT_PATH, help="Vault folder to publish under")
    x_docbank.add_argument(
        "--target-source-scope",
        choices=sorted(SOURCE_SCOPES, key=SOURCE_SCOPE_RANK.__getitem__),
        required=True,
        help="Declared handling floor of the target vault: the strongest source_scope it may hold",
    )
    x_docbank.add_argument("--target-cui", action="store_true", help="The target vault may hold CUI")
    x_docbank.add_argument(
        "--target-marking",
        action="append",
        default=[],
        help="Marking the target vault may hold (repeatable); receipts with other markings are refused",
    )
    x_docbank.add_argument(
        "--on-policy-violation",
        choices=DOCBANK_POLICY_MODES,
        default=DOCBANK_DEFAULT_POLICY_MODE,
        help="A receipt above a handling floor: refuse the whole window (default) or hold that item and publish "
        "the rest (durable record; reconsidered on every run)",
    )
    x_docbank.add_argument("--from-seq", type=int, default=None, help="First change seq (replay; never acknowledges)")
    x_docbank.add_argument("--to-seq", type=int, default=None, help="Last change seq (replay; never acknowledges)")
    x_docbank.add_argument(
        "--primary-mode",
        choices=DOCBANK_PRIMARY_MODES,
        default=DOCBANK_DEFAULT_PRIMARY_MODE,
        help="prose (default): the Markdown/prose file; original: the retained original artifact bytes",
    )
    x_docbank.add_argument(
        "--history",
        choices=DOCBANK_HISTORY_MODES,
        default=DOCBANK_DEFAULT_HISTORY_MODE,
        help="latest (default): the newest event per item in the window; all: replay every eligible material "
        "revision in change-feed order (one mode per consumer)",
    )
    x_docbank.add_argument("--dry-run", action="store_true", help="Reconcile with the vault and report; write nothing")

    x_adopt = x_sub.add_parser(
        "docbank-adopt",
        help=f"({DOCBANK_DEPRECATION}) Verify a legacy publisher checkpoint against the vault and adopt it as native "
        "docbank state "
        "(preflight by default; never writes to the vault)",
        parents=[_P_BUCKET, _P_PROFILE],
    )
    x_adopt.add_argument("--consumer", required=True, help="New native publisher name that adopts the checkpoint")
    x_adopt.add_argument("--checkpoint", required=True, help="Legacy SQLite checkpoint (opened read-only)")
    x_adopt.add_argument("--url", help=f"Vault API base URL (or {ENV_DOCBANK_URL[0]})")
    x_adopt.add_argument(
        "--api-key-file", help=f"0600 file holding the vault API key (or {ENV_DOCBANK_API_KEY_FILE[0]})"
    )
    x_adopt.add_argument("--parent-path", default=DOCBANK_DEFAULT_PARENT_PATH, help="Vault folder to publish under")
    x_adopt.add_argument(
        "--target-source-scope",
        choices=sorted(SOURCE_SCOPES, key=SOURCE_SCOPE_RANK.__getitem__),
        required=True,
        help="Declared handling floor of the target vault (used to plan the first native run)",
    )
    x_adopt.add_argument("--target-cui", action="store_true", help="The target vault may hold CUI")
    x_adopt.add_argument("--target-marking", action="append", default=[], help="Marking the vault may hold")
    x_adopt.add_argument("--on-policy-violation", choices=DOCBANK_POLICY_MODES, default=DOCBANK_DEFAULT_POLICY_MODE)
    x_adopt.add_argument("--primary-mode", choices=DOCBANK_PRIMARY_MODES, default=DOCBANK_DEFAULT_PRIMARY_MODE)
    x_adopt.add_argument(
        "--apply", action="store_true", help="Record the verified checkpoint as native state (default: preflight)"
    )


def _register_ticket_exports(x_sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """`export jira-ticket` and `export evidence-batch`."""
    x_ticket = x_sub.add_parser(
        "jira-ticket",
        help="Export normalized Jira ticket JSON + receipt for The Engineer",
        parents=[_P_BUCKET, _P_PROFILE],
    )
    x_ticket.add_argument("--receipt", required=False, dest="receipt_id", help="Receipt ID (rcpt-...)")
    x_ticket.add_argument("--out", required=False, help="Destination private directory")
    x_ticket.add_argument(
        "--material-only",
        action="store_true",
        help="Skip trivial revisions and export only material ticket updates",
    )
    x_ticket.add_argument("--consumer", help="Consumer cursor name for incremental Jira ticket export")
    x_ticket.add_argument("--since-seq", type=int, default=None, help="Export tickets changed after seq N")

    x_batch = x_sub.add_parser(
        "evidence-batch",
        help="Stage a profile-scoped, replayable collector.batch/v1 evidence batch (all revisions) for Silver intake",
        parents=[_P_BUCKET, _P_PROFILE],
    )
    x_batch.add_argument("--out", required=False, help="Destination directory inside the profile outbox")
    x_batch.add_argument("--consumer", required=True, help="Consumer name (e.g. the_librarian)")
    x_batch.add_argument("--from-seq", type=int, default=None, help="First change seq (default: acked seq + 1)")
    x_batch.add_argument("--to-seq", type=int, default=None, help="Last change seq (default: latest seq)")
    x_batch.add_argument("--connector", help="Optional connector filter")
    x_batch.add_argument("--system", help="Optional system filter")


def _register_export_commands(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """`export ...`: staging exports for The Librarian and The Engineer."""
    p_exp = sub.add_parser("export", help="Stage local exports for The Librarian or The Engineer", parents=[_P_PROFILE])
    x_sub = p_exp.add_subparsers(dest="action", required=True)

    x_drop = x_sub.add_parser(
        "librarian-drop",
        help="Export a .librarian-drop folder with .submission.json descriptors",
        parents=[_P_BUCKET, _P_PROFILE],
    )
    x_drop.add_argument("--actor", default=None, help="Actor recorded in Librarian descriptors")
    x_drop.add_argument("--reason", default=None, help="Submission reason")
    x_drop.add_argument(
        "--receipt-identity",
        action="store_true",
        help="Add collector_receipt_id, upstream_key, origin.upstream_id and origin.instance to new descriptors "
        "(only for a Librarian reader that accepts them; default output is plain v1)",
    )

    x_cohort = x_sub.add_parser(
        "cohort-inbox",
        help="Export a deterministic --inbox cohort tree for The Librarian",
        parents=[_P_BUCKET, _P_PROFILE],
    )
    for x_parser in (x_drop, x_cohort):
        x_parser.add_argument("--out", required=False, help="Destination export directory")
        x_parser.add_argument("--connector", help="Optional connector filter")
        x_parser.add_argument("--system", help="Optional system filter")
        x_parser.add_argument("--no-attachments", action="store_true", help="Exclude attachments")
        x_parser.add_argument(
            "--material-only",
            action="store_true",
            help="Stage only initial/material revisions and skip trivial churn",
        )
        x_parser.add_argument("--consumer", help="Optional consumer cursor/state name")

    _register_docbank_exports(x_sub)
    _register_ticket_exports(x_sub)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="collector",
        description=(
            "Read-only external source connectors and content-addressed provenance bucket (collector.receipt/v1)."
        ),
    )
    parser.add_argument("--version", action="version", version=f"collector {APP_VERSION}")
    parser.add_argument("--root", help="Instance root directory")
    parser.add_argument("--profile", help="Named collection profile from config/profiles.local.json")
    parser.add_argument("--profiles-config", help="Path to profiles.local.json (mode 0600)")
    sub = parser.add_subparsers(dest="domain", required=True)

    _register_instance_commands(sub)
    _register_sync_command(sub)
    _register_federation_commands(sub)
    _register_inventory_commands(sub)
    _register_bucket_commands(sub)
    _register_status_command(sub)
    _register_dropbox_command(sub)
    _register_google_commands(sub)
    _register_gdrive_command(sub)
    _register_gchat_command(sub)
    _register_email_commands(sub)
    _register_jira_commands(sub)
    _register_confluence_commands(sub)
    _register_servicenow_commands(sub)
    _register_changes_commands(sub)
    _register_export_commands(sub)
    return parser


def _run_docbank_export(args: argparse.Namespace, profile: ProfileConfig | None) -> dict[str, Any]:
    if profile is None:
        raise ConfigError("export docbank requires --profile NAME (or COLLECTOR_PROFILE)")
    url = (args.url or _first_env(ENV_DOCBANK_URL) or "").strip()
    key_file = args.api_key_file or _first_env(ENV_DOCBANK_API_KEY_FILE)
    if not url or not key_file:
        raise ConfigError(
            f"export docbank requires --url and --api-key-file (or {ENV_DOCBANK_URL[0]} and "
            f"{ENV_DOCBANK_API_KEY_FILE[0]})"
        )
    target = HandlingFloor(args.target_source_scope, bool(args.target_cui), tuple(sorted(set(args.target_marking))))
    try:
        client = DocbankClient(url, load_docbank_api_key(key_file))
        return publish_to_docbank(
            _resolve_bucket(args.bucket, profile=profile),
            client,
            profile=profile,
            consumer=args.consumer,
            target_floor=target,
            parent_path=args.parent_path,
            from_seq=args.from_seq,
            to_seq=args.to_seq,
            dry_run=args.dry_run,
            primary_mode=args.primary_mode,
            on_policy_violation=args.on_policy_violation,
            history=args.history,
        )
    except (DocbankError, DocbankTransportError) as exc:
        raise PublishError(str(exc)) from exc


def _run_docbank_adopt(args: argparse.Namespace, profile: ProfileConfig | None) -> dict[str, Any]:
    if profile is None:
        raise ConfigError("export docbank-adopt requires --profile NAME (or COLLECTOR_PROFILE)")
    url = (args.url or _first_env(ENV_DOCBANK_URL) or "").strip()
    key_file = args.api_key_file or _first_env(ENV_DOCBANK_API_KEY_FILE)
    if not url or not key_file:
        raise ConfigError(
            f"export docbank-adopt requires --url and --api-key-file (or {ENV_DOCBANK_URL[0]} and "
            f"{ENV_DOCBANK_API_KEY_FILE[0]})"
        )
    target = HandlingFloor(args.target_source_scope, bool(args.target_cui), tuple(sorted(set(args.target_marking))))
    try:
        return adopt_legacy_checkpoint(
            _resolve_bucket(args.bucket, profile=profile),
            DocbankClient(url, load_docbank_api_key(key_file)),
            profile=profile,
            consumer=args.consumer,
            checkpoint=args.checkpoint,
            target_floor=target,
            parent_path=args.parent_path,
            primary_mode=args.primary_mode,
            on_policy_violation=args.on_policy_violation,
            apply=args.apply,
        )
    except (DocbankError, DocbankTransportError) as exc:
        raise PublishError(str(exc)) from exc


def _first_env(names: tuple[str, ...]) -> str | None:
    return next((v for n in names if (v := os.environ.get(n, "").strip())), None)


def _sync_is_partial(summary: dict[str, Any]) -> bool:
    """True when any connector row that reports `scan_completeness` is not complete."""
    return any(
        row.get("scan_completeness", "complete") != "complete" for key in _SYNC_SCANNED_DOMAINS for row in summary[key]
    )


def _sync_email_domain(
    args: argparse.Namespace,
    ctx: CollectContext,
    profile: ProfileConfig,
    summary: dict[str, Any],
) -> None:
    for eml_path in profile.email_eml_paths:
        stored_eml = collect_local_eml(
            ctx.bucket,
            eml_path,
            include_attachments=not args.no_attachments,
            floor=ctx.floor,
        )
        summary["email"].extend(_stored_receipt_rows(stored_eml, **_EML_ROWS))
    if profile.email_queries:
        gmail_client = _build_gmail_client(args.mail_config, args.rclone_remote)
        for query in profile.email_queries:
            stored_gmail = _collect_gmail(
                gmail_client, ctx, args, profile.name, incremental=True, query=query, max_results=args.limit
            )
            summary["email"].extend(_stored_receipt_rows(stored_gmail, **_GMAIL_ROWS))


def _sync_atlassian_domains(
    args: argparse.Namespace,
    ctx: CollectContext,
    profile: ProfileConfig,
    requested: set[str],
    summary: dict[str, Any],
) -> None:
    atl_client: AtlassianClient | None = None
    if "jira" in requested and profile.jira_jql_scopes:
        atl_client = _build_atlassian_client(args.config)
        for jql in profile.jira_jql_scopes:
            stored_jira = _collect_jira(atl_client, ctx, args, profile, profile.name, incremental=True, jql=jql)
            summary["jira"].extend(_stored_receipt_rows(stored_jira, **_JIRA_ROWS))

    if "confluence" in requested and profile.confluence_cql_scopes:
        if atl_client is None:
            atl_client = _build_atlassian_client(args.config)
        for cql in profile.confluence_cql_scopes:
            stored_conf = _collect_confluence(atl_client, ctx, args, profile, profile.name, incremental=True, cql=cql)
            summary["confluence"].extend(_stored_receipt_rows(stored_conf, **_CONFLUENCE_ROWS))


def _sync_servicenow_domain(
    args: argparse.Namespace,
    ctx: CollectContext,
    profile: ProfileConfig,
    summary: dict[str, Any],
) -> None:
    snow_client = _build_servicenow_client(args.servicenow_config)
    for table in profile.servicenow_collect_tables:
        snow_report = snow_client.collect_table_report(
            ctx.bucket,
            table,
            query=profile.servicenow_query(table),
            limit=args.limit,
            allow_tables=profile.servicenow_allow_tables,
            include_drafts=profile.servicenow_include_drafts,
            child_tables=profile.servicenow_child_tables,
            cmdb_classes=profile.servicenow_cmdb_classes,
            **_scan_kwargs(args, ctx, profile.name, incremental=True),
        )
        summary["servicenow"].extend(_stored_receipt_rows(snow_report.stored, **_SERVICENOW_ROWS))
        summary["servicenow_unobserved"].extend(snow_report.unobserved)


def _export_profile_consumers(
    args: argparse.Namespace,
    bucket: CollectorBucket,
    profile: ProfileConfig,
    summary: dict[str, Any],
) -> None:
    include_attachments = not args.no_attachments
    for consumer in profile.consumers:
        if consumer.kind == "librarian-drop":
            exp_res = export_librarian_drop(
                bucket,
                consumer.out_dir,
                actor=consumer.actor,
                reason=consumer.reason,
                include_attachments=consumer.include_attachments and include_attachments,
                material_only=args.material_only,
                receipt_identity=consumer.receipt_identity,
            )
        else:
            exp_res = export_cohort_inbox(
                bucket,
                consumer.out_dir,
                include_attachments=consumer.include_attachments and include_attachments,
                material_only=args.material_only,
            )
        summary["exports"].append({"consumer": consumer.name, "kind": consumer.kind, **exp_res})


def _run_profile_sync(args: argparse.Namespace) -> dict[str, Any]:
    profile = _resolve_active_profile(args, required=True)
    assert profile is not None
    ctx = _collect_context(args, profile)
    bucket, floor = ctx.bucket, ctx.floor
    bucket.initialize()

    requested = set(args.connectors or SYNC_DOMAINS)
    summary: dict[str, Any] = {
        "profile": profile.name,
        "audience": profile.audience,
        "bucket": str(profile.bucket_dir),
        **{domain: [] for domain in SYNC_DOMAINS},
        "servicenow_unobserved": [],
        "exports": [],
    }

    if "dropbox" in requested:
        for drop_path in profile.dropbox_paths:
            summary["dropbox"].append(scan_dropbox(bucket, drop_path, system=profile.dropbox_system, floor=floor))
    if "email" in requested:
        _sync_email_domain(args, ctx, profile, summary)
    _sync_atlassian_domains(args, ctx, profile, requested, summary)

    if "gdrive" in requested and (profile.gdrive_collect_roots or profile.gdrive_shared_with_me):
        drive_client = _build_gdrive_client(args.gdrive_config, args.rclone_remote)
        summary["gdrive"].append(
            collect_gdrive(
                bucket,
                drive_client,
                roots=profile.gdrive_collect_roots,
                allowed_roots=_gdrive_allowed_roots(profile),
                floor=floor,
                limit=args.limit,
                shared_with_me=profile.gdrive_shared_with_me,
            )
        )
    if "gchat" in requested and profile.gchat_allow_spaces:
        summary["gchat"].extend(
            _stored_receipt_rows(
                _collect_gchat(
                    _build_gchat_client(),
                    ctx,
                    args,
                    profile,
                    profile.name,
                    spaces=list(profile.gchat_allow_spaces),
                ),
                **_GCHAT_ROWS,
            )
        )
    if "servicenow" in requested and profile.servicenow_allow_tables:
        _sync_servicenow_domain(args, ctx, profile, summary)

    registry = load_peer_registry(profile)
    if "collector" in requested and registry.peers:
        summary["collector"] = sync_peers(bucket, profile, registry=registry)["peers"]
    else:
        publish_manifest(bucket, profile, registry)

    if args.export:
        _export_profile_consumers(args, bucket, profile, summary)
    return summary


def _run_servicenow(args: argparse.Namespace, profile: ProfileConfig | None, cursor_profile_name: str) -> None:
    """`collector servicenow ...`: with a profile, tables and queries are bound to its allowlist (fail-closed)."""
    allow_tables = profile.servicenow_allow_tables if profile is not None else None
    include_drafts = bool(args.include_drafts) or (profile.servicenow_include_drafts if profile else False)
    profile_query = profile.servicenow_query(args.table) if profile is not None else None
    cmdb_classes = tuple(profile.servicenow_cmdb_classes if profile is not None else args.cmdb_classes)
    client = _build_servicenow_client(args.config)
    if args.action == "get":
        row = client.get_record(
            args.table,
            args.sys_id,
            query=profile_query,
            allow_tables=allow_tables,
            include_drafts=include_drafts,
            cmdb_classes=cmdb_classes,
        )
        print(record_to_markdown(args.table, row, instance=client.base_url), end="")
        return
    query = "^".join(q for q in (profile_query, args.query) if q) or None
    if args.action == "search":
        for row in client.search(
            args.table,
            query=query,
            limit=args.limit,
            allow_tables=allow_tables,
            include_drafts=include_drafts,
            cmdb_classes=cmdb_classes,
        ):
            print(
                f"{row.get('sys_id')}\t{row.get('number', '-')}\t{row.get('sys_updated_on', '-')}\t"
                f"{row.get('short_description', '')}"
            )
        return
    ctx = _collect_context(args, profile)
    child_tables = profile.servicenow_child_tables if profile is not None else tuple(args.child_tables)
    report = client.collect_table_report(
        ctx.bucket,
        args.table,
        query=query,
        sys_ids=args.sys_ids,
        limit=None if args.unbounded else args.limit,
        page_size=args.page_size,
        allow_tables=allow_tables,
        include_drafts=include_drafts,
        child_tables=child_tables,
        cmdb_classes=cmdb_classes,
        **_scan_kwargs(args, ctx, cursor_profile_name, incremental=args.incremental),
    )
    _print_stored_receipts(report.stored, **_SERVICENOW_ROWS)
    if report.unobserved:
        # Not deletions: the records left the collected scope (retired, reclassified, or no longer readable).
        print(f"unobserved in scope (not deleted): {json.dumps(report.unobserved)}", file=sys.stderr)


def _run_peers_action(args: argparse.Namespace, bucket: CollectorBucket, profile: ProfileConfig, registry: Any) -> None:
    if args.action == "list":
        _print_json(
            [
                {"name": p.name, "collector_id": p.collector_id, "mode": p.mode, "locator": str(p.locator)}
                for p in registry.peers
            ]
        )
    elif args.action == "show":
        states = {s.peer.name: s for s in validate_peers(profile, registry, bucket.collector_id())}
        if args.peer_name not in states:
            raise FederationError(f"Unknown peer: {args.peer_name!r}")
        st = states[args.peer_name]
        _print_json(
            {
                "name": st.peer.name,
                "collector_id": st.peer.collector_id,
                "mode": st.peer.mode,
                "locator": str(st.peer.locator),
                "manifest": st.manifest,
            }
        )
    elif args.action == "validate":
        states_list = validate_peers(profile, registry, bucket.collector_id())
        _print_json(
            {
                "status": "valid",
                "collector_id": bucket.collector_id(),
                "max_depth": registry.max_depth,
                "peers": [s.peer.name for s in states_list],
            }
        )
    elif args.action == "probe":
        _print_json(probe_peers(bucket, profile, registry))


def _run_federation_command(args: argparse.Namespace) -> None:
    profile = _resolve_active_profile(args, required=True)
    assert profile is not None
    bucket = CollectorBucket(profile.bucket_dir)
    bucket.initialize()
    registry = load_peer_registry(profile)

    if args.domain == "manifest":
        doc = publish_manifest(bucket, profile, registry)
        if args.as_json:
            _print_json(doc)
        else:
            print(
                f"collector_id={doc['collector_id']} profile={doc['profile']} audience={doc['audience']} "
                f"receipts={doc['bucket']['receipts']} latest_seq={doc['change_feed']['latest_seq']} "
                f"peers={len(doc['peers'])}"
            )
    elif args.domain == "peers":
        _run_peers_action(args, bucket, profile, registry)
    elif args.domain == "locate":
        _print_json(locate(bucket, profile, args.query, registry=registry, max_depth=args.max_depth))
    elif args.domain == "resolve":
        _print_json(resolve(bucket, profile, args.receipt_id, registry=registry, max_depth=args.max_depth))


def _run_init_instance_domain(args: argparse.Namespace) -> int:
    _print_json(
        init_instance(
            instance_root=args.root,
            profiles_config=args.profiles_config,
            instance_name=args.instance_name,
        )
    )
    return 0


def _run_profile_domain(args: argparse.Namespace) -> int:
    manifest = load_profiles_manifest(
        instance_root=args.root,
        profiles_config=args.profiles_config,
    )
    if args.action == "list":
        _print_json(
            [
                {
                    "name": p.name,
                    "default": p.name == manifest.default_profile,
                    "audience": p.audience,
                    "bucket": str(p.bucket_dir),
                    "outbox_dir": str(p.outbox_dir),
                    "source_scope": p.handling.source_scope,
                    "cui": p.handling.cui,
                    "jira_allow_projects": list(p.jira_allow_projects),
                    "confluence_allow_spaces": list(p.confluence_allow_spaces),
                }
                for p in sorted(manifest.profiles.values(), key=lambda item: item.name)
            ]
        )
    elif args.action == "show":
        prof = resolve_profile(
            args.profile_name,
            instance_root=args.root,
            profiles_config=args.profiles_config,
        )
        _print_json(prof.to_dict())
    elif args.action == "validate":
        _print_json(
            {
                "status": "valid",
                "schema": manifest.schema,
                "config_path": str(manifest.config_path) if manifest.config_path else None,
                "default_profile": manifest.default_profile,
                "profiles": sorted(manifest.profiles),
            }
        )
    return 0


def _run_sync_domain(args: argparse.Namespace) -> int:
    sync_summary = _run_profile_sync(args)
    _print_json(sync_summary)
    return 1 if _sync_is_partial(sync_summary) else 0


def _run_federation_domain(args: argparse.Namespace) -> int:
    _run_federation_command(args)
    return 0


def _run_status_domain(args: argparse.Namespace, explicit_profile_name: str | None) -> int:
    active_profile: ProfileConfig | None = None
    if explicit_profile_name and not args.bucket and not args.cursor_state:
        try:
            active_profile = _resolve_active_profile(args)
        except ConfigError:
            active_profile = None
    raw_bucket = (args.bucket or os.environ.get(ENV_DEFAULT_BUCKET, "")).strip()
    bucket = (
        CollectorBucket(Path(raw_bucket))
        if raw_bucket
        else (CollectorBucket(active_profile.bucket_dir) if active_profile else None)
    )
    store = _resolve_cursor_store(bucket, args.cursor_state, profile=active_profile)
    _print_json(store.status_report(profile=explicit_profile_name, connector=args.connector))
    return 0


def _run_bucket_domain(args: argparse.Namespace, active_profile: ProfileConfig | None, _cursor_profile: str) -> int:
    if args.action == "restore-verify":
        raw_live = (args.bucket or os.environ.get(ENV_DEFAULT_BUCKET, "")).strip()
        live_root = active_profile.bucket_dir if active_profile else (Path(raw_live) if raw_live else None)
        _print_json(
            restore_verify(
                parse_remote(args.remote),
                args.dest,
                snapshot_id=args.snapshot,
                expected_manifest_sha256=args.expect_manifest_sha256,
                profile=active_profile.name if active_profile else None,
                live_bucket_root=live_root,
            )
        )
        return 0

    bucket = _resolve_bucket(args.bucket, profile=active_profile)
    if args.action == "init":
        _print_json({"bucket": str(bucket.initialize()), "status": "initialized"})
    elif args.action == "list":
        receipts = bucket.iter_receipts(
            connector=args.connector,
            system=args.system,
            latest_only=args.latest_only,
        )
        _print_json(
            [
                {
                    "receipt_id": r["receipt_id"],
                    "observed_at": r["observed_at"],
                    "connector": r["origin"]["connector"],
                    "system": r["origin"]["system"],
                    "upstream_id": r["origin"]["upstream_id"],
                    "upstream_version": r["origin"]["upstream_version"],
                    "sha256": r["artifact"]["sha256"],
                    "scan_completeness": r["scan_completeness"],
                    "cui": r["handling"]["cui"],
                }
                for r in receipts
            ]
        )
    elif args.action == "show":
        _print_json(bucket.get_receipt(args.receipt_id))
    elif args.action == "verify":
        _print_json(bucket.verify())
    elif args.action == "reindex":
        _print_json(Catalog(bucket).reindex())
    elif args.action == "query":
        _print_json(
            Catalog(bucket).query(
                connector=args.connector,
                system=args.system,
                upstream_key=args.upstream_key,
                upstream_id=args.upstream_id,
                cui=args.cui,
                marking=args.marking,
                source_scope=args.source_scope,
                scan_completeness=args.scan_completeness,
                since=args.since,
                until=args.until,
                latest_only=args.latest_only,
                rebuild=not args.no_rebuild,
            )
        )
    elif args.action == "check-index":
        report = Catalog(bucket).check()
        _print_json(report)
        return 0 if report["status"] == "ok" else 1
    elif args.action == "backup":
        _print_json(
            backup_bucket(
                bucket,
                parse_remote(args.remote, kms_key_id=args.kms_key_id),
                profile=active_profile.name if active_profile else None,
            )
        )
    return 0


def _run_dropbox_domain(args: argparse.Namespace, active_profile: ProfileConfig | None, _cursor_profile: str) -> int:
    ctx = _collect_context(args, active_profile, cursors=False)
    _print_json(scan_dropbox(ctx.bucket, args.dropbox_dir, system=args.system, floor=ctx.floor))
    return 0


def _run_gdrive_domain(args: argparse.Namespace, active_profile: ProfileConfig | None, cursor_profile: str) -> int:
    ctx = _collect_context(args, active_profile, cursors=args.changes)
    common: dict[str, Any] = {
        "roots": args.roots,
        "allowed_roots": _gdrive_allowed_roots(active_profile),
        "floor": ctx.floor,
        "limit": args.limit,
        "shared_with_me": active_profile.gdrive_shared_with_me if active_profile is not None else None,
        "retry_omitted": args.retry_omitted,
    }
    client = _build_gdrive_client(args.gdrive_config, args.rclone_remote)
    if args.changes:
        report = collect_gdrive_changes(
            ctx.bucket,
            client,
            profile=cursor_profile,
            cursor_store=ctx.cursor_store,
            full_rescan=args.full_rescan,
            **common,
        )
    else:
        report = collect_gdrive(ctx.bucket, client, **common)
    _print_json(report)
    if report["export_omissions_outstanding"]:
        print(
            f"warning: {report['export_omissions_outstanding']} Google Doc(s) exceed Drive's export size limit "
            "and are not collected; see export_omissions (docs/gdrive-export-size-limit.md)",
            file=sys.stderr,
        )
    return 0 if report["scan_completeness"] == "complete" else 1


def _run_gchat_domain(args: argparse.Namespace, active_profile: ProfileConfig | None, cursor_profile_name: str) -> int:
    allow_spaces = active_profile.gchat_allow_spaces if active_profile is not None else None
    client = _build_gchat_client()
    if args.action == "spaces":
        rows = []
        for sp in client.list_spaces(limit=args.limit, space_type=args.space_type):
            allowed = None if allow_spaces is None else sp.get("name") in allow_spaces
            rows.append(
                {
                    "name": sp.get("name", ""),
                    "displayName": sp.get("displayName", ""),
                    "spaceType": sp.get("spaceType") or sp.get("type", ""),
                    "spaceThreadingState": sp.get("spaceThreadingState", ""),
                    "allowed": allowed,
                }
            )
        if args.as_json:
            _print_json(rows)
        for row in () if args.as_json else rows:
            flag = "-" if row["allowed"] is None else ("yes" if row["allowed"] else "no")
            print(f"{row['name']}\t{row['spaceType']}\t{row['spaceThreadingState']}\t{flag}\t{row['displayName']}")
    elif args.action == "get":
        print(fetch_conversation_markdown(client, args.target, allow_spaces=allow_spaces, limit=args.limit), end="")
    elif args.action == "collect":
        spaces = args.spaces or (list(allow_spaces) if allow_spaces is not None else [])
        ctx = _collect_context(args, active_profile)
        stored = _collect_gchat(client, ctx, args, active_profile, cursor_profile_name, spaces=spaces, since=args.since)
        _print_stored_receipts(stored, **_GCHAT_ROWS)
        return 1 if any(item.receipt["scan_completeness"] != "complete" for item in stored) else 0
    return 0


def _run_email_domain(args: argparse.Namespace, active_profile: ProfileConfig | None, cursor_profile_name: str) -> int:
    rclone_remote = args.rclone_remote
    if args.action == "setup":
        cfg_path = save_mail_setup(args.webapp_url, rclone_remote=rclone_remote, config_file=args.config)
        _print_json({"config_path": str(cfg_path), "status": "saved"})
        return 0
    if args.action == "eml-list":
        for msg in list_local_eml(args.inbox_dir, limit=args.limit):
            print(f"{msg['id']}\t{msg['date'][:31]}\t{msg['from'][:40]}\t{msg['subject']}")
        return 0
    if args.action == "eml-get":
        eml_path = Path(args.eml_path)
        raw_eml = read_regular_file_bytes(eml_path, error_cls=EmailConnectorError)
        parsed, _ = parse_eml_bytes(raw_eml, default_id=eml_path.stem)
        print(message_to_markdown(parsed), end="")
        return 0
    if args.action == "eml-collect":
        ctx = _collect_context(args, active_profile, cursors=False)
        stored = collect_local_eml(
            ctx.bucket,
            args.source_path,
            system=args.system,
            include_attachments=not args.no_attachments,
            floor=ctx.floor,
        )
        _print_stored_receipts(stored, **_EML_ROWS)
        return 0

    client = _build_gmail_client(args.config, rclone_remote)
    if args.action == "whoami":
        _print_json(client.whoami())
    elif args.action == "search":
        for m in client.search_messages(args.query, max_results=args.limit):
            print(
                f"{m['id']}\t{m.get('thread', '')}\t{str(m.get('date') or '')[:31]}\t"
                f"{str(m.get('from') or '')[:40]}\t{m.get('subject', '')}"
            )
    elif args.action == "get":
        print(message_to_markdown(client.get_message(args.message_id)), end="")
    elif args.action == "thread":
        rendered = [message_to_markdown(m).rstrip() for m in client.get_thread(args.thread_id)]
        print("\n\n---\n\n".join(rendered))
    elif args.action == "collect":
        if args.history:
            ctx = _collect_context(args, active_profile)
            report = client.collect_history(
                ctx.bucket,
                fallback_query=args.query or "",
                max_results=args.limit,
                include_attachments=not args.no_attachments,
                floor=ctx.floor,
                full_rescan=args.full_rescan,
                overlap_seconds=args.overlap_seconds,
                profile=cursor_profile_name,
                cursor_store=ctx.cursor_store,
            )
            _print_json(report)
            return 0
        if not args.message_ids and not args.query:
            raise EmailConnectorError("Specify --id <ID>, --query <QUERY>, or --history for email collect")
        _collect_and_print(
            args,
            active_profile,
            lambda ctx: _collect_gmail(
                client,
                ctx,
                args,
                cursor_profile_name,
                incremental=args.incremental,
                message_ids=args.message_ids,
                query=args.query,
                max_results=args.limit,
            ),
            _GMAIL_ROWS,
        )
    return 0


def _run_google_domain(args: argparse.Namespace, active_profile: ProfileConfig | None, cursor_profile_name: str) -> int:
    if args.action == "login":
        result = interactive_google_login(
            credentials_path=args.credentials,
            token_path=args.token,
            scopes=args.scopes or None,
            with_chat=args.with_chat,
            manual=args.manual,
            open_browser=not args.no_browser,
            url_callback=lambda url: print(f"Open this URL to authorize The Collector:\n{url}", file=sys.stderr),
        )
        _print_json(result)
        return 0

    raw_bucket = (args.bucket or os.environ.get(ENV_DEFAULT_BUCKET, "")).strip()
    bucket = (
        CollectorBucket(Path(raw_bucket))
        if raw_bucket
        else (CollectorBucket(active_profile.bucket_dir) if active_profile else None)
    )
    store = (
        _resolve_cursor_store(bucket, args.cursor_state, profile=active_profile)
        if (bucket or args.cursor_state)
        else None
    )
    report = google_health_report(
        bucket=bucket,
        cursor_store=store,
        profile=cursor_profile_name if (active_profile or args.profile) else None,
        token_path=args.token,
        include_gchat=bool(active_profile is not None and active_profile.gchat_allow_spaces),
        max_age_seconds=max(1, int(args.max_age_minutes)) * 60,
    )
    _print_json(report)
    return 0 if report["state"] == "ok" else 1


def _run_jira_domain(args: argparse.Namespace, active_profile: ProfileConfig | None, cursor_profile_name: str) -> int:
    allow_projects = active_profile.jira_allow_projects if active_profile is not None else None
    if args.action == "collect-xml":
        ctx = _collect_context(args, active_profile, cursors=False)
        stored = collect_jira_xml(ctx.bucket, args.source_path, allow_projects=allow_projects, floor=ctx.floor)
        _print_stored_receipts(stored, id_field="key", include_completeness=False)
        return 0

    client = _build_atlassian_client(args.config)
    if args.action == "whoami":
        me = client.jira_whoami()
        print(f"{me.get('displayName', '-')} <{me.get('emailAddress', '?')}> accountId={me.get('accountId', '-')}")
    elif args.action == "mine":
        for issue in client.search_jira(
            "assignee = currentUser() AND resolution = Unresolved ORDER BY updated DESC",
            allow_projects=allow_projects,
        ):
            print(format_jira_row(issue))
    elif args.action == "search":
        for issue in client.search_jira(args.jql, limit=args.limit, allow_projects=allow_projects):
            print(format_jira_row(issue))
    elif args.action == "get":
        issue = client.get_jira_issue(args.key, allow_projects=allow_projects)
        print(jira_issue_to_markdown(issue, client.base_url), end="")
    elif args.action == "collect":
        if not args.keys and not args.jql:
            raise AtlassianError("Specify --key <KEY> or --jql <JQL> for jira collect")
        _collect_and_print(
            args,
            active_profile,
            lambda ctx: _collect_jira(
                client,
                ctx,
                args,
                active_profile,
                cursor_profile_name,
                incremental=args.incremental,
                keys=args.keys,
                jql=args.jql,
            ),
            _JIRA_ROWS,
        )
    return 0


def _run_confluence_domain(
    args: argparse.Namespace, active_profile: ProfileConfig | None, cursor_profile_name: str
) -> int:
    allow_spaces = active_profile.confluence_allow_spaces if active_profile is not None else None
    client = _build_atlassian_client(args.config)
    if args.action == "spaces":
        for sp in client.list_confluence_spaces(limit=args.limit, allow_spaces=allow_spaces):
            print(f"{sp.get('key', '-')}\t{sp.get('type', '-')}\t{sp.get('name', '')}")
    elif args.action == "search":
        for page in client.search_confluence_pages(args.cql, limit=args.limit, allow_spaces=allow_spaces):
            ver = (page.get("version") or {}).get("number", "-")
            sp = (page.get("space") or {}).get("key", "-")
            print(f"{page.get('id')}\t{sp}\tv{ver}\t{page.get('title', '')}")
    elif args.action == "get":
        page = client.get_confluence_page(args.page_id, allow_spaces=allow_spaces)
        print(confluence_page_to_markdown(page, client.confluence_base), end="")
    elif args.action == "collect":
        if not args.page_ids and not args.space_key and not args.cql:
            raise AtlassianError("Specify --page-id, --space, or --cql for confluence collect")
        _collect_and_print(
            args,
            active_profile,
            lambda ctx: _collect_confluence(
                client,
                ctx,
                args,
                active_profile,
                cursor_profile_name,
                incremental=args.incremental,
                page_ids=args.page_ids,
                space_key=args.space_key,
                cql=args.cql,
            ),
            _CONFLUENCE_ROWS,
        )
    return 0


def _run_servicenow_domain(
    args: argparse.Namespace, active_profile: ProfileConfig | None, cursor_profile_name: str
) -> int:
    _run_servicenow(args, active_profile, cursor_profile_name)
    return 0


def _run_changes_domain(args: argparse.Namespace, active_profile: ProfileConfig | None, _cursor_profile: str) -> int:
    bucket = _resolve_bucket(args.bucket, profile=active_profile)
    if args.action == "list":
        events = list_changes(
            bucket,
            since_seq=args.since_seq,
            consumer=args.consumer,
            material_only=args.material_only,
            connector=args.connector,
            system=args.system,
        )
        if args.as_json:
            _print_json(events)
        else:
            for ev in events:
                origin = ev["origin"]
                prev = ev["previous_receipt_id"] or "-"
                ver = ev["upstream_version"] or "-"
                print(
                    f"seq={ev['seq']}\t{ev['observed_at']}\t{ev['classification']}\t"
                    f"{origin['system']}:{origin['upstream_id']}\tv={ver}\t"
                    f"{prev}->{ev['receipt_id']}"
                )
    elif args.action == "ack":
        _print_json(ack_consumer(bucket, args.consumer, args.seq))
    return 0


_PRE_PROFILE_HANDLERS = {
    "init-instance": _run_init_instance_domain,
    "profile": _run_profile_domain,
    "sync": _run_sync_domain,
    "manifest": _run_federation_domain,
    "peers": _run_federation_domain,
    "locate": _run_federation_domain,
    "resolve": _run_federation_domain,
}

_DOMAIN_HANDLERS = {
    "bucket": _run_bucket_domain,
    "dropbox": _run_dropbox_domain,
    "google": _run_google_domain,
    "gdrive": _run_gdrive_domain,
    "gchat": _run_gchat_domain,
    "email": _run_email_domain,
    "jira": _run_jira_domain,
    "confluence": _run_confluence_domain,
    "servicenow": _run_servicenow_domain,
    "changes": _run_changes_domain,
}


def run(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        pre_handler = _PRE_PROFILE_HANDLERS.get(args.domain)
        if pre_handler is not None:
            return pre_handler(args)

        explicit_profile_name = (args.profile or os.environ.get(ENV_PROFILE, "")).strip() or None
        if (args.domain, getattr(args, "action", None)) in (("status", None), ("bucket", "status")):
            return _run_status_domain(args, explicit_profile_name)

        active_profile: ProfileConfig | None = None
        if explicit_profile_name is not None:
            try:
                active_profile = _resolve_active_profile(args)
            except ConfigError:
                if not getattr(args, "bucket", None):
                    raise
        cursor_profile_name = (
            active_profile.name if active_profile is not None else (explicit_profile_name or "default")
        )

        domain_handler = _DOMAIN_HANDLERS.get(args.domain)
        if domain_handler is not None:
            return domain_handler(args, active_profile, cursor_profile_name)

        if args.domain == "inventory":
            _run_inventory(args, active_profile)
            return 0

        if args.domain == "export" and args.action in ("docbank", "docbank-adopt"):
            print(f"warning: export {args.action} is {DOCBANK_DEPRECATION}", file=sys.stderr)

        if args.domain == "export" and args.action == "docbank-adopt":
            adopted = _run_docbank_adopt(args, active_profile)
            _print_json(adopted)
            return 1 if adopted["mismatches"] else 0

        if args.domain == "export" and args.action == "docbank":
            published = _run_docbank_export(args, active_profile)
            _print_json(published)
            return 1 if published["blocked"] else 0

        if args.domain == "export":
            bucket = _resolve_bucket(args.bucket, profile=active_profile)
            out_dir, default_actor, default_reason, consumer_include_att = _resolve_export_out(
                args.out,
                action=args.action,
                profile=active_profile,
                receipt_id=getattr(args, "receipt_id", None),
            )
            include_att = consumer_include_att and (not getattr(args, "no_attachments", False))
            if args.action == "librarian-drop":
                _print_json(
                    export_librarian_drop(
                        bucket,
                        out_dir,
                        actor=args.actor or default_actor or "collector",
                        reason=args.reason or default_reason or "Retained source export from The Collector",
                        connector=args.connector,
                        system=args.system,
                        include_attachments=include_att,
                        material_only=args.material_only,
                        consumer=args.consumer,
                        receipt_identity=args.receipt_identity or _profile_receipt_identity(active_profile),
                    )
                )
            elif args.action == "cohort-inbox":
                _print_json(
                    export_cohort_inbox(
                        bucket,
                        out_dir,
                        connector=args.connector,
                        system=args.system,
                        include_attachments=include_att,
                        material_only=args.material_only,
                        consumer=args.consumer,
                    )
                )
            elif args.action == "evidence-batch":
                if active_profile is None:
                    raise ConfigError("export evidence-batch requires --profile NAME (or COLLECTOR_PROFILE)")
                _print_json(
                    export_evidence_batch(
                        bucket,
                        out_dir,
                        profile=active_profile,
                        consumer=args.consumer,
                        from_seq=args.from_seq,
                        to_seq=args.to_seq,
                        connector=args.connector,
                        system=args.system,
                    )
                )
            elif args.action == "jira-ticket":
                _print_json(
                    export_jira_ticket(
                        bucket,
                        args.receipt_id,
                        out_dir,
                        material_only=args.material_only,
                        consumer=args.consumer,
                        since_seq=args.since_seq,
                    )
                )
            return 0

    except (
        BucketError,
        ConfigError,
        DropboxError,
        EmailConnectorError,
        GchatError,
        AtlassianError,
        DriveError,
        ServiceNowError,
        PublishError,
    ) as exc:
        print(f"collector error: {exc}", file=sys.stderr)
        return 1

    return 0


def main() -> None:
    sys.exit(run())
