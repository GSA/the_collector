"""Command-line interface for The Collector."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

from collector.bucket import BucketError, CollectorBucket, StoredReceipt, read_regular_file_bytes
from collector.changes import ack_consumer, list_changes
from collector.config import ConfigError, load_atlassian_config, load_mail_config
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
    GmailWebAppClient,
    collect_local_eml,
    list_local_eml,
    message_to_markdown,
    parse_eml_bytes,
    resolve_rclone_bearer_token,
    save_mail_setup,
)
from collector.constants import APP_VERSION, ENV_DEFAULT_BUCKET
from collector.export import export_cohort_inbox, export_jira_ticket, export_librarian_drop


def _print_json(payload: Any) -> None:
    print(json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=False))


def _print_stored_receipts(
    stored: list[StoredReceipt],
    *,
    id_field: str = "upstream_id",
    include_completeness: bool = True,
    include_version: bool = False,
    include_attachments: bool = False,
) -> None:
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
    _print_json(rows)


def _resolve_bucket(explicit_bucket: str | None) -> CollectorBucket:
    raw = (explicit_bucket or os.environ.get(ENV_DEFAULT_BUCKET, "")).strip()
    if not raw:
        raise BucketError(f"Specify --bucket PATH or set {ENV_DEFAULT_BUCKET}")
    return CollectorBucket(Path(raw))


def _add_bucket_arg(parser: argparse.ArgumentParser, *, required: bool = False) -> None:
    parser.add_argument("--bucket", required=required, help="Bucket root directory")


def _add_handling_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--cui", action="store_true", help="Mark collected items as CUI")
    parser.add_argument(
        "--marking",
        action="append",
        default=[],
        help="Explicit handling marking (repeatable, e.g. CUI//SP-PRVCY)",
    )


def _add_collection_args(parser: argparse.ArgumentParser, *, with_no_attachments: bool = True) -> None:
    _add_bucket_arg(parser)
    if with_no_attachments:
        parser.add_argument("--no-attachments", action="store_true", help="Skip attachment downloads")
    _add_handling_args(parser)


def _build_gmail_client(config_file: str | None, rclone_remote_override: str | None) -> GmailWebAppClient:
    cfg = load_mail_config(config_file=Path(config_file) if config_file else None)
    webapp_url = cfg.get("webapp_url")
    if not webapp_url:
        raise EmailConnectorError(
            "Gmail web app not configured. Run: collector email setup <https://script.google.com/.../exec>"
        )
    direct_token = cfg.get("bearer_token")
    remote = rclone_remote_override or cfg.get("rclone_remote")
    if direct_token:
        token_fn = lambda: str(direct_token)  # noqa: E731
    elif remote:
        token_fn = lambda: resolve_rclone_bearer_token(str(remote))  # noqa: E731
    else:
        raise EmailConnectorError(
            "No Gmail OAuth token source configured. Set COLLECTOR_MAIL_RCLONE_REMOTE (or MAIL_RCLONE_REMOTE) "
            "or COLLECTOR_MAIL_BEARER_TOKEN."
        )
    return GmailWebAppClient(webapp_url=webapp_url, token_provider=token_fn)


def _build_atlassian_client(config_file: str | None) -> AtlassianClient:
    cfg = load_atlassian_config(config_file=Path(config_file) if config_file else None)
    return AtlassianClient(
        base_url=str(cfg["base_url"]),
        email=str(cfg["email"]),
        token=str(cfg["token"]),
        confluence_base=cfg.get("confluence_base"),
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="collector",
        description=(
            "Read-only external source connectors and content-addressed provenance bucket (collector.receipt/v1)."
        ),
    )
    parser.add_argument("--version", action="version", version=f"collector {APP_VERSION}")
    sub = parser.add_subparsers(dest="domain", required=True)

    # --- bucket ---
    p_bucket = sub.add_parser("bucket", help="Initialize, inspect, and verify a collector bucket")
    b_sub = p_bucket.add_subparsers(dest="action", required=True)

    b_init = b_sub.add_parser("init", help="Initialize a private content-addressed bucket")
    _add_bucket_arg(b_init, required=True)

    b_list = b_sub.add_parser("list", help="List receipts in a bucket")
    _add_bucket_arg(b_list)
    b_list.add_argument("--connector", help="Filter by connector name")
    b_list.add_argument("--system", help="Filter by origin.system")
    b_list.add_argument("--latest-only", action="store_true", help="Return only the latest receipt per upstream item")

    b_show = b_sub.add_parser("show", help="Show one collector.receipt/v1 JSON record")
    b_show.add_argument("receipt_id", help="Receipt ID (rcpt-...)")
    _add_bucket_arg(b_show)

    b_verify = b_sub.add_parser("verify", help="Verify all receipts and SHA-256 blobs in a bucket")
    _add_bucket_arg(b_verify)

    # --- dropbox ---
    p_drop = sub.add_parser("dropbox", help="Local file dropbox (human-dropbox) intake")
    d_sub = p_drop.add_subparsers(dest="action", required=True)

    d_scan = d_sub.add_parser("scan", help="Scan a local dropbox folder into the bucket")
    d_scan.add_argument("dropbox_dir", help="Local directory to scan")
    d_scan.add_argument("--system", default="human-dropbox", help="Origin system label (default: human-dropbox)")
    d_scan.add_argument(
        "--source-scope",
        default="restricted",
        choices=("restricted", "internal", "public"),
        help="Default handling source_scope (default: restricted)",
    )
    _add_collection_args(d_scan, with_no_attachments=False)

    # --- email ---
    p_email = sub.add_parser("email", help="Read-only Gmail web app and .eml file connector")
    p_email.add_argument("--config", help="Optional path to mail.env (mode 0600)")
    p_email.add_argument("--rclone-remote", help="Override rclone OAuth remote name")
    e_sub = p_email.add_subparsers(dest="action", required=True)

    e_setup = e_sub.add_parser("setup", help="Save Gmail Apps Script /exec URL and verify whoami")
    e_setup.add_argument("webapp_url", help="https://script.google.com/.../exec URL")

    e_whoami = e_sub.add_parser("whoami", help="Verify read-only Gmail profile")

    e_search = e_sub.add_parser("search", help="Search Gmail messages")
    e_search.add_argument("query", help="Gmail search query")
    e_search.add_argument("--max", type=int, default=25, dest="max_results")

    e_get = e_sub.add_parser("get", help="Print a Gmail message as Markdown")
    e_get.add_argument("message_id", help="Gmail message ID")

    e_thread = e_sub.add_parser("thread", help="Print a Gmail thread as Markdown")
    e_thread.add_argument("thread_id", help="Gmail thread ID")

    e_collect = e_sub.add_parser("collect", help="Collect Gmail messages and attachments into the bucket")
    e_collect.add_argument("--id", action="append", default=[], dest="message_ids", help="Message ID (repeatable)")
    e_collect.add_argument("--query", help="Gmail query to collect")
    e_collect.add_argument("--max", type=int, default=25, dest="max_results")
    _add_collection_args(e_collect)

    for remote_parser in (e_setup, e_whoami, e_search, e_get, e_thread, e_collect):
        remote_parser.add_argument(
            "--rclone-remote", dest="sub_rclone_remote", help="Override rclone OAuth remote name"
        )

    e_eml_list = e_sub.add_parser("eml-list", help="List local .eml files in a directory")
    e_eml_list.add_argument("inbox_dir", help="Directory containing .eml files")
    e_eml_list.add_argument("--max", type=int, default=50, dest="max_results")

    e_eml_get = e_sub.add_parser("eml-get", help="Render one local .eml file as Markdown")
    e_eml_get.add_argument("eml_path", help="Path to .eml file")

    e_eml_collect = e_sub.add_parser("eml-collect", help="Collect local .eml file(s) and attachments into the bucket")
    e_eml_collect.add_argument("source_path", help=".eml file or directory")
    e_eml_collect.add_argument("--system", default="email-inbox", help="Origin system label")
    _add_collection_args(e_eml_collect)

    # --- jira ---
    p_jira = sub.add_parser("jira", help="Read-only Jira REST and XML export connector")
    p_jira.add_argument("--config", help="Optional path to atlassian.env (mode 0600)")
    j_sub = p_jira.add_subparsers(dest="action", required=True)

    j_sub.add_parser("whoami", help="Verify Atlassian account identity")
    j_sub.add_parser("mine", help="List unresolved issues assigned to the current user")

    j_search = j_sub.add_parser("search", help="Search Jira issues with JQL")
    j_search.add_argument("jql", help="JQL query string")
    j_search.add_argument("--max", type=int, default=50, dest="limit")

    j_get = j_sub.add_parser("get", help="Print a Jira issue as Markdown")
    j_get.add_argument("key", help="Issue key (e.g. PROJ-123)")

    j_collect = j_sub.add_parser("collect", help="Collect Jira issues and attachments into the bucket")
    j_collect.add_argument("--key", action="append", default=[], dest="keys", help="Issue key (repeatable)")
    j_collect.add_argument("--jql", help="JQL query to collect")
    j_collect.add_argument("--max", type=int, default=50, dest="limit")
    _add_collection_args(j_collect)

    j_xml = j_sub.add_parser("collect-xml", help="Collect local Jira single-issue RSS/XML export(s)")
    j_xml.add_argument("source_path", help="XML file or directory")
    _add_collection_args(j_xml, with_no_attachments=False)

    # --- confluence ---
    p_conf = sub.add_parser("confluence", help="Read-only Confluence REST space and page connector")
    p_conf.add_argument("--config", help="Optional path to atlassian.env (mode 0600)")
    c_sub = p_conf.add_subparsers(dest="action", required=True)

    c_spaces = c_sub.add_parser("spaces", help="List accessible Confluence spaces")
    c_spaces.add_argument("--max", type=int, default=50, dest="limit")

    c_search = c_sub.add_parser("search", help="Search Confluence pages with CQL")
    c_search.add_argument("cql", help="CQL query string")
    c_search.add_argument("--max", type=int, default=50, dest="limit")

    c_get = c_sub.add_parser("get", help="Print a Confluence page as Markdown")
    c_get.add_argument("page_id", help="Numeric Confluence page ID")

    c_collect = c_sub.add_parser("collect", help="Collect Confluence pages and attachments into the bucket")
    c_collect.add_argument(
        "--page-id", action="append", default=[], dest="page_ids", help="Numeric page ID (repeatable)"
    )
    c_collect.add_argument("--space", dest="space_key", help="Collect pages in a Confluence space key")
    c_collect.add_argument("--cql", help="Collect pages matching CQL")
    c_collect.add_argument("--max", type=int, default=50, dest="limit")
    _add_collection_args(c_collect)

    # --- changes ---
    p_changes = sub.add_parser("changes", help="Inspect append-only change feed and manage consumer cursors")
    ch_sub = p_changes.add_subparsers(dest="action", required=True)

    ch_list = ch_sub.add_parser("list", help="List append-only change events")
    _add_bucket_arg(ch_list)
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

    ch_ack = ch_sub.add_parser("ack", help="Advance consumer cursor to sequence N")
    _add_bucket_arg(ch_ack)
    ch_ack.add_argument("--consumer", required=True, help="Consumer name (e.g. falcon-librarian, engineer)")
    ch_ack.add_argument("--seq", required=True, type=int, help="Acknowledge through sequence number N")

    # --- export ---
    p_exp = sub.add_parser("export", help="Stage local exports for The Librarian or The Engineer")
    x_sub = p_exp.add_subparsers(dest="action", required=True)

    x_drop = x_sub.add_parser(
        "librarian-drop", help="Export a .librarian-drop folder with .submission.json descriptors"
    )
    x_drop.add_argument("--actor", default="collector", help="Actor recorded in Librarian descriptors")
    x_drop.add_argument("--reason", default="Retained source export from The Collector", help="Submission reason")

    x_cohort = x_sub.add_parser("cohort-inbox", help="Export a deterministic --inbox cohort tree for The Librarian")
    for x_parser in (x_drop, x_cohort):
        _add_bucket_arg(x_parser)
        x_parser.add_argument("--out", required=True, help="Destination export directory")
        x_parser.add_argument("--connector", help="Optional connector filter")
        x_parser.add_argument("--system", help="Optional system filter")
        x_parser.add_argument("--no-attachments", action="store_true", help="Exclude attachments")
        x_parser.add_argument(
            "--material-only",
            action="store_true",
            help="Stage only initial/material revisions and skip trivial churn",
        )
        x_parser.add_argument("--consumer", help="Optional consumer cursor/state name")

    x_ticket = x_sub.add_parser("jira-ticket", help="Export normalized Jira ticket JSON + receipt for The Engineer")
    _add_bucket_arg(x_ticket)
    x_ticket.add_argument("--receipt", required=False, dest="receipt_id", help="Receipt ID (rcpt-...)")
    x_ticket.add_argument("--out", required=True, help="Destination private directory")
    x_ticket.add_argument(
        "--material-only",
        action="store_true",
        help="Skip trivial revisions and export only material ticket updates",
    )
    x_ticket.add_argument("--consumer", help="Consumer cursor name for incremental Jira ticket export")
    x_ticket.add_argument("--since-seq", type=int, default=None, help="Export tickets changed after seq N")

    return parser


def run(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        if args.domain == "bucket":
            bucket = _resolve_bucket(args.bucket)
            if args.action == "init":
                root = bucket.initialize()
                _print_json({"bucket": str(root), "status": "initialized"})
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
            return 0

        if args.domain == "dropbox":
            bucket = _resolve_bucket(args.bucket)
            summary = scan_dropbox(
                bucket,
                args.dropbox_dir,
                system=args.system,
                explicit_cui=args.cui,
                explicit_markings=args.marking,
                source_scope=args.source_scope,
            )
            _print_json(summary)
            return 0

        if args.domain == "email":
            rclone_remote = getattr(args, "sub_rclone_remote", None) or args.rclone_remote
            if args.action == "setup":
                cfg_path = save_mail_setup(
                    args.webapp_url,
                    rclone_remote=rclone_remote,
                    config_file=Path(args.config) if args.config else None,
                )
                _print_json({"config_path": str(cfg_path), "status": "saved"})
                return 0
            if args.action == "eml-list":
                for msg in list_local_eml(args.inbox_dir, limit=args.max_results):
                    print(f"{msg['id']}\t{msg['date'][:31]}\t{msg['from'][:40]}\t{msg['subject']}")
                return 0
            if args.action == "eml-get":
                eml_path = Path(args.eml_path)
                raw_eml = read_regular_file_bytes(eml_path, error_cls=EmailConnectorError)
                parsed, _ = parse_eml_bytes(raw_eml, default_id=eml_path.stem)
                print(message_to_markdown(parsed), end="")
                return 0
            if args.action == "eml-collect":
                bucket = _resolve_bucket(args.bucket)
                stored = collect_local_eml(
                    bucket,
                    args.source_path,
                    system=args.system,
                    include_attachments=not args.no_attachments,
                    explicit_cui=args.cui,
                    explicit_markings=args.marking,
                )
                _print_stored_receipts(stored, include_completeness=False, include_attachments=True)
                return 0

            client = _build_gmail_client(args.config, rclone_remote)
            if args.action == "whoami":
                _print_json(client.whoami())
            elif args.action == "search":
                for m in client.search_messages(args.query, max_results=args.max_results):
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
                if not args.message_ids and not args.query:
                    raise EmailConnectorError("Specify --id <ID> or --query <QUERY> for email collect")
                bucket = _resolve_bucket(args.bucket)
                stored = client.collect_messages(
                    bucket,
                    message_ids=args.message_ids,
                    query=args.query,
                    max_results=args.max_results,
                    include_attachments=not args.no_attachments,
                    explicit_cui=args.cui,
                    explicit_markings=args.marking,
                )
                _print_stored_receipts(stored)
            return 0

        if args.domain == "jira":
            if args.action == "collect-xml":
                bucket = _resolve_bucket(args.bucket)
                stored = collect_jira_xml(
                    bucket,
                    args.source_path,
                    explicit_cui=args.cui,
                    explicit_markings=args.marking,
                )
                _print_stored_receipts(stored, id_field="key", include_completeness=False)
                return 0

            client = _build_atlassian_client(args.config)
            if args.action == "whoami":
                me = client.jira_whoami()
                print(
                    f"{me.get('displayName', '-')} <{me.get('emailAddress', '?')}> accountId={me.get('accountId', '-')}"
                )
            elif args.action == "mine":
                for issue in client.search_jira(
                    "assignee = currentUser() AND resolution = Unresolved ORDER BY updated DESC"
                ):
                    print(format_jira_row(issue))
            elif args.action == "search":
                for issue in client.search_jira(args.jql, limit=args.limit):
                    print(format_jira_row(issue))
            elif args.action == "get":
                issue = client.get_jira_issue(args.key)
                print(jira_issue_to_markdown(issue, client.base_url), end="")
            elif args.action == "collect":
                if not args.keys and not args.jql:
                    raise AtlassianError("Specify --key <KEY> or --jql <JQL> for jira collect")
                bucket = _resolve_bucket(args.bucket)
                stored = client.collect_jira_issues(
                    bucket,
                    keys=args.keys,
                    jql=args.jql,
                    limit=args.limit,
                    include_attachments=not args.no_attachments,
                    explicit_cui=args.cui,
                    explicit_markings=args.marking,
                )
                _print_stored_receipts(stored, id_field="key")
            return 0

        if args.domain == "confluence":
            client = _build_atlassian_client(args.config)
            if args.action == "spaces":
                for sp in client.list_confluence_spaces(limit=args.limit):
                    print(f"{sp.get('key', '-')}\t{sp.get('type', '-')}\t{sp.get('name', '')}")
            elif args.action == "search":
                for page in client.search_confluence_pages(args.cql, limit=args.limit):
                    ver = (page.get("version") or {}).get("number", "-")
                    sp = (page.get("space") or {}).get("key", "-")
                    print(f"{page.get('id')}\t{sp}\tv{ver}\t{page.get('title', '')}")
            elif args.action == "get":
                page = client.get_confluence_page(args.page_id)
                print(confluence_page_to_markdown(page, client.confluence_base), end="")
            elif args.action == "collect":
                if not args.page_ids and not args.space_key and not args.cql:
                    raise AtlassianError("Specify --page-id, --space, or --cql for confluence collect")
                bucket = _resolve_bucket(args.bucket)
                stored = client.collect_confluence(
                    bucket,
                    page_ids=args.page_ids,
                    space_key=args.space_key,
                    cql=args.cql,
                    limit=args.limit,
                    include_attachments=not args.no_attachments,
                    explicit_cui=args.cui,
                    explicit_markings=args.marking,
                )
                _print_stored_receipts(stored, id_field="page_id", include_version=True)
            return 0

        if args.domain == "changes":
            bucket = _resolve_bucket(args.bucket)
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

        if args.domain == "export":
            bucket = _resolve_bucket(args.bucket)
            if args.action == "librarian-drop":
                _print_json(
                    export_librarian_drop(
                        bucket,
                        args.out,
                        actor=args.actor,
                        reason=args.reason,
                        connector=args.connector,
                        system=args.system,
                        include_attachments=not args.no_attachments,
                        material_only=args.material_only,
                        consumer=args.consumer,
                    )
                )
            elif args.action == "cohort-inbox":
                _print_json(
                    export_cohort_inbox(
                        bucket,
                        args.out,
                        connector=args.connector,
                        system=args.system,
                        include_attachments=not args.no_attachments,
                        material_only=args.material_only,
                        consumer=args.consumer,
                    )
                )
            elif args.action == "jira-ticket":
                _print_json(
                    export_jira_ticket(
                        bucket,
                        args.receipt_id,
                        args.out,
                        material_only=args.material_only,
                        consumer=args.consumer,
                        since_seq=args.since_seq,
                    )
                )
            return 0

    except (BucketError, ConfigError, DropboxError, EmailConnectorError, AtlassianError) as exc:
        print(f"collector error: {exc}", file=sys.stderr)
        return 1

    return 0


def main() -> None:
    sys.exit(run())
