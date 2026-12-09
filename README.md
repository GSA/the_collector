# The Collector

The Collector (`GSA/the_collector`) is a stdlib-only Python (`>=3.14`) tool that
centralizes read-only external source connectors and local dropbox intake into a
private, content-addressed bucket emitting `collector.receipt/v1` provenance
sidecars.

It separates external transport and raw byte retention from downstream indexing
and execution:

- **The Collector** fetches read-only upstream sources (Gmail web app + `.eml`,
  Atlassian Jira REST + RSS/XML exports, Atlassian Confluence REST spaces/pages,
  and local `human-dropbox` folders), stores immutable blobs by SHA-256 with
  `0700`/`0600` permissions, records `collector.receipt/v1` provenance and CUI
  markings, and stages local `.librarian-drop` or cohort exports.
- **[The Librarian](https://github.com/GSA/the_librarian)** performs offline
  extraction, standing-policy model qualification, claim corrections, and
  confidence-qualified MCP retrieval.
- **[The Engineer](https://github.com/GSA/the_engineer)** consumes normalized
  Jira ticket renditions (`collector export jira-ticket`) for human-approved
  Kata task decomposition.

## Requirements and Installation

Requires Linux or macOS and **Python 3.14+** (no third-party runtime packages):

```bash
python3 -m venv .venv
.venv/bin/pip install -e .
.venv/bin/collector --help
```

## Quick Start

### 1. Initialize and verify a private bucket

Buckets refuse tracked Git paths and enforce `0700`/`0600` permissions:

```bash
export COLLECTOR_BUCKET_DIR="$HOME/.local/share/the_collector/bucket"
collector bucket init --bucket "$COLLECTOR_BUCKET_DIR"
collector bucket verify
```

### 2. Local file dropbox (`human-dropbox`)

Scans regular files without following symlinks, skips OS/browser noise such as
`:Zone.Identifier` streams and partial downloads, detects CUI banners, and
automatically extracts normalized ticket renditions from single-issue Jira XML
exports:

```bash
collector dropbox scan ~/dropbox-inbox
collector bucket list --latest-only
```

### 3. Read-only Gmail web app and `.eml` files

Deploy [`integrations/gmail/gmail-webapp.gs`](integrations/gmail/gmail-webapp.gs)
and [`integrations/gmail/appsscript.json`](integrations/gmail/appsscript.json)
(`gmail.readonly`, *Execute as: Me*, *Who has access: Only myself*):

```bash
collector email setup "https://script.google.com/macros/s/.../exec" --rclone-remote my-google-remote
collector email whoami
collector email search "newer_than:7d" --max 10
collector email collect --query "label:important newer_than:7d"

# Local RFC 5322 .eml files (with MIME attachment extraction):
collector email eml-list ~/mail-inbox
collector email eml-collect ~/mail-inbox
```

### 4. Read-only Atlassian Jira and Confluence

Configure `~/.config/the_collector/atlassian.env` (`chmod 600`):

```ini
COLLECTOR_ATLASSIAN_BASE=https://example.atlassian.net
COLLECTOR_ATLASSIAN_EMAIL=operator@example.org
COLLECTOR_ATLASSIAN_TOKEN=your-api-token
```

```bash
# Jira (REST v3 JQL search + REST v2 issue & attachment retention + XML intake)
collector jira whoami
collector jira search "project = PROJ ORDER BY updated DESC" --max 20
collector jira collect --key PROJ-101 --key PROJ-102
collector jira collect-xml ~/exports/PROJ-101.xml

# Confluence (canonical numeric page_id + version.number retention)
collector confluence spaces
collector confluence search 'space = "ENG" AND type = page'
collector confluence collect --space ENG --max 50
```

### 5. Inspect change feed and stage local exports for The Librarian and The Engineer

```bash
# Inspect append-only change events and acknowledge consumer cursors:
collector changes list --consumer falcon-librarian --material-only --json
collector changes ack --consumer falcon-librarian --seq 12

# Marked .librarian-drop directory with v1 .submission.json descriptors and correction_of chaining:
collector export librarian-drop --out ~/.local/share/the_collector/drop --consumer falcon-librarian --material-only

# Cohort --inbox tree for `python -m tools.intake.cohort`:
collector export cohort-inbox --out ~/.local/share/the_collector/cohort-inbox --consumer falcon-librarian --material-only

# Normalized Jira ticket JSON + receipt (single receipt or incremental consumer batch) for The Engineer:
collector export jira-ticket --receipt rcpt-0123456789abcdef01234567 --out ~/.local/share/the_collector/ticket
collector export jira-ticket --consumer engineer --material-only --out ~/.local/share/the_collector/tickets
```

## Architecture and Schema

- Architecture and authority boundary: [`docs/design/architecture.md`](docs/design/architecture.md)
- Receipt JSON Schema: [`schemas/collector-receipt-v1.schema.json`](schemas/collector-receipt-v1.schema.json)

## Development Checks

```bash
ruff check src tests
python3 -X dev -W error::ResourceWarning -m unittest discover -s tests -p 'test_*.py' -v
```

## License

Public domain worldwide under [CC0 1.0 Universal](LICENSE.md).
