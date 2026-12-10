# The Collector

The Collector (`GSA/the_collector`) is a stdlib-only Python (`>=3.14`) tool that
centralizes read-only external source connectors and local dropbox intake into a
private, content-addressed bucket emitting `collector.receipt/v1` provenance
sidecars.

It separates Bronze source transport and raw byte retention from downstream
Silver qualification, Gold cross-domain analysis, and coding execution:

- **The Collector (Bronze)** fetches read-only upstream sources (Gmail web app +
  `.eml`, Atlassian Jira REST + RSS/XML exports, Atlassian Confluence REST
  spaces/pages, local `human-dropbox` folders, and planned Google Drive /
  ServiceNow connectors), stores immutable blobs by SHA-256 with `0700`/`0600`
  permissions, records `collector.receipt/v1` provenance and CUI markings, and
  stages deterministic local exports.
- **[The Librarian](https://github.com/GSA/the_librarian) (Silver — Business
  Context & Ontology)** performs offline extraction, standing-policy
  qualification, normalized work-item/CMDB projections, evidence-backed
  business-process ontologies, contradiction-driven claim corrections, and
  confidence-qualified MCP retrieval to educate downstream agents.
- **The Explorer (`GSA/the_explorer`, Silver — Code/Cloud + Gold)** indexes
  read-only code mirrors and cloud wiring and correlates them with The Librarian
  for dead-code archival, cross-repo refactors, and service consolidation.
- **[The Engineer](https://github.com/GSA/the_engineer)** runs the local
  agentic coding platform and consumes normalized Jira ticket renditions
  (`collector export jira-ticket`) for human-approved Kata task decomposition.

## Requirements and Installation

Requires Linux or macOS and **Python 3.14+** (no third-party runtime packages):

```bash
python3 -m venv .venv
.venv/bin/pip install -e .
.venv/bin/collector --help
```

## Product vs. Instance Operating Model

Keep `~/the_collector` as a clean product checkout with zero retained data.
For live collection, create a separate **instance clone** (for example
`~/alpha-collector`) whose state, retained buckets, outboxes, and multi-project
routing live entirely inside gitignored `.local/` and `config/*.local.json`:

```bash
git clone https://github.com/GSA/the_collector.git ~/alpha-collector
cd ~/alpha-collector
python3 -m venv .venv
.venv/bin/pip install -e .

# Initialize .local/instance.json, config/profiles.local.json (0600),
# and per-profile .local/bucket/<profile>/, .local/state/<profile>/,
# .local/outbox/<profile>/, and .local/runbook/ (0700):
.venv/bin/collector init-instance --instance-name alpha-collector
.venv/bin/collector profile list
.venv/bin/collector profile validate
```

Edit `config/profiles.local.json` (mode `0600`, seeded from
[`config/profiles.example.json`](config/profiles.example.json)) to declare each
profile's `audience`, `handling` floor (`source_scope`, `cui`, `markings`),
allowlisted `jira.allow_projects` and `confluence.allow_spaces`, and target
consumer outboxes:

```bash
# Run profile-scoped collection and stage consumer outboxes:
collector sync --profile alpha-program --export

# Or run individual commands scoped to a profile's allowlist, bucket, and outbox:
collector --profile alpha-program jira collect --key ALPHA-101
collector --profile alpha-program confluence collect --space ALPHA --max 50
collector --profile alpha-program export librarian-drop
collector --profile alpha-program bucket verify
```

### Upgrading an Instance

```bash
cd ~/alpha-collector
git pull --ff-only
.venv/bin/pip install -e .
.venv/bin/collector init-instance
.venv/bin/collector profile validate
.venv/bin/collector --profile alpha-program bucket verify
```

## Quick Start (Standalone Bucket)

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
collector jira collect --jql "project = PROJ" --incremental
collector jira collect-xml ~/exports/PROJ-101.xml

# Confluence (canonical numeric page_id + version.number retention)
collector confluence spaces
collector confluence search 'space = "ENG" AND type = page'
collector confluence collect --space ENG --max 50 --incremental

# Inspect persisted per-scope watermarks and sync lag:
collector status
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
- Diff & Materiality JSON Schema: [`schemas/collector-diff-v1.schema.json`](schemas/collector-diff-v1.schema.json)

## Development Checks

```bash
ruff check src tests
python3 -X dev -W error::ResourceWarning -m unittest discover -s tests -p 'test_*.py' -v
```

## License

Public domain worldwide under [CC0 1.0 Universal](LICENSE.md).
