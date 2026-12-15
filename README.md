# The Collector

The Collector copies records and files from your team's external tools (Jira,
Confluence, Gmail, `.eml` mail exports, Google Drive, and local dropbox folders) into a
private local bucket. Every item is stored once by SHA-256 hash alongside a
provenance receipt (`collector.receipt/v1`) that records its origin, version,
and handling markings.

## Key guarantees

- **Strictly read-only:** Connectors only read upstream sources (`GET` requests
  and `gmail.readonly`). They never edit, upload, relabel, or delete upstream
  records.
- **Private by default:** Retained buckets enforce owner-only permissions
  (`0700`/`0600`) and refuse paths tracked by Git. Credential files enforce
  owner-only (`0600`) permissions and should be stored outside Git repositories
  (for example under `~/.config/the_collector/`).
- **Honest provenance and noise filtering:** Incremental syncs track watermarks,
  preserve exact upstream versions (`null` when none exists), and classify each
  update as `material` (real content/status changes) or `trivial` (background
  churn) so downstream tools only re-process meaningful updates.

## How the tools fit together

The Collector is the **Bronze** acquisition layer in a four-product open-source
suite:

| Product | Layer | Role |
| --- | --- | --- |
| **The Collector** (`GSA/the_collector`) | **Bronze** | Read-only source connectors, immutable SHA-256 blob storage, `collector.receipt/v1` provenance, and local outbox staging |
| [The Librarian](https://github.com/GSA/the_librarian) | **Silver (Business)** | Document extraction, standing-policy review, claim corrections, and source-cited MCP retrieval for agents |
| **The Explorer** (`GSA/the_explorer`, planned) | **Silver (Code/Cloud) + Gold** | Read-only repository/cloud graph indexing correlated with Librarian business context |
| [Engineer](https://github.com/GSA/the_engineer) | **Coding Platform** | Local AI workstation consuming normalized Jira exports (`collector export jira-ticket`) for Kata tasks |

## Requirements and install

Requires Linux or macOS and **Python 3.14+** (standard library only; zero
third-party runtime dependencies):

```bash
python3 -m venv .venv
.venv/bin/pip install -e .
.venv/bin/collector --help
```

## Choose your setup

### Option A: Dedicated program instance with profiles (recommended)

Keep a clean product clone if developing, and create a separate **instance
clone** (for example `~/alpha-collector`) for live data. Instance state,
buckets, watermarks, and outboxes stay inside gitignored `.local/` and
`config/*.local.json`:

```bash
git clone https://github.com/GSA/the_collector.git ~/alpha-collector
cd ~/alpha-collector
python3 -m venv .venv
.venv/bin/pip install -e .

# Create .local/instance.json, config/profiles.local.json (0600),
# and per-profile .local/{bucket,state,outbox}/<profile>/ + .local/runbook/ (0700):
.venv/bin/collector init-instance --instance-name alpha-collector
```

Edit `config/profiles.local.json` (seeded from
[`config/profiles.example.json`](config/profiles.example.json)) to set each
profile's `audience`, `handling` floor (`source_scope`, `cui`, `markings`),
allowlisted `jira.allow_projects` and `confluence.allow_spaces`, and target
consumer outboxes. Validate and sync:

```bash
.venv/bin/collector profile list
.venv/bin/collector profile validate

# Run allowlisted collection and stage downstream exports for a profile:
.venv/bin/collector sync --profile alpha-program --export
.venv/bin/collector --profile alpha-program bucket verify
```

`collector sync` prints one JSON summary. It exits `1` when any Gmail, Jira, Confluence, ServiceNow, or
Drive receipt in the summary has `scan_completeness` other than `complete` (a partial run). Receipts already
written stay valid, and the next run retries the missing items. It exits `0` otherwise. A scheduler that
treats non-zero as failure therefore alerts on partial runs, and `collector-container loop` stops on one.
The summary lists `servicenow_unobserved`: retained ServiceNow records that a complete scan no longer
shows (not deletions; see [ServiceNow](#6-servicenow-collector-servicenow)). Sync scans are bounded and
incremental, so the list shows records that an earlier `servicenow collect --all` found missing. Unobserved
records do not change the exit code.

To upgrade an existing instance later:

```bash
cd ~/alpha-collector
git pull --ff-only
.venv/bin/pip install -e .
.venv/bin/collector init-instance
.venv/bin/collector profile validate
.venv/bin/collector --profile alpha-program bucket verify
```

### Option B: Standalone single bucket

If you only need one local bucket without multi-project profiles, point
`COLLECTOR_BUCKET_DIR` outside any tracked Git path (or pass `--bucket` on
commands):

```bash
export COLLECTOR_BUCKET_DIR="$HOME/.local/share/the_collector/bucket"
collector bucket init --bucket "$COLLECTOR_BUCKET_DIR"
collector bucket verify
```

### Fast lookups over large buckets (optional)

`collector bucket query` answers filter questions from a disposable SQLite
catalog at `index/catalog.sqlite` (Python stdlib `sqlite3`, mode `0600`)
instead of reading every receipt file. The catalog is a cache. `blobs/sha256/`
and `receipts/` stay the only source of truth, and `collector bucket verify`
still re-hashes every blob and receipt on disk and never reads the catalog.

```bash
collector bucket reindex                       # build or rebuild from receipts/
collector bucket query --connector jira --latest-only
collector bucket query --cui --since 2026-01-01T00:00:00Z --until 2026-02-01T00:00:00Z
collector bucket query --upstream-id PROJ-1 --scan-completeness partial
collector bucket query --marking "CUI//SP-PRVCY" --source-scope internal
collector bucket check-index                   # exit 1 when catalog and receipts/ differ
```

The catalog stores the last `changes.jsonl` `seq` it covers. Recording a
receipt updates an existing catalog; recording never creates one. `query`
rebuilds a missing, corrupt, or stale catalog (use `--no-rebuild` to fail
instead). Off-host backups skip the catalog; run `bucket reindex` after a
restore. Deleting `index/catalog.sqlite` and running `bucket reindex`
reproduces the same results. `PYTHONPATH=src python3 scripts/bench_catalog.py`
compares scan and catalog timing on a synthetic bucket.

## Containers (Docker, Kubernetes, AWS ECS)

[`Containerfile`](Containerfile) builds a generic, stdlib-only image that runs as a
non-root numeric user (`COLLECTOR_UID`/`COLLECTOR_GID`, default `10001`). It contains
no profiles, credentials, or customer data. Build the Librarian intake image with the
same UID/GID so both containers own the handoff volume identically.

```bash
docker build -f Containerfile --build-arg COLLECTOR_UID=10001 --build-arg COLLECTOR_GID=10001 -t the-collector .
```

Every platform mounts the same paths:

| Path in container | Purpose | Mount |
| --- | --- | --- |
| `/var/lib/collector` (`COLLECTOR_INSTANCE_ROOT`) | `config/profiles.local.json` (`0600`), `bucket/<profile>`, `state/<profile>` (`0700`), optional `dropbox/<profile>` | Private persistent volume (PVC, EFS access point) |
| `/mnt/intake-handoff` (`COLLECTOR_HANDOFF_ROOT`) | `<profile>/cohort-inbox`, written by `collector sync --export --material-only` | Shared volume; the Librarian intake container mounts it `:ro` |
| `/etc/collector/profiles.json` (`COLLECTOR_PROFILES_SOURCE`) | Declarative profile manifest, copied to the volume as `0600` on every start | Read-only file, ConfigMap, or secret |
| `COLLECTOR_PROFILES_JSON` | Inline manifest alternative to the file (takes precedence); suits ECS, where an SSM parameter can be injected as an environment variable | Environment |
| `COLLECTOR_ATLASSIAN_*`, `COLLECTOR_MAIL_*` | Credentials as environment variables (Secrets Manager, SSM, Kubernetes `Secret`) | Environment; no `.env` file needed |
| `/run/secrets/collector` (`COLLECTOR_CONFIG_DIR`) | Optional mounted `atlassian.env` / `mail.env` (must be `0600`) | Secret mount |

The `collector-container` entrypoint takes one mode argument. Each mode first runs an
idempotent bootstrap (`init-instance` and profile validation) on the volume:

| Mode | Behavior |
| --- | --- |
| `once` (default) | `collector sync --profile $COLLECTOR_PROFILE --export --material-only`; for ECS scheduled tasks and Kubernetes `CronJob`s |
| `loop` | Repeats `once` every `COLLECTOR_SYNC_INTERVAL_SECONDS` (default `3600`); `COLLECTOR_SYNC_MAX_ITERATIONS` bounds it; stops on `SIGTERM` |
| `verify` | `collector bucket verify` for the profile; use as a health check |
| `bootstrap` | Initialize the volume and print the instance summary |
| other | Any `collector` subcommand, for example `profile list` |

Exit code `78` means the volume, manifest, or environment is unusable. Start from
[`config/profiles.container.example.json`](config/profiles.container.example.json) and
the templates in [`deploy/compose`](deploy/compose/compose.yaml),
[`deploy/kubernetes`](deploy/kubernetes/collector.yaml), and
[`deploy/ecs`](deploy/ecs/task-definition.json) (Fargate with two EFS access points).
The templates use synthetic identifiers; replace them before use.

Volume ownership matters because the entrypoint enforces `0700` and refuses to continue
if it cannot. Kubernetes: the template's `volume-permissions` init container hands fresh
PVCs to the collector UID/GID. ECS: create both EFS access points with
`posixUser` and `creationInfo` set to the collector UID/GID and permissions `0700`, and
store the profile manifest in an SSM parameter referenced by `COLLECTOR_PROFILES_JSON`.
Docker named volumes inherit the image's ownership automatically; for bind mounts,
`chown` the host directory to the collector UID/GID first.

## Off-host backup and restore drill

`collector bucket backup` copies a bucket to a remote **without ever deleting
or overwriting** remote objects. `collector bucket restore-verify` proves the
copy is usable. Local deletion or corruption never propagates to the remote.

```bash
# Back up (one remote directory or S3 prefix per profile):
collector --profile alpha-program bucket backup \
  --remote s3://example-evidence/alpha-program --kms-key-id alias/example-collector

# Restore the latest snapshot into a NEW or empty private directory and verify it:
collector --profile alpha-program bucket restore-verify \
  --remote s3://example-evidence/alpha-program \
  --dest "$HOME/restore-drill" --expect-manifest-sha256 <manifest_sha256 from backup>
```

- **What is copied:** `blobs/sha256/` and `receipts/` objects (put-if-absent),
  plus `index/`, `state/` (cursors, consumer state) and `collector-bucket.json`
  as hash-named files named in a `collector.backup/v1` snapshot manifest. The
  bucket is read under its lock, so no live file is copied piecemeal. The `.bucket.lock` file is never copied.
- **Snapshot publication:** snapshot ids carry a publication ordinal (`snap-000002-...`) so the latest snapshot is unambiguous. The manifest is written last. A snapshot with no
  manifest is invisible to restore. Pin `--expect-manifest-sha256` (store it
  outside the remote) to detect a replaced manifest.
- **Refusals:** backup stops if a local blob fails its SHA-256 name check, a
  receipt or index/change-feed entry references a missing item, or an existing
  remote object differs from the local bytes; it never publishes an unrestorable
  snapshot. Restore stops on any remote object whose SHA-256 differs, a missing
  object, a non-empty destination, a destination inside the live bucket or
  the remote, or cursors from another profile. A failed restore removes what it
  wrote.
- **Verification:** restore runs the full byte-level `bucket verify`, checks
  that index history and the change feed reference only restored receipts, and
  audits that every restored directory is `0700` and every file `0600`.
- **Remotes:** a local directory (private `0700`/`0600`) or `s3://bucket/prefix`
  through the `aws` CLI (credentials from the normal AWS environment). S3
  uploads use `--if-none-match "*"` and SSE-KMS (`--kms-key-id`).

### Required S3 controls (CUI retention)

POSIX modes do not carry over to object storage, so configure the destination
bucket before the first backup:

1. **Versioning** on, and **Object Lock** enabled at bucket creation with a
   default retention (`COMPLIANCE` for CUI retention periods; `GOVERNANCE`
   only for drills).
2. **Default encryption** SSE-KMS with a customer-managed key; deny
   `PutObject` requests that are not `aws:kms`. Block all public access and
   require TLS (`aws:SecureTransport`).
3. **IAM for the backup role:** allow `s3:PutObject`, `s3:GetObject` and
   `s3:ListBucket` on the prefix plus `kms:GenerateDataKey` and `kms:Decrypt`.
   Do **not** grant `s3:DeleteObject*`, `s3:PutBucketPolicy`,
   `s3:PutObjectRetention` or `s3:BypassGovernanceRetention`. Use a separate
   read-only role for restore drills.
4. **One prefix per profile** with its own policy, so profile isolation holds
   off-host. A remote prefix is bound to its first profile and refuses others.
5. Run the restore drill on a schedule and after any bucket-policy change.

## Connectors

Pass `--profile <name>` before the subcommand when running inside a profile
instance (for example `collector --profile alpha-program jira ...`).

### 1. Local file dropbox (`collector dropbox`)

Scans regular files without following symlinks, skips browser/OS noise
(`:Zone.Identifier`, `.DS_Store`, partial downloads), detects CUI banners, and
automatically extracts normalized ticket renditions from single-issue Jira XML
exports:

```bash
collector dropbox scan ~/dropbox-inbox
collector bucket list --latest-only
```

### 2. Atlassian Jira and Confluence (`collector jira`, `collector confluence`)

Create `~/.config/the_collector/atlassian.env` with owner-only permissions
(`chmod 600`):

```ini
COLLECTOR_ATLASSIAN_BASE=https://example.atlassian.net
COLLECTOR_ATLASSIAN_EMAIL=operator@example.org
COLLECTOR_ATLASSIAN_TOKEN=your-api-token
```

```bash
# Jira (JQL search, issue + attachment retention, or offline XML export intake)
collector jira whoami
collector jira search "project = PROJ ORDER BY updated DESC" --max 20
collector jira collect --key PROJ-101 --key PROJ-102
collector jira collect --jql "project = PROJ" --incremental
collector jira collect-xml ~/exports/PROJ-101.xml

# Confluence (numeric page_id + version.number retention with attachments)
collector confluence spaces
collector confluence search 'space = "ENG" AND type = page'
collector confluence collect --space ENG --max 50 --incremental

# Check per-scope sync watermarks and lag:
collector status
```

### 3. Gmail web app and `.eml` files (`collector email`)

For live Gmail access, deploy
[`integrations/gmail/gmail-webapp.gs`](integrations/gmail/gmail-webapp.gs) and
[`integrations/gmail/appsscript.json`](integrations/gmail/appsscript.json) in
Google Apps Script (`gmail.readonly`, *Execute as: Me*, *Who has access: Only
myself*):

```bash
collector email setup "https://script.google.com/macros/s/.../exec" --rclone-remote my-google-remote
collector email whoami
collector email search "newer_than:7d" --max 10
collector email collect --query "label:important newer_than:7d"

# Local RFC 5322 .eml files (extracts body and MIME attachments):
collector email eml-list ~/mail-inbox
collector email eml-collect ~/mail-inbox
```

### 4. Google Drive (`collector gdrive`)

Collects files under folders or shared drives that the owner approved, with read-only `GET` requests
(`drive.readonly`). Put `COLLECTOR_GDRIVE_RCLONE_REMOTE` (an rclone remote holding a read-only token) or
`COLLECTOR_GDRIVE_BEARER_TOKEN` in the environment or a `0600` `gdrive.env`. Never pass a token as an argument.
A token failure (for example, an expired rclone login) is listed under `errors` in the JSON report of
`collector inventory scan` and `collector gdrive collect`. It does not advance a cursor or write a receipt.

```bash
# Approve the scope in the profile first (gdrive.collect_roots: folder or shared-drive IDs):
collector --profile alpha-program gdrive collect
collector --profile alpha-program sync --connector gdrive --export --material-only

# Without a profile, name the roots explicitly:
collector gdrive collect --bucket B --folder 1SyntheticFolderId --drive-id 0ASyntheticDriveA1 --max 200
```

- **Scope.** Only files below a listed root are read. With a profile, `--folder` and `--drive-id` must be
  among its `gdrive.collect_roots`. Trashed files and shortcuts are not collected (shortcuts are listed as
  skipped). Run `collector inventory scan` first to see what exists and where.
- **Renditions.** Binary files keep their exact bytes, checked against Drive's `md5Checksum`. Google Docs,
  Sheets and Slides are exported to `.docx`, `.xlsx` and `.pptx`. Docs and Slides also keep a `plain-text`
  rendition. A file that changes while it is exported is not recorded and is retried on the next run.
- **Identity and versions.** Receipts key on the durable Drive file ID, so a rename or move is not a new
  item. `upstream_version` is `rev:<headRevisionId>;md5:<md5Checksum>` for binary files and
  `v<version>;export=<MIME>` for native files.
- **Re-runs.** The collector compares the upstream version before it fetches bytes. Unchanged items cost one
  metadata read and add no receipt. A changed revision adds a new receipt and keeps the old one. `--max`
  limits fetched files per run, not unchanged ones, so repeated runs finish a large tree.
- **Not seen is not deleted.** After a complete run, items retained from a root that Drive no longer lists
  appear under `unobserved` in the report. Receipts and blobs stay. A partial run never reports `unobserved`.
  Membership per root is kept in rebuildable `state/gdrive-observed.json`, so a file moved between approved
  roots is tracked under its new root without a new receipt.
- **Exit code.** `1` when the run is partial (errors, or the `--max` limit was reached), for `gdrive collect`
  and for `sync`. Receipts already written stay valid.
- **Handling.** Receipts take the profile's handling floor (`--cui`, `--marking`) and detect CUI banners in
  text. Handoff uses the normal exports: `collector export librarian-drop` or `cohort-inbox`. The Librarian
  reviews and selects; this connector sets no review or selection state.

### 5. Other collectors (`collector peers`, `collector locate`)

A collector can use other collectors as read-only sources, so a program-level
collector can track everything beneath its product collectors without
re-collecting each upstream. Declare peers in `config/peers.<profile>.local.json`
(`0600`; template: `config/peers.example.json`):

```bash
collector manifest --profile product-a --json     # publish and print collector.manifest/v1
collector peers validate --profile program-x      # identity, handling floor, cycles, depth
collector sync --profile program-x --connector collector

# Find an item held anywhere below this collector, then get its retained bytes:
collector locate --profile program-x "design-notes.md"
collector resolve --profile program-x rcpt-<24-hex>
```

`reference` mode (default) records provenance and a `via` chain without copying
bytes; `mirror` mode copies SHA-256-verified bytes. Handling never downgrades,
peer cycles are rejected, and peers are never written to. Reference receipts are
skipped by exports until you resolve or mirror them. See
[`docs/design/architecture.md`](docs/design/architecture.md#7-federation-collectors-as-read-only-sources-of-other-collectors).

### 6. ServiceNow (`collector servicenow`)

A strictly read-only (`GET` only) Table API connector for `incident`, `problem`, `change_request`,
`kb_knowledge`, and the CMDB tables `cmdb_ci` and `cmdb_rel_ci`, plus the child records of tickets
(`sys_journal_field`, `sysapproval_approver`, `sys_attachment`). Create
`~/.config/the_collector/servicenow.env` with owner-only permissions (`chmod 600`), using either a bearer
token or a user and password:

```ini
COLLECTOR_SERVICENOW_BASE=https://example.service-now.com
COLLECTOR_SERVICENOW_BEARER_TOKEN=your-token
# or: COLLECTOR_SERVICENOW_USER=svc-reader and COLLECTOR_SERVICENOW_PASSWORD=...
```

```bash
collector servicenow search incident --query "priority<=2" --max 20
collector servicenow get kb_knowledge <sys_id>
collector --profile service-desk servicenow collect incident --incremental
collector --profile service-desk servicenow collect kb_knowledge --sys-id <sys_id>
collector --profile service-desk sync --connector servicenow
collector servicenow collect problem --child-table sys_journal_field --child-table sys_attachment --bucket B
collector servicenow collect cmdb_ci --cmdb-class cmdb_ci_server --cmdb-class cmdb_ci_appl --bucket B
```

- **Allowlist.** A profile lists `servicenow.allow_tables` (ticket, knowledge, CMDB, and child tables), optional per-table
  `servicenow.queries` (encoded queries, AND-ed with any `--query`), and `servicenow.include_drafts`
  (default `false`: `kb_knowledge` collects only `workflow_state=published`). Any other table is refused
  before a request is sent. `get` and `collect --sys-id` apply the same profile query, so a record outside
  the scope is refused. Queries may not contain `^OR`, `^NQ`, `^EQ`, `ORDERBY`, or `GROUPBY`.
- **Stable values.** Requests always send `sysparm_display_value=false`, so records keep raw values and
  internal UTC timestamps. Identity is `(instance, table, sys_id)`; the version is
  `<sys_mod_count>@<sys_updated_on UTC>`.
- **Keyset pagination.** Pages follow `ORDER BY sys_updated_on, sys_id`, never offsets. Ties on one
  timestamp wider than a page continue by `sys_id`. `--incremental` resumes from the cursor watermark minus
  the overlap window. Records already retained at the same version do not count toward `--max`, so bounded runs
  always make progress.
- **Rate limits.** HTTP 429 backs off (honoring `Retry-After`), halves the page size down to a floor of 10,
  and fails after five retries.
- **ACL row drops.** ServiceNow silently omits rows an account cannot read. The scan compares the rows it
  saw with `X-Total-Count` and records the envelope in `metadata.visibility`. A shortfall, or a missing
  count (even when `--max` cuts the scan short), marks the receipts `scan_completeness: "partial"` and holds the cursor back. Field-level masking
  cannot be detected.
- **Outputs.** Each receipt keeps the raw record JSON plus a `structured-record` rendition (the
  normalized record for `the_librarian` structured intake). `kb_knowledge` also gets a `markdown`
  rendition and `metadata.kb_version`. Re-collecting an unchanged `sys_mod_count` and `sys_updated_on`
  returns the existing receipt (`created: false`). Incident JSON is never staged as prose by
  `export librarian-drop` or `export cohort-inbox`.
- **Child records.** List `sys_journal_field`, `sysapproval_approver`, and `sys_attachment` in `allow_tables`
  (or pass `--child-table`) to read comments and work notes, approvals, and attachments for every collected
  `incident`, `problem`, and `change_request`. They have their own ACLs, so each read reports one status in
  the record's `children.status` and `metadata.child_status`: `complete` (an empty list is still complete),
  `incomplete` (rows hidden by ACLs, an unavailable count, or bytes that fail the length or SHA-256 check),
  `denied` (HTTP 401/403), or `failed`. Any status other than `complete` makes the receipt `partial` and holds
  the cursor, so a denied work-note table never looks like a quiet ticket. Attachment bytes come from
  `/api/now/attachment/<sys_id>/file` into the receipt's `attachments`. A change that touches only a child
  (a new comment or attachment) writes a new receipt classified `material`, because incremental runs also
  look for tickets whose child records changed.
- **Materiality.** `problem` and `change_request` follow the incident rules. Row stamps (`sys_mod_count`,
  `sys_updated_on`, `sys_updated_by`) and CMDB `last_discovered` are `trivial`. Any other field, a journal
  entry, an approval, or an attachment change is `material`.
- **CMDB topology.** `cmdb_ci` and `cmdb_rel_ci` need an explicit class allowlist (`servicenow.cmdb_classes` or
  `--cmdb-class`; a CMDB table without one is refused before any request). `cmdb_ci` keeps `sys_class_name`
  for inheritance; a `cmdb_rel_ci` edge is collected only when both its parent and child are in the allowed
  classes. This JSON reaches `the_librarian` through `collector export evidence-batch`, never through
  `export librarian-drop` or `export cohort-inbox`, which stage prose and document formats only (a PDF
  attachment on a ticket is a document and is still staged).
- **Child scope and integrity.** Child reads are bound to the parent ticket (`servicenow.queries` scopes the
  parent table, and a query on a child table is refused). An attachment is kept only when its row declares
  `size_bytes` and a SHA-256 `hash` and the downloaded bytes match both; otherwise the child status is
  `incomplete`.
- **Missing records.** A complete, unbounded, non-incremental scan (`collect --all`, with no `--max` budget) that
  no longer shows a retained record prints `unobserved in scope (not deleted)`. ServiceNow hides retired, reclassified, and unreadable
  records the same way, and `sys_audit_delete` is usually restricted, so nothing is removed or marked deleted.
  State lives in `state/servicenow-observed.json` and can be rebuilt.

## Inventory: what exists upstream and where (`collector inventory`)

The inventory lists files and their locations without collecting content. It stores metadata only
(name, folder path, durable upstream ID, MIME type, size, modified time, revision, owner, trashed
state, shortcut target, handling markings) in a derived SQLite index at `index/inventory.sqlite`
beside the lookup catalog. Delete it any time: a full scan rebuilds it, and backups skip it.

```bash
# Google Drive: My Drive, "shared with me", and named shared drives (read-only token, GET only)
collector --profile alpha-program inventory scan --platform gdrive
collector inventory scan --bucket B --platform gdrive --collection my-drive --collection shared-with-me
collector inventory scan --bucket B --platform gdrive --drive-id 0ASyntheticDriveA1

collector inventory list   --bucket B --mime application/pdf --json
collector inventory search budget --bucket B
collector inventory get gdrive <file-id> --bucket B
collector inventory list   --bucket B --collected     # items that already have a receipt
```

- **Credentials.** `COLLECTOR_GDRIVE_RCLONE_REMOTE` (an rclone remote with a read-only `drive.readonly`
  token) or `COLLECTOR_GDRIVE_BEARER_TOKEN`, from the environment or a `0600` `gdrive.env`.
  Never pass a token on the command line.
- **Identity.** Items key on the durable Drive file ID. A rename or move updates the location of the
  same item. Revisions follow the `upstream_version` rules (`rev:<id>;md5:<md5>` for binary files,
  `v<version>` for Docs, Sheets and Slides).
- **Lost access is not deletion.** An item a complete full scan no longer sees, or that the changes
  feed removes, becomes `state: unobserved`. A partial scan never changes state.
- **Incremental scans.** After one complete full scan, later scans read the Drive changes feed through
  the `collector.cursors/v1` cursor (`inventory:gdrive` connector). An expired token or lost scope
  falls back to a full scan. `--full-rescan` forces one.
- **Profile scope.** A profile's `gdrive.collections` and `gdrive.allow_drives` list what may be scanned.
  Shared drives outside the list are refused. Items inherit the profile's handling floor.
- **CUI.** Items are CUI when the scan or a joined receipt says so. CUI items appear only with
  `--include-cui` (an authorized local audience).
- **Receipt join.** `collected` holds the receipt ID when the item already has a receipt in the bucket.

## Exporting to The Librarian and Engineer

Inspect the append-only change feed or stage deterministic local handoff
directories for downstream consumers (`--material-only` skips trivial upstream
churn):

| Export command | Consumer | Output |
| --- | --- | --- |
| `collector export librarian-drop` | The Librarian (`drop-submit`) | Marked `.librarian-drop` folder with `.submission.json` v1 descriptors and `correction_of` revision chains; opt-in `--receipt-identity` adds receipt ID and upstream key fields for a reader that accepts them |
| `collector export cohort-inbox` | The Librarian (`cohort qualify`) | Deterministic `<system>/<upstream_id>/<filename>` folder tree |
| `collector export jira-ticket` | Engineer (Jira-to-Kata) | Normalized ticket JSON + provenance receipt (and `previous-receipt.json` on updates) |
| `collector export evidence-batch` | The Librarian (structured Silver intake) | `batch.json` (`collector.batch/v1`) + digest-verified blobs for a change-feed window, all revisions |

```bash
# Review and acknowledge consumer change-feed cursors:
collector changes list --consumer alpha-librarian --material-only --json
collector changes ack --consumer alpha-librarian --seq 12

# Stage exports:
collector export librarian-drop --out ~/.local/share/the_collector/drop --consumer alpha-librarian --material-only
collector export cohort-inbox --out ~/.local/share/the_collector/cohort-inbox --consumer alpha-librarian --material-only
collector export jira-ticket --consumer engineer --material-only --out ~/.local/share/the_collector/tickets

# Stage a structured evidence batch (profile required; window defaults to acked seq + 1 .. latest):
collector export evidence-batch --profile alpha-program --consumer alpha-librarian
# ...the consumer registers the batch durably, then acknowledges. Staging never acknowledges:
collector changes ack --profile alpha-program --consumer alpha-librarian --seq 12
```

Re-staging the same window gives a byte-identical manifest, so an interrupted consumer
can replay it safely (`--from-seq N --to-seq M`). Staging fails closed, and writes
nothing, on a missing or altered blob, a bucket that is not the profile's, or handling
stronger than the profile floor. Details: the architecture document, "Structured Evidence Batches".

## Architecture and schemas

- Architecture and authority boundaries: [`docs/design/architecture.md`](docs/design/architecture.md)
- Provenance receipt schema: [`schemas/collector-receipt-v1.schema.json`](schemas/collector-receipt-v1.schema.json)
- Manifest schema: [`schemas/collector-manifest-v1.schema.json`](schemas/collector-manifest-v1.schema.json)
  (additive-only extension policy, `gdrive` and `servicenow` connector values,
  and `upstream_version` rules are in the architecture document)
- Diff and materiality schema: [`schemas/collector-diff-v1.schema.json`](schemas/collector-diff-v1.schema.json)
- Evidence batch schema: [`schemas/collector-batch-v1.schema.json`](schemas/collector-batch-v1.schema.json)
- Contributing guide: [`CONTRIBUTING.md`](CONTRIBUTING.md)

## Development checks

```bash
ruff check src tests
python3 -X dev -W error::ResourceWarning -m unittest discover -s tests -p 'test_*.py' -v
```

## License

This project is in the public domain within the United States, and copyright
and related rights in the work worldwide are waived through the
[CC0 1.0 Universal public domain dedication](LICENSE.md). See
[CONTRIBUTING.md](CONTRIBUTING.md) for contribution guidelines.
