# The Collector

The Collector copies records and files from your team's external tools (Jira,
Confluence, Gmail, `.eml` mail exports, Google Drive, ServiceNow, and local dropbox folders) into a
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
[`profiles.example.json`](src/collector/data/profiles.example.json)) to set each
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

`collector sync` prints one JSON summary and exits `1` when any receipt in it is partial, so a
scheduler that treats non-zero as failure alerts on partial runs. Receipts already written stay valid and
the next run retries the missing items. See the
[sync exit contract](docs/design/architecture.md#5-connector-contracts).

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
reproduces the same results.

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

- **What is copied:** blobs, receipts, `index/`, `state/` and `collector-bucket.json`, put-if-absent, with a
  `collector.backup/v1` snapshot manifest written last. Pin `--expect-manifest-sha256` (store it outside the
  remote) to detect a replaced manifest.
- **Refusals and verification:** backup refuses to publish an unrestorable snapshot, and restore refuses a
  non-empty destination, any digest mismatch, or a missing object, then runs the full byte-level
  `bucket verify` and removes a failed restore. Details:
  [Off-Host Backup](docs/design/architecture.md#off-host-backup-collectorbackupv1).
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

- Only files below the profile's `gdrive.collect_roots` are read. With a profile, `--folder` and `--drive-id`
  must be among them. Run `collector inventory scan` first to see what exists and where.
- The command exits `1` when the run is partial (errors, or the `--max` limit was reached), for
  `gdrive collect` and for `sync`. Receipts already written stay valid; rerun to finish a large tree.
- Handoff uses `collector export librarian-drop` or `cohort-inbox`. Renditions, identity and versions, re-runs,
  `unobserved` reporting, and handling:
  [Google Drive](docs/design/architecture.md#5-connector-contracts).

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

- A profile lists `servicenow.allow_tables`, optional per-table `servicenow.queries`, `servicenow.include_drafts`,
  and `servicenow.cmdb_classes` (required for `cmdb_ci` and `cmdb_rel_ci`). Any other table is refused before a
  request is sent.
- A scan that shows fewer rows than `X-Total-Count`, or any child read other than `complete`, makes the receipt
  `partial` and holds the cursor; rerun to finish. Retained records that a complete `collect --all` no longer
  shows print `unobserved in scope (not deleted)` and never change the exit code.
- Structured JSON reaches `the_librarian` through `collector export evidence-batch`; `librarian-drop` and
  `cohort-inbox` stage prose and documents only.
- Pagination, rate limits, ACL row drops, child records, materiality, CMDB topology, and missing records:
  [ServiceNow](docs/design/architecture.md#5-connector-contracts).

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

- Credentials are the Drive credentials above. Never pass a token on the command line.
- An item a complete full scan no longer sees becomes `state: unobserved` (lost access is not deletion).
  `--full-rescan` forces a full scan; later scans read the Drive changes feed.
- A profile's `gdrive.collections` and `gdrive.allow_drives` list what may be scanned. CUI items appear only
  with `--include-cui`.
- Identity, scope, incremental cursors and the receipt join:
  [Derived Inventory](docs/design/architecture.md#derived-inventory-indexinventorysqlite-collectorinventoryv1).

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
- Adopting a legacy publisher checkpoint for docbank: [`docs/docbank-legacy-adoption.md`](docs/docbank-legacy-adoption.md)
- Policy holds for docbank publishing: [`docs/docbank-policy-holds.md`](docs/docbank-policy-holds.md)
- Read-only Google Chat connector, space discovery, and WSL/remote sign-in: [`docs/gchat-connector.md`](docs/gchat-connector.md)
- Polling Google Drive changes: [`docs/gdrive-changes.md`](docs/gdrive-changes.md)
- Shared Google OAuth, direct Gmail history feed, and health status: [`docs/google-oauth-and-gmail-history.md`](docs/google-oauth-and-gmail-history.md)
- Meet transcripts and Gemini notes that others organize: [`docs/gdrive-shared-with-me-meet.md`](docs/gdrive-shared-with-me-meet.md)
- Google Docs that exceed Drive's export size limit: [`docs/gdrive-export-size-limit.md`](docs/gdrive-export-size-limit.md)
- Publishing original artifact bytes to a docbank vault: [`docs/docbank-primary-mode.md`](docs/docbank-primary-mode.md)
- Publishing to a docbank vault: [`docs/docbank-publish.md`](docs/docbank-publish.md)
- Replaying every retained revision to a docbank vault: [`docs/docbank-history.md`](docs/docbank-history.md)
- Versioning policy, stable and experimental contracts: [`docs/versioning-and-compatibility.md`](docs/versioning-and-compatibility.md)
- Contributing guide: [`CONTRIBUTING.md`](CONTRIBUTING.md)

## Before opening a PR

```bash
ruff check src tests
python3 -X dev -W error::ResourceWarning -m unittest discover -s tests -p 'test_*.py' -v
```

## License

This project is in the public domain within the United States, and copyright
and related rights in the work worldwide are waived through the
[CC0 1.0 Universal public domain dedication](LICENSE.md). See
[CONTRIBUTING.md](CONTRIBUTING.md) for contribution guidelines.
