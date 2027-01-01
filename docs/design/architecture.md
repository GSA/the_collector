# The Collector Architecture and Provenance Contract (`collector.receipt/v1`)

## 1. Purpose and Separation of Authority

The Collector (`GSA/the_collector`) centralizes external source transport,
human-dropped file scanning, content-addressed byte retention, and origin
provenance so downstream tools stay local, zero-network, and focused on their
own authority boundaries:

- **The Collector (`the_collector`)** owns:
  - Read-only external source connectors (Gmail Apps Script web app + `.eml`
    files, Atlassian Jira REST + Jira RSS/XML exports, Atlassian Confluence
    REST spaces/pages, Google Drive folders and shared drives, and ServiceNow Table API records).
  - Local file dropbox scanning (`human-dropbox`), filtering OS/browser sidecars
    such as Windows `:Zone.Identifier` streams, temporary files, and symlinks.
  - Immutable content-addressed blob storage (`blobs/sha256/<prefix>/<sha256>`)
    with `0700` directory and `0600` file permissions and Git-tracking refusal.
  - Canonical `collector.receipt/v1` provenance receipts recording exact origin
    identity, explicit upstream version (or `null` when absent), SHA-256 digests
    of primary artifacts, derived renditions, and attachments, CUI/handling
    markings, and `complete` vs `partial` collection completeness.
  - Deterministic local export bridges feeding **The Librarian** (`.librarian-drop`
    marked directories with `<name>.submission.json` v1 descriptors, or
    `--inbox` cohort trees) and **The Engineer** (`normalized-ticket` JSON
    renditions for Jira-to-Kata decomposition).

- **The Librarian (`GSA/the_librarian`, Silver — Business Context & Ontology)** owns:
  - Offline format extraction (Docling, LibreOffice sandbox, native text/MIME),
    standing-policy model review, structured work-item and CMDB Silver
    projections, evidence-backed business-process/domain ontologies,
    append-only and contradiction-driven claim corrections, selection manifests,
    and confidence-qualified MCP retrieval (`the-librarian`) educating
    downstream agents.
  - A `collector.receipt/v1` receipt proves **retained bytes and observed
    origin** only; it never asserts Librarian qualification or review.

- **The Explorer (`GSA/the_explorer`, Silver — Code/Cloud + Gold)** owns:
  - Read-only repository/AST/SCIP and cloud-wiring indexing plus cross-domain
    Gold correlation (joining code/cloud reality with The Librarian's Silver
    business/CMDB context for archival, refactoring, and service consolidation).

- **The Engineer (`GSA/the_engineer`)** owns:
  - Persistent local agentic coding orchestration (Forge, Kata, Pi/USAi,
    Superpowers, roborev, AgentsView).

## 2. Dual Product/Instance Structure and Multi-Project Profiles

`GSA/the_collector` separates public product code (`~/the_collector`) from
private operator instances (for example `~/alpha-collector`). A single upstream
credential (such as an Atlassian API token) can often read multiple Jira
projects and Confluence spaces with different audiences and handling rules.
Multi-project profiles prevent corpus cross-contamination and keep `git status`
clean in both the product repo and instance clones:

```text
<instance_root>/
  config/
    profiles.example.json                   # Optional tracked override of the packaged template (collector.profiles/v1)
    profiles.local.json                     # Gitignored 0600 live profile definitions
  .local/
    instance.json                           # Gitignored 0600 binding (collector.instance/v1)
    runbook/                                # Gitignored 0700 operator notes & schedules
    bucket/<profile>/                       # Isolated 0700 CollectorBucket per profile
    state/<profile>/                        # Isolated 0700 sync/cursor state per profile
    outbox/<profile>/                       # Isolated 0700 downstream export staging per profile
```

### Profile Enforcement Guarantees (`collector.profiles/v1`)

1. **Fail-closed audience and handling floor**: Every profile in
   `config/profiles.local.json` must declare a non-empty `audience` and
   `handling` object (`source_scope`, `cui` boolean, and `markings` list).
   Items collected under `--profile <name>` inherit the stricter of the
   profile's `source_scope` (`restricted > internal > public`) and any CLI
   flags, plus the union of profile and CLI markings.
2. **Disjoint storage**: Validation rejects any configuration where two
   profiles share or nest `bucket`, `state_dir`, `outbox_dir`, or consumer
   `out_dir` paths, or where any storage path is tracked by Git.
3. **Fail-closed upstream allowlists**:
   - **Jira**: `jira.allow_projects` restricts `jira search`, `jira get`,
     `jira collect`, and `jira collect-xml` under `--profile <name>`. JQL
     queries are rejected if they reference disallowed project or issue keys
     and are wrapped with `project IN (...)`; an `ORDER BY` nested in parentheses
     is rejected with a `ConfigError`; fetched and XML-parsed issues are
     verified against `allow_projects` (issue-key prefix and the XML `<project key>`) before bucket recording.
   - **ServiceNow**: `servicenow.allow_tables` restricts `servicenow search`, `get`, `collect`, and
     `sync --connector servicenow` to the listed tables; see section 5.
   - **Confluence**: `confluence.allow_spaces` restricts `confluence spaces`,
     `confluence search`, `confluence get`, and `confluence collect` under
     `--profile <name>`. CQL queries are rejected if they reference disallowed
     spaces and are wrapped with `space IN (...)`; a nested `ORDER BY` is
     rejected the same way; fetched pages are verified
     against `allow_spaces` by `page.space.key` before bucket recording.

## 3. Content-Addressed Bucket Layout

Every bucket root is private (`0700` directories, `0600` files) and refuses
locations tracked by Git:

```text
<bucket_root>/
  collector-bucket.json                     # {"schema": "collector.bucket/v1", ...}
  blobs/
    sha256/
      <2-hex>/<64-hex>                      # Immutable raw bytes, verified by SHA-256
  receipts/
    rcpt-<24-hex>.json                      # Canonical UTF-8 collector.receipt/v1 JSON
  index/
    by-upstream/<24-hex>.json               # Upstream identity -> latest receipt + version history
    changes.jsonl                           # Append-only collector.change/v1 change feed
    catalog.sqlite                          # Optional disposable SQLite lookup cache (rebuildable, never authoritative)
  state/
    cursors.json                            # Per-(profile, connector, scope_key) watermarks & sync cursors
    consumers/<consumer>.json               # Per-consumer cursor & exported submission state
```

### Idempotency, Version History, and Incremental Cursors

1. `receipt_id` (`rcpt-<24-hex>`) is derived deterministically from canonical
   origin fields (`connector`, `system`, `instance`, `upstream_id`,
   `upstream_version`), primary `artifact.sha256`, rendition `(role, sha256)`
   pairs, and attachment `(attachment_id, filename, sha256)` tuples.
2. Re-observing unchanged upstream bytes and metadata returns the existing
   receipt without duplicating blobs or rewriting history (`created = false`).
3. Observing updated content or a new `upstream_version` for the same
   `(system, instance, upstream_id)` writes a new blob and receipt, classifies
   the transition against the prior receipt via `collector.diff/v1`
   ([`schemas/collector-diff-v1.schema.json`](../../schemas/collector-diff-v1.schema.json)),
   and appends to `index/by-upstream/<key>.json` (`history[*].diff`,
   `latest_diff`, and `latest_material_receipt_id`) without overwriting prior
   versions.
4. `state/cursors.json` (`collector.cursors/v1`) persists atomic per-`(profile,
   connector, scope_key)` watermarks (`watermark_updated_at`, `last_run_at`,
   `overlap_seconds`, `page_cursor`, `history_id`, `page_token`). Incremental
   syncs subtract a clock-skew safety overlap window (`300` seconds by default),
   check `index/by-upstream/<key>.json` before downloading attachments or
   redundant page bodies, and advance watermarks only after all items in the
   batch are durably recorded with `scan_completeness == "complete"`.

### Derived Lookup Catalog (`index/catalog.sqlite`)

`src/collector/catalog.py` keeps an optional SQLite cache of receipt metadata
(connector, system, upstream key/id/version, `observed_at`, completeness,
`handling.cui`, `source_scope`, markings, artifact digest, and whether the
receipt is the latest for its upstream item) for filtered queries over buckets
with tens of thousands of receipts.

1. **Non-authoritative**: `blobs/sha256/`, `receipts/`, and `index/by-upstream/`
   remain the only source of truth. `collector bucket reindex` rebuilds the file
   from scratch (atomic replace, `0600`); deleting it loses nothing.
2. **Change-feed boundary**: the `meta` table records the `seq` of the last
   `changes.jsonl` event covered. `CollectorBucket.record` updates an existing
   catalog under the bucket lock and advances `seq` only when it covers exactly
   the newest event; it never creates a catalog. `collector bucket query`
   treats a `missing`, `invalid`, or `stale` catalog (seq mismatch) by
   rebuilding, or refuses with `--no-rebuild`.
3. **Separate from fixity**: `collector bucket verify` reads and SHA-256 hashes
   blobs and receipts on disk and never consults the catalog; the catalog has no
   `verified` column. `collector bucket check-index` compares catalog rows with
   `receipts/` (missing, extra, and changed rows) without modifying either and
   exits 1 on mismatch.

### Derived Inventory (`index/inventory.sqlite`, `collector.inventory/v1`)

`src/collector/inventory.py` keeps a read-only, metadata-only inventory of upstream files and where
they live, so operators and agents can see what exists before collecting it. It never holds bytes.

1. **Non-authoritative and rebuildable**: like the lookup catalog it is derived data. It is excluded
   from backups, and a full scan rebuilds it. Receipts, blobs, and `index/by-upstream/` stay the only
   source of truth.
2. **Identity**: an item is `(platform, durable upstream ID)`: Drive `fileId`, Confluence content ID,
   Jira attachment ID, Gmail message plus attachment ID, or dropbox relative path. A rename or move
   updates `name`, `path`, and `location` on the same row.
3. **Unobserved, not deleted**: each scan of a scope is a snapshot row in `scans` with
   `scan_completeness`. Only a complete full scan marks items it did not see as `unobserved`, and an item
   stays `observed` while any other scope still sees it. Incremental scans mark only items the upstream
   change feed removes or moves out of scope. Items return to `observed` when seen again.
4. **Incremental scans** reuse `collector.cursors/v1` (connector `inventory:<platform>`): Drive keeps its
   changes `page_token`. A cursor is trusted only after a complete full scan of that scope; an expired
   token or a lost scope triggers a full scan.
5. **Google Drive** (`src/collector/connectors/gdrive.py`): Drive v3 over a read-only token, GET only,
   metadata fields only (no `alt=media`, no export). Scopes are `my-drive`, `shared-with-me`, and
   `shared-drive` per shared-drive ID. Profiles list allowed collections and drive IDs
   (`gdrive.collections`, `gdrive.allow_drives`); anything else is refused. Shortcuts record
   `shortcut_target`; trashed files are kept with `trashed: true`; an unreadable parent folder leaves the
   item with `path_complete: false` instead of dropping it.
6. **Peer-reported items**: an item reported through a peer collector keeps its original platform and
   identity and carries `via` (reporting collector IDs, nearest first). A direct observation always
   replaces a peer claim, and a peer claim never overwrites a direct one.
7. **Handling**: items carry the profile's handling floor. An item is CUI when its scan or its joined
   latest receipt is CUI. Queries hide CUI items unless the caller is an authorized local audience (`--include-cui`).
8. **Receipt join**: `collected` is the latest receipt ID for the same `(system, upstream_id)` in the
   lookup catalog, when one exists.

### Source-Aware Diffing and Materiality (`collector.diff/v1`)

`src/collector/diff.py` classifies each revision transition (`initial`,
`identical`, `trivial`, or `material`) across two layers while failing closed to
`material`:

1. **Source-native revision signals**:
   - **Jira**: Compares `normalized-ticket` and raw issue `fields` + `changelog`
     (`?expand=changelog`), separating material fields (`summary`,
     `description`, `acceptance_criteria`, `status`, `resolution`, `priority`,
     `labels`, `fix_versions`, `components`, `issuelinks`, `security`,
     `comments`, `attachments`) from configurable operational noise (`rank`,
     `sprint`, `last_viewed`, time-tracking, watches/votes, `updated`,
     `export_generated`).
   - **Confluence**: Inspects `version.minorEdit`, `version.message`, `title`,
     `space_key`, `labels`, `ancestors`, and canonicalized `storage-xhtml`
     (stripping volatile `ac:macro-id`, `ri:version-at-save`, and `local-id`
     attributes and normalizing attribute order while preserving link targets
     and macro parameters).
   - **Email / Dropbox / Drive**: Compares headers, normalized Markdown/text
     sections, handling markings, and binary artifact digests.
2. **Normalized rendition & handling diffing**:
   - Compares section-level SHA-256 digests (`changed_sections` heading slugs
     only, never CUI prose snippets), attachment SHA-256 manifests
     (`attachments_delta`), `scan_completeness`, and `handling` markings.
   - Core semantic, security, handling, comment, and attachment fields are
     protected and always classify as `material` even if listed in a profile's
     trivial-field allowlist.

### Off-Host Backup (`collector.backup/v1`)

`src/collector/backup.py` backs up a bucket without mutating
`collector.bucket/v1`:

1. `collector bucket backup --remote <dir|s3://bucket/prefix>` reads
   `index/`, `state/`, receipts and blobs under the bucket lock, verifies every
   blob against its SHA-256 name, and stores objects put-if-absent
   (`blobs/sha256/..`, `receipts/..`, `snapshot-files/sha256/..`). The remote
   interface has no delete or overwrite operation, and the `.bucket.lock` file
   is never copied. It stops, publishing nothing, when a local blob fails its
   name check, a receipt or index/change-feed entry references a missing item,
   or an existing remote object differs from the local bytes.
2. It then writes `snapshots/<snapshot_id>/manifest.sha256` and, last,
   `manifest.json` (`blobs`, `receipts`, `files` with SHA-256 digests, plus
   `profile`). Snapshot ids carry a publication ordinal (`snap-000002-...`), so
   the latest is unambiguous. Only snapshots with a manifest are restorable.
   Pin `--expect-manifest-sha256` (stored outside the remote) to detect a
   replaced manifest.
3. `collector bucket restore-verify` rebuilds a snapshot in an empty private
   directory, rejects any object that fails its digest or is missing, refuses a
   non-empty destination or one inside the live bucket or the remote, then runs
   `CollectorBucket.verify()`, cross-checks index history and the change feed
   against receipts, rejects cursors from other profiles, and audits `0700`/`0600`
   modes. Failure removes the partial restore.

A remote prefix records its profile in `collector-backup.json` and rejects other
profiles. S3 retention controls (versioning, Object Lock, SSE-KMS, IAM) are
operator-configured; see the README.

## 4. Provenance Contract (`collector.receipt/v1`)

Defined formally in [`schemas/collector-receipt-v1.schema.json`](../../schemas/collector-receipt-v1.schema.json):

| Field | Semantics |
| --- | --- |
| `schema` | Constant `"collector.receipt/v1"`. |
| `receipt_id` | Deterministic `rcpt-<24-hex>` identifier over origin + content digests. |
| `observed_at` | UTC ISO-8601 timestamp (`YYYY-MM-DDTHH:MM:SSZ`) of first observation for this receipt. |
| `scan_completeness` | `"complete"` when primary payload and all declared attachments succeeded; `"partial"` when any attachment or child fetch failed (recorded in `metadata.errors`). |
| `origin.connector` | `"human-dropbox"`, `"gmail"`, `"eml"`, `"jira"`, `"confluence"`, `"gdrive"`, `"gchat"`, `"servicenow"`, or `"collector"` (federated item recorded from a peer; see section 8). |
| `origin.kind` | Matches Librarian intake origin kinds: `"declared-remote"`, `"local-path"`, or `"operator-supplied"`. |
| `origin.system` | Logical source namespace (for example `"human-dropbox"`, `"gmail"`, `"jira"`, `"confluence"`). |
| `origin.instance` | Canonical base URL or mailbox identifier for remote sources; `null` for local files. |
| `origin.upstream_id` | Stable upstream identifier: Jira key/ID, Confluence numeric `page_id` (stable across page renames/moves), Gmail message ID, or POSIX relative path in dropbox. |
| `origin.upstream_version` | Authoritative remote version string (Confluence `version.number`, Jira `fields.updated`, Gmail `internalDate`, or the Drive and ServiceNow forms in the table below), or `null` when no upstream version exists. Never guessed from filenames or mtimes. |
| `origin.locator` | Canonical browse URL, message URI, or relative local path. |
| `artifact` | Primary retained bytes (`sha256`, `byte_length`, `mime`, `filename`, `blob_path`). |
| `renditions` | Optional collector-generated companion representations (`markdown`, `storage-xhtml`, `normalized-ticket`, `plain-text`, `structured-record`), each content-addressed by `sha256`. |
| `attachments` | Content-addressed upstream attachments (`attachment_id`, `filename`, `mime`, `sha256`, `byte_length`, `blob_path`). |
| `via`, `federation` | Present only when `origin.connector` is `"collector"`: the provenance chain and `{mode, origin_connector}` (section 8). |
| `handling` | `cui` boolean, explicit/detected `markings` list, `detected_banner`, and `source_scope` (`"restricted"` default, `"internal"`, or `"public"`). |

### Schema Extension Policy

`collector.receipt/v1` evolves additively only:

1. New `origin.connector` and `renditions[*].role` values may be added to the
   schema enum and to `CONNECTORS` / `RENDITION_ROLES` in
   `src/collector/constants.py`. A test keeps the two lists identical.
2. Existing values are never renamed, removed, or repurposed. Fields are never
   added to or removed from a receipt, and the schema stays
   `additionalProperties: false`.
3. Readers fail closed: a reader rejects a receipt whose connector or role is
   outside its own enum. Upgrade `the_librarian`, `the_engineer`, and peer
   collectors before they ingest receipts from a newer collector.
4. Anything that needs a new field or a changed meaning requires a new schema
   identifier (`collector.receipt/v2`), not a change to v1.
5. The package stays stdlib-only (`dependencies = []`, Python `>=3.14`).
6. Package versioning, the contract inventory, and breaking-change rules:
   [Versioning and compatibility](../versioning-and-compatibility.md).

### Authoritative `upstream_version` Rules

Builders in `src/collector/versions.py` produce locale-independent strings and
raise `VersionError` instead of guessing.

| Source | `upstream_version` | Notes |
| --- | --- | --- |
| ServiceNow record | `<sys_mod_count>@<sys_updated_on as UTC ISO-8601>`, for example `3@2026-12-09T12:00:00Z` | Uses API values only. Locale display strings are rejected. |
| Drive binary file | `rev:<headRevisionId>[;md5:<md5Checksum>]` | At least one of the two is required. |
| Drive native Doc/Sheet/Slide export | `v<version>;export=<export MIME>` | The export MIME is required, so a PDF export and a DOCX export of one version are distinct receipts. |
| Google Chat conversation | `count:<N>\|latest:<max update time>\|sha256:<hex>` | `build_gchat_version`; see [Google Chat connector](../gchat-connector.md). |

### Routing: Prose Exports vs Structured Evidence

- `.librarian-drop` and cohort inbox exports carry prose and file bytes only.
  A receipt contributes its raw file (PDF, Office file, text), its `markdown`
  rendition, or a document attachment.
- Canonical API JSON (a ServiceNow record, or any receipt with a
  `structured-record` rendition) is retained as evidence but is never staged as
  prose. The `structured-record` role marks the canonical JSON for structured
  evidence batches. A record with no Markdown rendition is skipped by prose
  exports.
- Structured evidence batches (`collector export evidence-batch`, consumed by
  `the_librarian#97fv`) are a separate export. See
  [Structured Evidence Batches](#structured-evidence-batches-collectorbatchv1).

### Revision and Recovery Semantics

- A handling-only change (same bytes and version, stronger markings) writes a
  new receipt that classifies as `material`.
- `export librarian-drop` skips `partial` receipts. When a later run completes
  the item, a new `complete` receipt becomes the latest and exports normally. The `partial`
  receipt stays in history.

## 5. Connector Contracts

1. **Local Dropbox (`collector dropbox`, `kx32`)**:
   - Recursively scans a local directory without following symlinks (`O_NOFOLLOW`
     and parent symlink checks), verifying `(dev, ino, size, mtime_ns)` before
     and after read to detect concurrent writes.
   - Skips OS/browser noise (`*:Zone.Identifier`, `.DS_Store`, `Thumbs.db`,
     `.librarian-drop`, `*.submission.json`, `.*`, `*.part`, `*.tmp`, `~$*`).
   - Detects single-issue Jira RSS/XML exports automatically and attaches both
     `markdown` and `normalized-ticket` renditions alongside the raw XML.

2. **Email: Gmail Web App & `.eml` (`collector email`, `22p7`)**:
   - Strictly read-only: bundles `integrations/gmail/gmail-webapp.gs` and
     `appsscript.json` (`https://www.googleapis.com/auth/gmail.readonly`,
     `executeAs: USER_DEPLOYING`, `access: MYSELF`).
   - Authenticates with a direct bearer token or an `rclone` Google OAuth remote
     (auto-refreshing via `rclone lsd` when within 2 minutes of expiry).
   - Supports live `whoami`, `search`, `get`, `thread`, and `collect`, plus
     local RFC 5322 `.eml` directory listing, viewing, and `eml-collect`
     (extracting message body + MIME attachments into the bucket).

3. **Atlassian: Jira & Confluence (`collector jira`, `collector confluence`, `8c2v`)**:
   - Strictly read-only (`GET` requests only; `0600` credential file check).
   - **Jira**: `/rest/api/3/search/jql` (`nextPageToken` pagination),
     `/rest/api/2/issue/{key}`, attachment download, and local XML intake
     (`collect-xml`), emitting raw JSON/XML + `markdown` + `normalized-ticket`
     renditions.
   - **Confluence**: space/page CQL & REST v1/v2 export binding canonical
     numeric `page_id` + `version.number`, retaining raw page JSON +
     `storage-xhtml` + `markdown` renditions + child attachments with explicit
     `"partial"` reporting if any attachment download fails.

4. **Google Drive (`collector gdrive collect`, `7gcf`)**:
   - Strictly read-only (`GET` only, `drive.readonly` or an rclone read-only token). The client adds `alt=media`
     downloads and native `files.export` to the metadata calls the inventory already uses.
   - Scope is explicit: a profile lists `gdrive.collect_roots` (folder or shared-drive IDs), and traversal never
     leaves them. Under a profile, `--folder` and `--drive-id` must be among the roots. Trashed files are not collected, shortcuts are reported as skipped, and files over 100 MiB
     or native types without an export mapping (forms, drawings) are reported as skipped.
   - Receipts use `origin.connector = gdrive`, `system = gdrive`, and the durable `fileId` as `upstream_id`, so a
     rename or move never mints a new identity. `metadata` records `path`, `collect_root`, `drive_id`,
     `parents`, `source_mime`, `modifiedTime`, `headRevisionId`/`md5Checksum`/`version`, and `export_mime`.
   - Binary files retain exact bytes verified against `md5Checksum`; native Docs, Sheets and Slides export to
     Office formats (`docx`, `xlsx`, `pptx`) with `plain-text` companions for Docs and Slides. The native
     version never claims the exported bytes are a native checksum, and the export MIME is part of the
     version, so two export formats of one version stay distinct.
   - Re-runs preflight the upstream version first and fetch nothing for unchanged items. A file whose
     revision changes during an export is not recorded. A failed companion export records a `partial` receipt
     that a later run replaces with a `complete` one.
   - A complete run reports retained items that a root no longer lists as `unobserved`. Per-root membership is
     rebuildable state in `state/gdrive-observed.json` (not receipt metadata), so an unchanged file that moves
     between approved roots is tracked under its new root. Receipts and blobs are never removed, because Drive
     hides trashed, removed and access-revoked files the same way. The `--max` budget counts fetched files
     only, so reruns of a large tree always make progress. A partial run never reports `unobserved`.
   - A run is partial (exit code `1`, for `gdrive collect` and `sync`) on any error or when `--max` is reached;
     receipts already written stay valid. A token failure is listed under `errors` in the JSON report of
     `inventory scan` and `gdrive collect`, and advances no cursor and writes no receipt.
   - Receipts take the profile's handling floor (`--cui`, `--marking`) and detect CUI banners in text.
   - Handoff to `the_librarian` uses the existing `librarian-drop` and `cohort-inbox` exports. No review or
     selection state is written; selection stays human.

5. **ServiceNow (`collector servicenow`, `hnqa`)**:
   - Strictly read-only Table API client (`GET` only; bearer token or basic auth from a `0600`
     `servicenow.env` or environment). `servicenow.allow_tables` (`incident`, `problem`, `change_request`,
     `kb_knowledge`, `cmdb_ci`, `cmdb_rel_ci`, and the child tables), per-table
     `servicenow.queries`, and `servicenow.include_drafts` (default `false`: `kb_knowledge` collects only
     `workflow_state=published`) bind each profile; a disallowed table is refused before any request. `get` and
     `collect --sys-id` apply the same profile query, so a record outside the scope is refused. Profile and
     operator queries are AND-ed; `^OR`, `^NQ`, `^EQ`, ordering and grouping clauses are rejected.
   - Always `sysparm_display_value=false` (raw values, internal UTC timestamps). Identity is
     `origin.upstream_id = "<table>/<sys_id>"` within the instance; `upstream_version` follows
     `servicenow_upstream_version`.
   - Keyset pagination on `ORDER BY sys_updated_on, sys_id` with a `sys_id` continuation for tied
     timestamps, never offsets. Incremental runs use `collector.cursors/v1` (`servicenow` connector, scope
     keyed by instance, table and query) and resume from the watermark minus the overlap window. Records
     already retained at the same version do not count toward `--max`, so bounded runs make progress.
     HTTP 429 backs off (honoring `Retry-After`), halves the page size to a floor of 10, and fails after five
     retries.
   - ACL row-drop detection compares retrieved rows with `X-Total-Count` and stores the envelope in
     `metadata.visibility`. A shortfall or missing count (even when `--max` cuts the scan short) yields
     `scan_completeness = "partial"`, and the cursor does not advance. Field-level masking cannot be detected. Re-collecting an unchanged `sys_mod_count` + `sys_updated_on` is a
     preflight hit (`created = false`).
   - Receipts carry raw record JSON, a `structured-record` rendition, and (for `kb_knowledge`) a `markdown`
     rendition and `metadata.kb_version`. Only the Markdown reaches prose exports.
   - **Child records (`adw3`).** For `incident`, `problem`, and `change_request`, the allowlisted child tables
     `sys_journal_field` (comments, work notes), `sysapproval_approver`, and `sys_attachment` are read per
     ticket and embedded in the `structured-record` rendition under `children`. Their ACLs are independent
     of the parent, so every child read records `complete`, `incomplete`, `denied`, or `failed`
     (`children.status`, `metadata.child_status`); only an all-`complete` ticket is `complete`, otherwise the
     receipt is `partial`, `metadata.errors` explains why, and the cursor does not advance. Attachment bytes
     are fetched with `GET /api/now/attachment/<sys_id>/file`, checked against the declared length and
     SHA-256, and stored as receipt `attachments` (`attachment_id` is the `sys_attachment` sys_id). The cursor
     scope key carries the enabled child set, and incremental runs add tickets whose only change is a child
     record. A ticket whose children changed gets a new receipt with the same `upstream_version`. Parent
     lookups page to exhaustion and hold the cursor when incomplete. Profile queries scope the parent table
     only (a child-table query is refused). An attachment needs a declared length and SHA-256 that match the
     downloaded bytes, else the child is `incomplete`.
   - **Materiality.** `collector.diff/v1` for `servicenow` receipts compares raw record fields (fail-closed:
     unlisted fields are material; `sys_mod_count`, `sys_updated_on`, `sys_updated_by`, and CMDB
     `last_discovered` are trivial), journals (`comments_changed`, `added_comments_count`), approvals
     (`approvals_changed`), and the attachment manifest (`attachments_changed`).
   - **CMDB topology.** `cmdb_ci` and `cmdb_rel_ci` require an explicit `servicenow.cmdb_classes` allowlist.
     CIs are scoped by `sys_class_nameIN`; the original `sys_class_name` is kept in the record and in
     `metadata.sys_class_name`. Edges require both endpoints in an allowed class. These receipts are
     structured evidence for `the_librarian` Silver and leave through `export evidence-batch`; prose exports
     never stage them.
   - **Unobserved, not deleted.** A complete full scan reports retained records it no longer sees as
     `unobserved` (rebuildable `state/servicenow-observed.json`). Receipts and blobs stay, no change event is
     written, and bounded (`--max`), incremental, or partial runs never add a report; `collect --all` is the
     unbounded scan. ServiceNow hides retired, reclassified, and unreadable records the same way, and
     `sys_audit_delete` is usually restricted, so nothing is marked deleted.

6. **Sync exit contract (`collector sync`)**: prints one JSON summary and exits `1` when any Gmail, Jira,
   Confluence, ServiceNow, Drive, or Chat receipt in it has `scan_completeness` other than `complete`; otherwise `0`.
   Receipts already written stay valid and the next run retries the missing items, so a scheduler that treats
   non-zero as failure alerts on partial runs, and `collector-container loop` stops on one. The summary lists
   `servicenow_unobserved` (retained records an earlier `servicenow collect --all` found missing); it never
   changes the exit code.

## 6. Handoff Bridges to The Librarian and The Engineer

- **`collector changes list` / `collector changes ack`**: Reads the append-only
  `index/changes.jsonl` stream (`collector.change/v1` events with monotonic
  `seq`, `previous_receipt_id`, `receipt_id`, `classification`,
  `changed_fields`, and `changed_sections`) and advances per-consumer cursors
  in `state/consumers/<consumer>.json`. Receipts without an explicit diff
  `classification` default to `initial` (first observation) or `material`
  (subsequent revisions).
- **`collector export librarian-drop --bucket B --out DIR [--material-only] [--consumer NAME]`**:
  Materializes a Librarian marked drop directory (`.librarian-drop` +
  `<name>.submission.json` version 1 descriptors conforming to
  `tools.intake.upload:validate_descriptor`) mapping supported file extensions
  to Librarian format classes (`pdf`, `image`, `odt`, `text`, `mhtml`, `docx`,
  `xlsx`, `pptx`, `rtf`), preserving exact `origin` (`kind`, `system`,
  `locator`, `version`) and `expected_sha256`, and chaining
  `correction_of: <previous_submission_id>` across updated revisions while
  skipping `trivial` churn when `--material-only` is set.
  The default output is plain v1, byte-identical to earlier releases. The
  Librarian reader validates descriptors against closed key sets, so extra keys
  are rejected until its reader accepts them (`the_librarian#0ga7` adds the
  reader side). Enable the extra identity fields only for such a reader, with
  `--receipt-identity` or `"receipt_identity": true` on a `librarian-drop`
  consumer: `collector_receipt_id` (`rcpt-...`), `upstream_key`
  (`compute_upstream_key`, the 24-hex upstream index key), `origin.upstream_id`,
  and `origin.instance` (`null` for local-path origins). Attachment descriptors
  share the parent receipt's values. Operator-supplied origins set all four to
  `null`. A submission keeps the shape it was first staged in: its sidecar bytes
  never change on re-export, so the Librarian's byte-identical sidecar check
  (`submission_conflict`) is not triggered. To stage identity fields for items
  already exported, use a new `--consumer` name or a fresh drop directory.
- **`collector export cohort-inbox --bucket B --out DIR [--material-only] [--consumer NAME]`**:
  Materializes a deterministic `<system>/<upstream_id>/<filename>` tree for
  `python -m tools.intake.cohort classify|ingest|qualify --inbox DIR`, keeping
  the latest material revision staged when `--material-only` is enabled.
- **`collector export docbank --profile P --consumer C --url U --api-key-file F --target-source-scope S`** (deprecated):
  Publishes retained files into any docbank vault through its public HTTP API only,
  with one `collector.receipt/v1` provenance fact per file. It is the generic
  plug-in and is distinct from `librarian-drop`. Contract, handling checks, and
  duplicate-write avoidance: [Publish to a docbank vault](../docbank-publish.md).
- **`collector export jira-ticket --bucket B (--receipt ID | --consumer NAME | --since-seq N) --out DIR [--material-only]`**:
  Exports retained `normalized-ticket` JSON + provenance receipt (and
  `previous-receipt.json` when superseding a prior revision) for Engineer's
  Jira-to-Kata decomposition and staleness workflows.

### Structured Evidence Batches (`collector.batch/v1`)

`collector export evidence-batch --profile P --consumer C [--from-seq N] [--to-seq M]`
stages a bounded window of `index/changes.jsonl` for Silver structured intake
(Jira normalized tickets, ServiceNow records and journals, CMDB JSON). Schema:
`schemas/collector-batch-v1.schema.json`.

- **Layout.** `batch.json` plus `blobs/sha256/<xx>/<digest>` under the profile
  outbox (`<outbox>/evidence-batch` by default; `--out` must stay inside the
  outbox). The manifest is written last, so a reader that sees it finds its blobs.
- **Contents.** Producer `collector_id`, profile, audience, consumer, handling
  floor, window, and one entry per change event with `receipt_id`,
  `correction_of` (the previous receipt), `classification`, `changed_fields`,
  `observed_at`, `upstream_effective_at` (only when the version carries an
  upstream clock: ServiceNow `sys_updated_on`, Jira `updated`; else `null`),
  `scan_completeness`, the receipt's `handling`, and every artifact, rendition,
  and attachment with role, SHA-256, and size.
- **All revisions.** Trivial and identical revisions are included. Status,
  component, and CI-relationship changes are material to Silver tables, so the
  batch applies no materiality filter. `classification` lets the consumer decide.
- **Window.** Default is `[acked_seq + 1, latest seq]` for the consumer. The
  latest seq is read once, so later arrivals wait for the next batch.
- **Replay.** The manifest holds no wall-clock time. The same window over the
  same bucket gives a byte-identical `batch.json` and `batch_id`. Re-staging
  repairs altered staged blobs and prunes blobs the manifest no longer lists.
- **Acknowledgment.** Staging never writes consumer state. The consumer runs
  `collector changes ack` only after durable intake, so a crash re-reads the
  same window and loses no event.
- **Fail closed.** Nothing is written when any of these hold: the bucket is not
  the profile's bucket or its published manifest names another profile; a
  receipt's `source_scope`, CUI flag, or markings are stronger than the profile
  floor; a blob is missing, the wrong size, or fails its SHA-256; a change event
  disagrees with its receipt; the window is outside the feed. Federated
  reference receipts list their blobs as `retained: false` and stage no bytes.

## 7. Container Runtime and Filesystem Contract

The `Containerfile` image is generic and non-root; the entrypoint
(`collector-container`, `src/collector/container.py`) adapts the instance and
profile model to mounted volumes so Docker Compose, Kubernetes (`CronJob` +
`PersistentVolumeClaim`), and AWS ECS (Fargate + EFS access points) share one layout:

```text
/var/lib/collector/                 # COLLECTOR_INSTANCE_ROOT, private volume, 0700
  config/profiles.local.json        # 0600 copy of the manifest source on every start
  .local/instance.json              # 0600 collector.instance/v1 binding
  bucket/<profile>/                 # 0700 collector.bucket/v1 store
  state/<profile>/                  # 0700 cursors and consumer state
  dropbox/<profile>/                # optional manual dropbox (operator or S3 sync)
/mnt/intake-handoff/                # COLLECTOR_HANDOFF_ROOT, shared volume, 0700
  <profile>/cohort-inbox/           # cohort-inbox consumer out_dir, mounted :ro by the Librarian
/etc/collector/profiles.json        # COLLECTOR_PROFILES_SOURCE, read-only manifest
/run/secrets/collector/             # COLLECTOR_CONFIG_DIR, optional 0600 *.env files
```

Contract rules:

1. **Same guarantees as local instances.** The entrypoint reuses `init_instance`
   and `load_profiles_manifest`, so symlink refusal, `0700`/`0600` enforcement,
   disjoint profile storage, and allowlist validation apply unchanged. Profile
   paths are relative to the instance root or absolute (`outbox_dir` and the
   cohort `out_dir` point under the handoff root).
2. **Declarative manifest.** The source manifest can be group- or world-readable
   (ConfigMap, bind mount); the live copy on the volume is rewritten as `0600`
   only when its bytes differ. An empty `COLLECTOR_PROFILES_SOURCE` disables the
   copy and uses the manifest already on the volume. `COLLECTOR_PROFILES_JSON`
   supplies the manifest inline (for example an ECS `secrets` entry backed by an
   SSM parameter) and takes precedence over the source file.
3. **Secrets stay out of the image and volume.** Credentials resolve from
   `COLLECTOR_ATLASSIAN_*` / `COLLECTOR_MAIL_*` environment variables first;
   mounted env files must be `0600`.
4. **Deterministic handoff.** `once` runs `sync --export --material-only`, so the
   handoff tree contains only initial and material revisions and is unchanged
   when upstream is unchanged. The Librarian reads it read-only and shares the
   numeric UID/GID (`COLLECTOR_UID`/`COLLECTOR_GID`).
5. **Volume ownership.** Both mounts must be owned by the container UID/GID:
   Kubernetes uses a root `volume-permissions` init container with only
   `CHOWN`/`FOWNER`; ECS uses EFS access points with `posixUser` and `creationInfo`.
   The entrypoint itself never runs as root.
6. **Fail closed.** Unusable volumes, missing manifests, a missing
   `COLLECTOR_PROFILE`, or invalid loop bounds exit `78` before any collection.
7. **Bronze boundary.** The container only schedules existing read-only
   collection and export; it adds no ETL, ontology, or upstream write behavior.

## 8. Federation: Collectors as Read-Only Sources of Other Collectors

A collector can compose from other collectors. A product-level collector holds
its own sources; a program-level collector peers with several product
collectors and tracks everything beneath them without re-collecting every
upstream. A collector does not need every byte. It must be able to **discover,
record, and share references** to items other collectors hold.

```text
leaf-a ─┐
        ├─> product-a ──> program-x        (each arrow: parent pulls the child's change feed)
leaf-b ─┘
```

The shipped transport is a **shared filesystem**: a peer is another collector
bucket the parent can read. Remote (HTTP/MCP) transports are future work.

### Identity and self-description (`collector.manifest/v1`)

- Each bucket carries a stable `collector_id` (`coll-<24-hex>`) in
  `collector-bucket.json`, assigned on first use.
- `collector manifest [--profile P] [--json]` writes
  [`index/manifest.json`](../../schemas/collector-manifest-v1.schema.json) into
  the bucket and prints it. The manifest declares identity, profile `audience`
  and handling floor, scope (systems, instances, Jira projects, Confluence
  spaces), bucket statistics, the latest change-feed `seq`, federation `depth`,
  reachable `collector_id`s, and declared peers. It never contains blob bytes
  or credentials. `collector sync` republishes it.

### Peer registry (`collector.peers/v1`)

`config/peers.<profile>.local.json` (`0600`, gitignored by `config/*.local.json`;
see `config/peers.example.json`) declares peers by name:

| Field | Meaning |
| --- | --- |
| `collector_id` | The peer's expected identity; a mismatch fails closed. |
| `locator` | Peer bucket path: absolute, or relative to the instance root without `..` (use an absolute path for a sibling instance). Gets the same symlink, `..`, permission (`0700`), Git-tracking, and overlap checks as buckets. |
| `mode` | `reference` (default): record identity and locators only. `mirror`: copy SHA-256-verified bytes. |

Top-level `max_depth` (1-32, default 8) bounds peer traversal and `via` chains.
`accept_audiences` lists extra peer audiences this profile accepts.

Commands: `collector peers list | show NAME | validate | probe`.
`validate` and `sync` reject a configuration unless every peer:

1. is not this collector and does not federate from it (**cycle detection**,
   including transitive peers via `reachable_collector_ids`);
2. has a handling floor no stricter than this profile's (`source_scope`, `cui`,
   `markings`) and an accepted audience (**never downgrades**, fails closed);
3. keeps federation depth within `max_depth`; and
4. is a readable, correctly identified bucket with a published manifest.

### Federated receipts (`origin.connector = "collector"`)

`collector sync --profile P` (or `--connector collector`) pulls each peer's
change feed with this collector's own cursor (`peer:<collector_id>` scope in
`state/cursors.json`) and records each item as a `collector.receipt/v1` receipt:

- `origin` keeps the original `kind`, `system`, `instance`, `upstream_id`,
  `upstream_version`, and `locator`; only `origin.connector` becomes
  `collector`. `federation.origin_connector` names the original connector.
- `via: [{collector_id, receipt_id}, ...]` runs from the immediate peer (first)
  back to the collector that first collected the item (last).
- `federation.mode` is `reference` or `mirror`. Reference receipts mark every
  blob reference `retained: false` and copy no bytes. Mirror receipts copy
  bytes after SHA-256 and length verification against the peer's receipt;
  tampered peer blobs are rejected and the cursor stops before them.
- Items are keyed on original upstream identity (plus the original holder for
  local-path items), so the same item arriving through two peers is one item.
  `receipt_id` hashes the mode and original identity but never `via`.
- A new upstream version arrives as a new receipt with `previous_receipt_id`,
  a feed event, and a materiality classification. Mirror mode classifies with
  `collector.diff/v1` against local bytes; reference mode carries the peer's
  own classification. Re-syncing unchanged peers records nothing new.
- Items inherit the stricter of this profile's handling floor and the item's.
- Syncing is pull-only. It never writes into a peer's bucket or state.

Because `read_blob` refuses non-retained references and `verify` skips them
(reporting `blob_refs_unretained`), reference receipts never reach
`librarian-drop`, `cohort-inbox`, or `jira-ticket` exports. Those exports skip
them and report `skipped_unresolved_references`. Export from the retaining
collector, or peer it in `mirror` mode.

### Discovery and resolution

- `collector locate QUERY` searches this bucket and every reachable peer
  (each visited once, bounded by `max_depth`) by item key, receipt id, SHA-256,
  or a text fragment of system, upstream id, locator, or filename. Each hit
  names the holding collector, receipt id, `retained`, bucket locator, original
  origin, handling, and `via`, even when the bytes are not local. All holders of
  one item share an `item_key`.
- `collector resolve RECEIPT_ID` walks `via` to the nearest collector that
  retains the bytes and returns its receipt and blob path. It refuses cycles and
  chains deeper than `max_depth`.

`collector.receipt/v1` stays backward compatible: `via` and `federation` appear
only on `connector = "collector"` receipts, and `retained` only as `false`.
