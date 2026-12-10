# The Collector Architecture and Provenance Contract (`collector.receipt/v1`)

## 1. Purpose and Separation of Authority

The Collector (`GSA/the_collector`) centralizes external source transport,
human-dropped file scanning, content-addressed byte retention, and origin
provenance so downstream tools stay local, zero-network, and focused on their
own authority boundaries:

- **The Collector (`the_collector`)** owns:
  - Read-only external source connectors (Gmail Apps Script web app + `.eml`
    files, Atlassian Jira REST + Jira RSS/XML exports, Atlassian Confluence
    REST spaces/pages, and post-MVP Google Drive).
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
    profiles.example.json                   # Tracked synthetic template (collector.profiles/v1)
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
     and are wrapped with `project IN (...)`; fetched and XML-parsed issues are
     verified against `allow_projects` before bucket recording.
   - **Confluence**: `confluence.allow_spaces` restricts `confluence spaces`,
     `confluence search`, `confluence get`, and `confluence collect` under
     `--profile <name>`. CQL queries are rejected if they reference disallowed
     spaces and are wrapped with `space IN (...)`; fetched pages are verified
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

## 4. Provenance Contract (`collector.receipt/v1`)

Defined formally in [`schemas/collector-receipt-v1.schema.json`](../../schemas/collector-receipt-v1.schema.json):

| Field | Semantics |
| --- | --- |
| `schema` | Constant `"collector.receipt/v1"`. |
| `receipt_id` | Deterministic `rcpt-<24-hex>` identifier over origin + content digests. |
| `observed_at` | UTC ISO-8601 timestamp (`YYYY-MM-DDTHH:MM:SSZ`) of first observation for this receipt. |
| `scan_completeness` | `"complete"` when primary payload and all declared attachments succeeded; `"partial"` when any attachment or child fetch failed (recorded in `metadata.errors`). |
| `origin.connector` | `"human-dropbox"`, `"gmail"`, `"eml"`, `"jira"`, `"confluence"`, or `"collector"` (federated item recorded from a peer; see section 7). |
| `origin.kind` | Matches Librarian intake origin kinds: `"declared-remote"`, `"local-path"`, or `"operator-supplied"`. |
| `origin.system` | Logical source namespace (for example `"human-dropbox"`, `"gmail"`, `"jira"`, `"confluence"`). |
| `origin.instance` | Canonical base URL or mailbox identifier for remote sources; `null` for local files. |
| `origin.upstream_id` | Stable upstream identifier: Jira key/ID, Confluence numeric `page_id` (stable across page renames/moves), Gmail message ID, or POSIX relative path in dropbox. |
| `origin.upstream_version` | Authoritative remote version string (Confluence `version.number`, Jira `fields.updated`, Gmail `internalDate`), or `null` when no upstream version exists. Never guessed from filenames or mtimes. |
| `origin.locator` | Canonical browse URL, message URI, or relative local path. |
| `artifact` | Primary retained bytes (`sha256`, `byte_length`, `mime`, `filename`, `blob_path`). |
| `renditions` | Optional collector-generated companion representations (`markdown`, `storage-xhtml`, `normalized-ticket`, `plain-text`), each content-addressed by `sha256`. |
| `attachments` | Content-addressed upstream attachments (`attachment_id`, `filename`, `mime`, `sha256`, `byte_length`, `blob_path`). |
| `via`, `federation` | Present only when `origin.connector` is `"collector"`: the provenance chain and `{mode, origin_connector}` (section 7). |
| `handling` | `cui` boolean, explicit/detected `markings` list, `detected_banner`, and `source_scope` (`"restricted"` default, `"internal"`, or `"public"`). |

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
- **`collector export cohort-inbox --bucket B --out DIR [--material-only] [--consumer NAME]`**:
  Materializes a deterministic `<system>/<upstream_id>/<filename>` tree for
  `python -m tools.intake.cohort classify|ingest|qualify --inbox DIR`, keeping
  the latest material revision staged when `--material-only` is enabled.
- **`collector export jira-ticket --bucket B (--receipt ID | --consumer NAME | --since-seq N) --out DIR [--material-only]`**:
  Exports retained `normalized-ticket` JSON + provenance receipt (and
  `previous-receipt.json` when superseding a prior revision) for Engineer's
  Jira-to-Kata decomposition and staleness workflows.

## 7. Federation: Collectors as Read-Only Sources of Other Collectors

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
