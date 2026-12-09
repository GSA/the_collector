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

- **The Librarian (`GSA/the_librarian`)** owns:
  - Offline format extraction (Docling, LibreOffice sandbox, native text/MIME),
    standing-policy model review, append-only claim corrections, selection
    manifests, and confidence-qualified MCP retrieval (`the-librarian`).
  - A `collector.receipt/v1` receipt proves **retained bytes and observed
    origin** only; it never asserts Librarian qualification or review.

## 2. Content-Addressed Bucket Layout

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
```

### Idempotency and Version History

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

## 3. Provenance Contract (`collector.receipt/v1`)

Defined formally in [`schemas/collector-receipt-v1.schema.json`](../../schemas/collector-receipt-v1.schema.json):

| Field | Semantics |
| --- | --- |
| `schema` | Constant `"collector.receipt/v1"`. |
| `receipt_id` | Deterministic `rcpt-<24-hex>` identifier over origin + content digests. |
| `observed_at` | UTC ISO-8601 timestamp (`YYYY-MM-DDTHH:MM:SSZ`) of first observation for this receipt. |
| `scan_completeness` | `"complete"` when primary payload and all declared attachments succeeded; `"partial"` when any attachment or child fetch failed (recorded in `metadata.errors`). |
| `origin.connector` | `"human-dropbox"`, `"gmail"`, `"eml"`, `"jira"`, or `"confluence"`. |
| `origin.kind` | Matches Librarian intake origin kinds: `"declared-remote"`, `"local-path"`, or `"operator-supplied"`. |
| `origin.system` | Logical source namespace (for example `"human-dropbox"`, `"gmail"`, `"jira"`, `"confluence"`). |
| `origin.instance` | Canonical base URL or mailbox identifier for remote sources; `null` for local files. |
| `origin.upstream_id` | Stable upstream identifier: Jira key/ID, Confluence numeric `page_id` (stable across page renames/moves), Gmail message ID, or POSIX relative path in dropbox. |
| `origin.upstream_version` | Authoritative remote version string (Confluence `version.number`, Jira `fields.updated`, Gmail `internalDate`), or `null` when no upstream version exists. Never guessed from filenames or mtimes. |
| `origin.locator` | Canonical browse URL, message URI, or relative local path. |
| `artifact` | Primary retained bytes (`sha256`, `byte_length`, `mime`, `filename`, `blob_path`). |
| `renditions` | Optional collector-generated companion representations (`markdown`, `storage-xhtml`, `normalized-ticket`, `plain-text`), each content-addressed by `sha256`. |
| `attachments` | Content-addressed upstream attachments (`attachment_id`, `filename`, `mime`, `sha256`, `byte_length`, `blob_path`). |
| `handling` | `cui` boolean, explicit/detected `markings` list, `detected_banner`, and `source_scope` (`"restricted"` default, `"internal"`, or `"public"`). |

## 4. Connector Contracts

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

## 5. Handoff Bridges to The Librarian and The Engineer

- **`collector export librarian-drop --bucket B --out DIR`**: Materializes a
  Librarian marked drop directory (`.librarian-drop` + `<name>.submission.json`
  version 1 descriptors conforming to `tools.intake.upload:validate_descriptor`)
  mapping supported file extensions to Librarian format classes (`pdf`, `image`,
  `odt`, `text`, `mhtml`, `docx`, `xlsx`, `pptx`, `rtf`) and preserving exact
  `origin` (`kind`, `system`, `locator`, `version`) and `expected_sha256`.
- **`collector export cohort-inbox --bucket B --out DIR`**: Materializes a
  deterministic `<system>/<upstream_id>/<filename>` tree for
  `python -m tools.intake.cohort classify|ingest|qualify --inbox DIR`.
- **`collector export jira-ticket --bucket B --receipt ID --out DIR`**: Exports
  the retained `normalized-ticket` JSON + provenance summary for Engineer's
  Jira-to-Kata decomposition workflow.
