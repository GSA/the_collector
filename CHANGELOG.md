# Changelog

All notable changes follow [Semantic Versioning](https://semver.org/). Machine contracts and what counts as a
breaking change: [`docs/versioning-and-compatibility.md`](docs/versioning-and-compatibility.md).

## [Unreleased]

### Removed

- **Breaking:** `export docbank` and `export docbank-adopt`, with their `COLLECTOR_DOCBANK_*` environment variables.
  The owner waived the deprecation period because no one outside the team used them. The other exports are unchanged.

## [1.0.0] - 2026-12-24

First stable release. The stable machine contracts (receipt, diff, change feed, consumer cursors, evidence batch,
bucket layout, backup snapshots, profiles, exit codes, and the librarian-drop, cohort-inbox, evidence-batch and
docbank exports) are frozen under the versioning policy; see the inventory for what remains experimental.

### Contracts frozen at 1.0

- `collector.receipt/v1` evolves by adding enum values only; the `receipt_id` and upstream-key derivations are
  pinned by tests.
- Exit codes: `0` success, `1` failure or partial result, `2` usage error, `78` container configuration.

### Added

- Read-only connectors for local dropbox, Gmail and `.eml`, Jira, Confluence, Google Drive (collect, inventory, and
  changes feed), and ServiceNow, writing SHA-256 content-addressed blobs and `collector.receipt/v1` receipts.
- Source-aware materiality (`collector.diff/v1`), the append-only `collector.change/v1` feed with per-consumer
  cursors, and incremental watermarks (`collector.cursors/v1`).
- Exports: `librarian-drop`, `cohort-inbox`, `jira-ticket`, replayable `evidence-batch` (`collector.batch/v1`), and
  `docbank` (including history replay, original-artifact mode, policy holds, and legacy checkpoint adoption).
- Multi-project profiles with fail-closed handling floors and allowlists, off-host backup and restore drill, the
  disposable lookup catalog, federation with peer collectors, and the container entrypoint
  (`collector-container`).
- `docs/versioning-and-compatibility.md`: versioning policy, contract inventory, and release steps.

### Fixed

- `collector bucket verify` now exits `1` for a directory that is not a bucket instead of reporting an empty,
  healthy bucket, so a mistyped `--bucket` path no longer passes a health check.

### Status

Used in production for about two weeks, covering Google Drive collection, Jira, local dropbox and Gmail.
Confluence, ServiceNow, Drive inventory, and federation are not yet proven in production and are marked
experimental.
