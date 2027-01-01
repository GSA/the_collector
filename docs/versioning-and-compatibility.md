# Versioning, compatibility, and 1.0 contract inventory

From 1.0.0 the package follows [Semantic Versioning](https://semver.org/). This page lists every machine
contract, marks it **stable** or **experimental**, and states what counts as a breaking change. Operators and
downstream consumers (`the_librarian`, `the_explorer`, docbank vault sync) can rely on the stable rows across
all `1.x` releases.

## Policy

**Package version** (`pyproject.toml`, `collector --version`):

- **MAJOR**: a breaking change to a stable contract (below), or a higher `requires-python` floor.
- **MINOR**: additive change (new command, flag, connector, JSON key, receipt enum value), any change to an
  experimental contract, and bug fixes that make a check stricter. A new `origin.connector` or rendition role is
  MINOR but needs readers upgraded first (receipt readers fail closed on values outside their enums).
- **PATCH**: bug fixes with no contract change.

**Schema versions are independent of the package version.** `collector.receipt/v1` stays `v1` across package
`1.x`, `2.x` and beyond until the receipt itself changes incompatibly. A breaking change to a schema mints a new
identifier (`.../v2`) and a MAJOR package release; the old identifier keeps its meaning. Documents other products
read (`receipt`, `diff`, `change`, `batch`, `manifest`, and the Librarian descriptors) are closed: no field is
added, removed, or repurposed within `v1`. Internal state files (cursors, consumer state, upstream index,
SQLite caches) may gain fields that older readers ignore.

**Breaking** (stable contracts only):

- removing or renaming a command, flag, or JSON output key;
- changing the meaning of an exit code, or making a previously successful run exit non-zero;
- changing how `receipt_id` or the upstream key is derived, a bucket path, or default export bytes;
- weakening a safety guarantee (`0700`/`0600`, symlink and Git-tree refusal, read-only connectors, handling floor);
- renaming, removing, or repurposing a schema field or enum value.

**Not breaking**: new commands, flags with behavior-preserving defaults, new keys in JSON output (parse by key,
never by position or full-object equality), new connectors, help text, stderr and log wording, ordering of keys in
JSON output, and changes to experimental contracts.

**Deprecation**: a stable item is announced in `CHANGELOG.md` and keeps working for at least one MINOR release
before the next MAJOR removes it.

**Compatibility direction**: a newer `1.x` collector reads every bucket and state file written by an older `1.x`.
An older collector is not promised to read state written by a newer one.

## Exit codes (stable)

| Code | Meaning |
| --- | --- |
| `0` | Success. |
| `1` | Operational failure, or a partial result: any receipt with `scan_completeness != complete` in `sync` or a Drive collect, a blocked `export docbank`, `export docbank-adopt` mismatches, `bucket check-index` mismatch, or a refused path or bucket (`collector error: ...` on stderr). Written receipts stay valid; rerun to finish. |
| `2` | Usage error (unknown command or flag). |
| `78` | `collector-container` only: unusable volume, manifest, or environment, before any collection. |

`bucket verify` exits `1` for a directory that is not a bucket (no `collector-bucket.json`), as well as for any
receipt or blob that fails its digest.

## Inventory

"Proof" names the test that fails if the outcome changes. Behavior-level coverage lives in the named files.

### Data contracts

| Contract | Status | Proof |
| --- | --- | --- |
| `collector.receipt/v1` ([schema](../schemas/collector-receipt-v1.schema.json)); additive enum policy in the [architecture](design/architecture.md#schema-extension-policy) | stable | `tests/test_bucket_and_export.py` (schema), `tests/test_receipt_extension.py` (enums match constants) |
| `receipt_id` (`rcpt-<24-hex>`) and upstream key derivation | stable | `tests/test_stable_contracts.py` (pinned values) |
| `collector.diff/v1` ([schema](../schemas/collector-diff-v1.schema.json)) | stable | `tests/test_diff.py` |
| `collector.batch/v1` ([schema](../schemas/collector-batch-v1.schema.json)) | stable | `tests/test_evidence_batch.py` (schema, byte-identical replay, fail-closed) |
| Bucket layout and `collector.bucket/v1` (`blobs/sha256/`, `receipts/`, `index/by-upstream/`, `index/changes.jsonl`, `state/consumers/`) with `0700`/`0600` modes | stable | `tests/test_stable_contracts.py` (tree and modes), `tests/test_bucket_and_export.py` |
| `collector.change/v1` change feed and `collector.consumer/v1` cursors (`changes list`, `changes ack`) | stable | `tests/test_stable_contracts.py` (shape), `tests/test_cli.py` (list, ack, material-only) |
| `collector.cursors/v1` watermarks (`state/cursors.json`, `collector status`) | stable (shape internal) | `tests/test_cursors.py` |
| `collector.profiles/v1` and `collector.instance/v1` configuration | stable | `tests/test_instance_and_profiles.py` |
| `collector.backup/v1` snapshots and `bucket restore-verify` | stable | `tests/test_backup.py` |
| `collector.manifest/v1` ([schema](../schemas/collector-manifest-v1.schema.json)), `collector.peers/v1`, federated receipts (`origin.connector = collector`) | experimental | `tests/test_federation.py` |
| `index/catalog.sqlite`, `index/inventory.sqlite` (`collector.inventory/v1`) | derived caches; never a contract | `tests/test_catalog.py`, `tests/test_inventory.py` |
| `collector.docbank-publish/v1`, `-holds/v1`, `-legacy/v1` state files | internal; use the CLI | `tests/test_docbank_*.py` |

### Exports

| Export | Status | Proof |
| --- | --- | --- |
| `export librarian-drop` (`.librarian-drop`, `.submission.json` v1, `correction_of` chains; `--receipt-identity` opt-in) | stable | `tests/test_bucket_and_export.py`, `tests/test_librarian_drop_identity.py` |
| `export cohort-inbox` (`<system>/<upstream_id>/<filename>` tree) | stable | `tests/test_bucket_and_export.py`, `tests/test_container.py` |
| `export evidence-batch` | stable | `tests/test_evidence_batch.py` |
| `export docbank` (public HTTP API and `X-Docbank-Provenance` only) | stable, deprecated | `tests/test_docbank_publish.py`; scenarios run against the pinned docbank in `.github/workflows/docbank-contract.yml` |
| `export jira-ticket` (normalized ticket JSON and `previous-receipt.json`) | experimental | `tests/test_bucket_and_export.py` |
| `export docbank-adopt` (one-time migration) | experimental, deprecated | `tests/test_docbank_legacy.py` |

### CLI

| Commands | Status | Proof |
| --- | --- | --- |
| `init-instance`, `profile`, `sync`, `status`, `bucket` (`init`, `list`, `show`, `verify`, `reindex`, `query`, `check-index`, `backup`, `restore-verify`, `status`), `changes`, `export` (stable exports above), `dropbox scan`, `gdrive collect`, `jira`, `email`, `collector-container` | stable | `tests/test_cli.py`, `tests/test_container.py`, `tests/test_gdrive_collect.py`, `tests/test_atlassian.py`, `tests/test_email.py`, `tests/test_dropbox.py` |
| `--json` output of `changes list`, `inventory *`, `locate`, `manifest` | stable for the documented keys; keys may be added | `tests/test_stable_contracts.py`, `tests/test_inventory_cli.py`, `tests/test_federation.py` |
| JSON printed by every other command | existing keys stable, keys may be added | per-command tests above |
| `confluence`, `servicenow`, `inventory`, `peers`, `manifest`, `locate`, `resolve` | experimental | `tests/test_atlassian.py`, `tests/test_servicenow*.py`, `tests/test_inventory*.py`, `tests/test_federation.py` |

### Why some contracts are experimental

Production evidence at 1.0 (about two weeks of use) covers Google Drive collection, Jira, local dropbox, and Gmail
through `sync`, `librarian-drop`, and the change feed. Confluence, ServiceNow, Drive inventory, and federation are
implemented and tested but have not run in production, so their commands and the `jira-ticket` and
`docbank-adopt` exports may change in a MINOR release. A receipt written by an experimental connector is still a
stable `collector.receipt/v1` document. Promotion to stable happens in a MINOR release and is recorded in
`CHANGELOG.md`.

## Release steps (owner)

1. Merge the release pull request. `tests/test_stable_contracts.py` fails unless `pyproject.toml`,
   `APP_VERSION` in `src/collector/constants.py`, and the top `CHANGELOG.md` heading agree.
2. Tag the merge commit: `git tag -s v1.0.0 && git push origin v1.0.0`.
3. Build the artifact from the tag: `python3 -m pip wheel . --no-deps -w dist/`, and attach the wheel to the
   GitHub release. Operators upgrade with `git pull --ff-only && pip install -e .` (see the README).
