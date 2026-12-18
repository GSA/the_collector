# Adopt a legacy publisher checkpoint (`collector export docbank-adopt`)

A legacy publisher may already have placed files in a docbank vault and recorded them in a read-only SQLite checkpoint.
`collector export docbank-adopt` verifies that checkpoint against the bucket and the vault's public API, then records
it as the native publish state of a **new consumer**. The vault is only read: nothing is uploaded, renamed, moved or
copied, and the consumer's cursor never moves. See [Publish to a docbank vault](docbank-publish.md) for the native run
that follows.

```bash
# 1. read-only preflight (default): verifies every row and plans the first native run
collector export docbank-adopt --profile alpha-program --consumer alpha-vault \
  --checkpoint legacy-checkpoint.sqlite --url http://127.0.0.1:7777 --api-key-file ~/.config/the_collector/docbank.key \
  --parent-path /collector --target-source-scope internal [--on-policy-violation hold] [--primary-mode original]
# 2. record the verified checkpoint as native state
collector export docbank-adopt ... --apply
# 3. the first native run reconciles every event and acknowledges
collector export docbank --profile alpha-program --consumer alpha-vault ... [same flags]
```

Exit code `0` means every row verified; `1` means at least one mismatch (listed in `mismatches`) and **nothing** was
adopted. Use the same `--parent-path`, floors, `--on-policy-violation` and `--primary-mode` in all three steps.

## Checkpoint input

A SQLite file with a `published` table whose columns include `target_uid` (vault ID), `receipt_id`, `origin`
(original locator), `sha256` (byte hash), `node_id`, `version_id` and `fact_id`. It is opened read-only (`mode=ro`) and
refused if it is a symlink or changes while read; the report carries its SHA-256. A bare `receipt_id` is a legacy
primary; `<receipt_id>#att-<attachment_id>` is an attachment. Tests recreate the schema synthetically in
`tests/docbank_legacy_scenarios.py`.

## What is verified (per row, through the public API)

| Check | Refused when |
| --- | --- |
| Vault identity | `target_uid` is not the vault's ID (checked first; nothing else is read) |
| Receipt binding | the receipt is not in this bucket, is partial or unretained, or has no such file under `--primary-mode` |
| Original locator | `origin` is not the receipt's `origin.locator` (`#att-<id>` for attachments) |
| Byte hash | `sha256` differs from the bytes the receipt selects, or the vault holds the fact with other bytes |
| Node and version | the fact is not active on that node, the node's current version or hash differ, or the node is missing or trashed |
| Supersession chain | the node's chain for the file is not one linear history ending at the recorded active fact |
| Attachment tags | several files of the receipt share the attachment ID (ambiguous), or the tag is unknown |
| Collisions | one receipt file, node or fact appears twice, two heads of one upstream file, or native state already records another file there |
| Dual facts | the vault holds both a bare and a tagged primary fact for the receipt |

Nothing is guessed: a mismatch is reported with its row number and reason, and the whole adoption stops.

## What a native run does afterwards

- The adopted node keeps its path. Its recorded path is the native layout path, so a node elsewhere is treated like an
  operator-placed one and stays put (`off_layout` counts them); later `--parent-path` changes and renames move native
  nodes as usual, and operator moves are kept.
- A **bare fact** is read as the file's `primary` only for a consumer that adopted a checkpoint (a marker in
  `state/docbank-legacy/<consumer>.json`, `0600`). The next revision is a `PUT` on the original node superseding the
  adopted fact, so one file stays one node. With the marker, lost publish state recovers from the vault with no write.
- The first run reconciles **every** event from the start of the feed: unrepresented history publishes (or is skipped
  by the usual rules), policy holds are recorded and counted, and only then is the cursor acknowledged. The preflight's
  `native` section previews it (`created`, `revised`, `held`, `blocked`, `actions`) without writing.
- `--history all` is not supported for an adopting consumer.

## Interruption and replay

`--apply` writes the marker first, then the state; running it again is idempotent (`already_adopted`). An interruption between the two
writes leaves a marker without state: a native run then finds bare facts by receipt lookup (a lookup, not the row
verification), so re-run `--apply` first. A consumer that
already acknowledged events, or that tracks another export, is refused: adopt into a new consumer.

## Cutover and rollback

1. **Pause the legacy writer.** There must be one writer per vault tree; never run both.
2. Back up the checkpoint file and the bucket (`state/` is part of bucket backups).
3. Run the preflight and read `mismatches`, `off_layout` and `native`. Resolve every mismatch in the vault or the
   bucket, not in the checkpoint.
4. Run with `--apply`, then the first native run, and confirm replay writes nothing.
5. Cutover is manual; no timer or live switch is installed.

**Rollback** is possible until the first native write: delete the consumer's `state/docbank-publish/` and
`state/docbank-legacy/` files and resume the legacy writer from its untouched checkpoint. After native writes the vault
holds new versions and facts that the legacy checkpoint does not know; the legacy writer would see those nodes as
changed. Keep the native publisher, or restore the vault from its own backup. Librarian originals are out of scope.

## Tests and evaluation

`tests/docbank_legacy_scenarios.py` runs against the synthetic vault (`tests/test_docbank_legacy.py`) and the pinned
scratch daemon (`tests/test_docbank_legacy_contract.py`; see [docbank-publish.md](docbank-publish.md) for
`COLLECTOR_DOCBANK_BIN`). `scripts/eval_docbank_legacy.py` prints aggregate before (no adoption) and after (adopted)
counts on the daemon:

```bash
COLLECTOR_DOCBANK_BIN=$(python3 scripts/build_scratch_docbank.py) PYTHONPATH=src:tests python3 scripts/eval_docbank_legacy.py
```
