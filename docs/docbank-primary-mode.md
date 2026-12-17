# Original artifact bytes for docbank (`--primary-mode original`)

`collector export docbank` publishes, by default, the **prose** primary of each receipt: the raw file, or the Markdown
rendition of a JSON receipt. `--primary-mode original` is an explicit opt-in that publishes the **retained original
artifact** instead, byte for byte, with its own filename, MIME type, size and SHA-256.

```bash
collector export docbank --profile alpha-program --consumer alpha-originals \
  --url http://127.0.0.1:7777 --api-key-file ~/.config/the_collector/docbank.key \
  --target-source-scope internal --primary-mode original [--dry-run]
```

| Receipt | `prose` (default) | `original` |
| --- | --- | --- |
| JSON artifact with a Markdown rendition | the Markdown rendition | the JSON artifact |
| `structured-record` JSON only | nothing (`skipped_no_files`) | the JSON artifact |
| Binary, plain Markdown, any other file | the artifact | the artifact (identical) |
| Attachments | separate files | the same files, tags, paths and bytes |
| `scan_completeness = partial`, `retained: false` artifact | skipped | skipped |

Everything else is shared with the default mode and unchanged: window selection, handling floors (profile and
target vault, checked before any write), `<receipt_id>#primary` / `#att-<id>` facts, `original_path`, layout, the
exclusive lock, checkpoints, acknowledgement of the default window only, dry-run and replay behavior. Structured JSON is
published only because the operator asked for the original bytes; it is never treated as prose in the default mode.

The default stays byte-identical: `--primary-mode prose` (or omitting it) writes the same state file, paths and
report as before.

Policy holds (`--on-policy-violation hold`, see [docbank-policy-holds.md](docbank-policy-holds.md)) combine with
either mode: a held item is released later with the bytes the consumer's mode selects, and the hold record does not
depend on the mode.

## One mode per consumer

A consumer's state, cursor and vault nodes belong to one byte selection. The mode is recorded in the consumer's
publish state (`primary_mode`, absent for `prose`), and the collector refuses to mix:

- **A different mode on an existing consumer** stops the run before any write or acknowledgement. The state file, the
  cursor and the vault are untouched.
- **A new consumer on a vault that already holds the other mode's bytes** is blocked per file, not overwritten: a fact
  that exists with other bytes, a recorded file with other bytes, or a revision of a node whose active fact was
  published under the other mode reports `conflicting primary-file identity` in `blocked`, exits `1` and does not
  acknowledge the window.

### Safe path for a new consumer

1. Choose a new `--consumer` and a target vault that holds no files for these items. Provenance lookup is vault-wide,
   so a different `--parent-path` in a vault that already holds the other mode's facts does not isolate the modes.
2. Run with `--primary-mode original --dry-run` and confirm the `actions` show `create` with the `.json` (or original)
   filenames and no `blocked` entries.
3. Run without `--dry-run`. The default window is acknowledged only when every selected file is durable.

Keep running the same consumer with `--primary-mode original`; to return to prose, use another new consumer and a vault without those facts.

## Shared selector

The selection lives in one function, `collector.docbank_primary.select_primary(receipt, mode)`, used by
`plan_files(receipt, parent_path, seq, primary_mode)`. Any later consumer of the planned files, such as checkpoint
adoption of a recorded window, calls `plan_files` with the mode recorded in the consumer's state
(`recorded_primary_mode(load_publish_state(bucket, consumer))`) and gets exactly the files the run published; it needs no
second selection code.

## Tests and evaluation

- `tests/test_docbank_primary_mode.py` runs against the in-process synthetic vault in every test run and, with
  `COLLECTOR_DOCBANK_BIN` set (see [docbank-publish.md](docbank-publish.md)), against the pinned scratch daemon.
- `scripts/eval_docbank_primary_mode.py` publishes one synthetic bucket in both modes, each into its own scratch daemon,
  and prints hashes, filenames, MIME, sizes, node and version counts, replay writes and the acknowledged cursor, followed
  by the refusal cases. It reads no live data and moves no real cursor.
