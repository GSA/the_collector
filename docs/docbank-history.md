# Replay every retained revision to docbank (`--history all`)

`collector export docbank` publishes, by default, the **latest** change-feed event per upstream item in the window.
`--history all` is an explicit opt-in that replays **every eligible material revision** of each item, in change-feed
(`seq`) order, so a fresh vault ends with the item's whole retained history. See
[Publish to a docbank vault](docbank-publish.md) for the rest of the export.

```bash
collector export docbank --profile alpha-program --consumer alpha-history \
  --url http://127.0.0.1:7777 --api-key-file ~/.config/the_collector/docbank.key \
  --target-source-scope internal --history all [--dry-run]
```

| | `latest` (default) | `all` |
| --- | --- | --- |
| Events published | newest per item in the window | every material event of the item |
| Versions per file | one per run | one per eligible revision, one node, linked by `supersedes` |
| Report | unchanged | adds `history`, `history_gaps`, `skipped_nonmaterial`, `held_behind` |

The default is byte-identical: omitting `--history` writes the same state, paths and report as before.

## What is replayed

- **Eligible** events are `initial` or `material` change events (`is_material_classification`) whose receipt is
  retained and `scan_completeness = complete` and that select at least one file under `--primary-mode`. Handling-only
  changes are material, so a handling-only revision with identical bytes is its own version. `trivial` and `identical`
  events are counted as `skipped_nonmaterial`.
- **Order is the event `seq`, not the receipt.** A receipt reused after a different one (A, B, A) is a new event and a
  new version: the vault ends at A with the first A fact kept as inactive history.
- **One node per file.** Each version is `PUT /nodes/{id}/content` with `supersedes` naming the node's active fact
  (read back from the vault). Renames and `--parent-path` moves use the existing node move; an operator-relocated
  node keeps its place. Attachments follow their own tag: each attachment is a separate file with its own chain, and
  a revision that no longer has an attachment never writes it, so a removed attachment is not resurrected.
- **Policy modes combine.** Both floors are checked per revision. With `--on-policy-violation refuse`, a prohibited
  revision anywhere in the replayed history refuses the run before any write. With `hold`, the first prohibited revision of an item
  is held and no later revision of that item is published past it (`held_behind`); other items progress. When the
  floor permits it, the next default run publishes the held revision and the revisions that waited, in order, and
  releases the hold.

## Never duplicate, never roll back, never overwrite

Before every write the publisher reads the node's version chain from the vault (`GET /nodes/{id}/provenance`, the
`supersedes` links) and compares it to the item's eligible receipts in `seq` order:

| The vault's chain for the file | Outcome |
| --- | --- |
| Is a prefix of the item's history up to the one before this event | publish this event as the next version |
| Already holds this event's version (a rerun, a replay, a second consumer, lost state) | write nothing; the head is adopted into state |
| Holds a newer head than this event | write nothing (no rollback) |
| Misses earlier revisions, diverges from the item's history, has another writer's version or content, has several nodes, or is not one linear chain | **history gap**: nothing is written, the file is `blocked` with a `history gap:` reason, `history_gaps` counts it, the window is **not** acknowledged, and later revisions of the item wait |
| Holds the same fact with other bytes, or a foreign file sits at the path | `blocked` as in the default mode |

A history gap cannot be repaired in place: docbank versions are append-only, so inserting an older version under a
newer head would rewrite history. Publish the full history into a new `--consumer` on an empty target instead. A
trashed node is skipped (`skipped_trashed`) and never resurrected.

## Run safety

- The exclusive per-consumer lock, bounded windows, cursor semantics (acknowledge only the default window, only after
  every selected file is durable), `--from-seq` / `--to-seq` replays (never acknowledge), checkpoints and `--dry-run`
  are the default-mode ones. A dry run lists `create` and `revise` actions with their `seq` and writes nothing.
- An interruption leaves the cursor unmoved; the next run finds the versions already in the vault, writes only the
  missing ones and acknowledges. An uncertain write is reconciled by reading the chain back before any retry.
- Missing publish state costs a lookup, never a duplicate.

## One history mode per consumer

The mode is recorded in the consumer's publish state (`history_mode`, absent for `latest`). A consumer that ran in
the other mode is refused before any write, because a `latest` cursor has already passed events it never published.
Use a new `--consumer` and an empty target for a full backfill; hold records do not depend on the mode.

## Known limits

- History is only as complete as the change feed: a bucket that only observed the latest state of an item has nothing
  earlier to replay.
- Only material events are replayed; `trivial` revisions never become versions.
- A vault that already holds a `latest`-mode publication of an item cannot be extended with that item's earlier
  history (reported as a history gap).
- A revision a floor holds also holds every later revision of that item until it is released.
- Superseded versions stay in the vault (that is the point); bytes grow with the number of distinct revisions.

## Tests and evaluation

`tests/docbank_history_scenarios.py` holds the scenarios: they run against the synthetic vault in
`tests/test_docbank_history.py` on every test run and against the pinned scratch daemon in
`tests/test_docbank_history_contract.py` (see "Integration test" in [docbank-publish.md](docbank-publish.md) for
`COLLECTOR_DOCBANK_BIN`). `scripts/eval_docbank_history.py` prints before (`latest`) and after (`all`) metrics for A-B,
A-B-A, repeated files, a hold with a later release, a rename, an attachment and an interruption, each in its own
scratch daemon:

```bash
COLLECTOR_DOCBANK_BIN=$(python3 scripts/build_scratch_docbank.py) PYTHONPATH=src:tests python3 scripts/eval_docbank_history.py
```
