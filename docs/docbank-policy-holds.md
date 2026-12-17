# Policy holds for `collector export docbank`

`collector export docbank` checks every selected receipt against two handling floors: the profile's and the one
declared for the target vault (`--target-source-scope`, `--target-cui`, `--target-marking`). Two modes decide what a
violation does. See [Publish to a docbank vault](docbank-publish.md) for the rest of the export.

```bash
collector export docbank --profile alpha-program --consumer alpha-vault ... \
  --on-policy-violation hold        # default: refuse
```

| Mode | A receipt above a floor |
| --- | --- |
| `refuse` (default) | The whole window is refused before any write; nothing is acknowledged. Nothing is recorded. |
| `hold` | That item is withheld, a minimal hold is recorded, and every other eligible item publishes. |

## What a hold guarantees

- **No part of a prohibited receipt is published**: not the primary, not an attachment. Nothing is downgraded,
  stripped or re-marked. Both floors are checked; a receipt over either one is held.
- **Unrelated eligible items progress.** The default window is acknowledged past the held events, so the consumer's
  cursor does not stall behind one prohibited item.
- **The hold is persisted first.** `state/docbank-holds/<consumer>.json` (`0600`, directory `0700`, included in bucket
  backups) is written before any vault write and before the acknowledgment. An interruption at any point leaves either
  the hold recorded with the cursor unmoved, or both, and the next run converges without duplicate writes.
- **Minimum metadata only.** Each record keeps the upstream key, the change `seq`, the `receipt_id`, reason codes and the
  first-held time. It holds no scope, marking, title, locator or content.
- **Reasons are codes**: `profile-source-scope`, `profile-cui`, `profile-markings`, `target-source-scope`,
  `target-cui`, `target-markings`.

## Reconsideration

Every default-window run in either mode reconsiders the recorded holds, **even when the change feed has no new events**.
For each held item the run re-evaluates the held receipt against the floors you pass now:

- **Now permitted** (a wider `--target-*` floor or a wider profile floor): it publishes through the normal path and the
  hold is released (`holds_released`). A later empty run finds the file unchanged and writes nothing.
- **Still prohibited**: the record stays, with its first-held time; nothing is written (`held`, `held_reasons`).
- **A newer event of the same item arrives**: the newer event wins. An allowed newer revision publishes and the hold is
  dropped (`holds_superseded`); the held older revision never reaches the vault. A prohibited newer revision replaces the
  record. A newer revision that publishes nothing (partial scan, unretained data) also ends the hold: the held older
  revision is obsolete and is never published later, even when the floor is widened. Until then an older event is never published ahead of a newer held one, so there is no stale publication or
  rollback; one item stays one node, revised in event order.
- A refusal-mode run still refuses a window that has a prohibited receipt, but it also reconsiders and releases holds
  that the floors now permit.

Holds are distinct from other outcomes. `blocked` (a write conflict, such as a foreign file at the target path) and
`skipped_partial`, `skipped_unresolved_references` (unretained data) and `skipped_older` keep their meaning. A run
with `blocked` entries acknowledges nothing, though recorded holds are kept. Authentication failures and transport
errors stop the run as before.

## Run safety

- The per-consumer run lock covers selection, hold persistence, the vault writes and the acknowledgment.
- `--dry-run` reports holds and the actions it would take, writes nothing, records nothing, releases nothing.
- `--from-seq` / `--to-seq` replays never acknowledge and never change hold records. A replay holds the same items in its
  report; it does not reconsider recorded holds, so use a default-window run for that.
- Invalid hold state fails closed before any write: bad JSON, an unknown schema, a different consumer, a record that
  names an unknown event, an upstream key or receipt that does not match the feed, empty or unknown reasons, a symlink or
  a non-regular file.

## Report

The JSON report gains `held`, `held_reasons` (counts per code), `holds_released`, `holds_superseded` and
`holds_outstanding`. Exit status is `0` unless an item is `blocked`; a held item alone does not fail the run, so
alert on `holds_outstanding` if holds need an owner.

## Full-history replay

Holds are keyed by upstream item and the feed `seq`. A full-history replay with a new consumer name starts with no
holds: under `hold` it holds the same prohibited items and publishes the rest; under `refuse` it refuses. Held items
are therefore never "lost" by a replay: each run decides again from the receipts, the floors and the vault. To publish
a held item, widen the floor deliberately (a policy decision outside this tool) and run the default window again;
nothing needs to be edited in the hold file. Deleting it only costs the first-held time and the knowledge of events
already acknowledged: delete it only together with resetting the consumer's acknowledgment, or the held event is
passed unrecorded.

## Tests and evaluation

`tests/docbank_hold_scenarios.py` holds the scenarios. They run against the synthetic vault in
`tests/test_docbank_holds.py` on every test run, and against the pinned scratch daemon in
`tests/test_docbank_holds_contract.py` (see "Integration test" in [docbank-publish.md](docbank-publish.md) for
`COLLECTOR_DOCBANK_BIN`). `scripts/eval_docbank_holds.py` prints the before (`refuse`) and after (`hold`) metrics for
each scenario on its own scratch daemon:

```bash
COLLECTOR_DOCBANK_BIN=$(python3 scripts/build_scratch_docbank.py) PYTHONPATH=src:tests python3 scripts/eval_docbank_holds.py
```
