# Publish retained items to a docbank vault (`collector export docbank`)

`collector export docbank` copies retained items from a profile's bucket into any
[docbank](https://github.com/kenn-io/docbank) vault through docbank's public HTTP API
only. docbank carries no collector-specific code: the collector sends each file with
docbank's `X-Docbank-Provenance` header, which binds one origin fact to the exact
content version in a single transaction.

This is the generic plug-in. It is separate from `export librarian-drop`, which stays
the path to `the_librarian`. The two share the selection rules and nothing else: they
write to different places, keep different state, and need different `--consumer` names.

```bash
collector export docbank --profile alpha-program --consumer alpha-vault \
  --url http://127.0.0.1:7777 --api-key-file ~/.config/the_collector/docbank.key \
  --parent-path /collector --target-source-scope internal [--target-cui] [--target-marking M] [--dry-run]
```

- `--url` (or `COLLECTOR_DOCBANK_URL`): the vault API base URL. Plain `http` is accepted
  only for a loopback address; anything else needs `https`. Redirects are never followed.
- `--api-key-file` (or `COLLECTOR_DOCBANK_API_KEY_FILE`): a `0600` file holding the key
  (`DOCBANK_API_KEY=<key>` or the bare key).
- `--consumer`: names the publisher. It keeps the change-feed cursor and the per-file
  state for **one vault**. Use a new name for another vault or another `--parent-path`
  tree; a state file bound to a different vault is refused.
- `--parent-path`: the vault folder to publish under (default `/`).
- `--target-source-scope`, `--target-cui`, `--target-marking`: the declared handling
  floor of the target vault (required, see Handling).
- `--dry-run`: reconciles with the vault (reads only) and lists the `create`, `revise`,
  `move` and `adopt` actions it would take. Nothing is written and no cursor moves.
- `--from-seq` / `--to-seq`: replay a window. A replay never acknowledges.

Exit code `0` means every selected file is durable in the vault; `1` means at least one
file was blocked (see `blocked` in the JSON report) and the window was **not**
acknowledged. Handling refusals and API failures stop the run and print an error.

## Contract

**Mapping.** Each published file carries one provenance fact:

| Provenance field | Value |
| --- | --- |
| `source_kind` | `collector.receipt/v1` |
| `source_description` | `<receipt_id>#primary`, or `<receipt_id>#att-<attachment_id>` for an attachment (one receipt can yield several files, so the suffix keeps lookups unique). When one attachment ID carries several files, each tag also carries `~<8-hex of the filename>` (and `~<8-hex of the SHA-256>` for equal names), so no file replaces another |
| `original_path` | `origin.locator`, plus `#att-<attachment_id>` for an attachment |
| `supersedes` | the fact identity this file's previous published revision holds (revisions only) |

docbank treats the receipt ID as an opaque string.

**Selection.** Same rules as `export librarian-drop`: the latest change-feed event per
upstream item in the window; `scan_completeness = partial` receipts are skipped (a later
`complete` receipt publishes normally); blobs with `retained: false` (federated
references) are skipped; `structured-record` JSON is never published as prose; the prose
primary is the raw file or its Markdown rendition; attachments are separate files.

**Layout.** `<parent>/<system>/<upstream_id>--<12-hex key>/<filename>`; attachments sit
under `attachments/`. The key suffix keeps two items with similar names apart.

**Handling.** docbank has no CUI or scope field, so the publisher checks before it
writes anything. Every selected receipt's `source_scope`, `cui` and `markings` must be
within the profile's floor **and** within the floor declared for the target vault. One
violation refuses the whole run (nothing is written, nothing is acknowledged). It never
downgrades or strips markings. A handling-only change with identical bytes is a new
receipt and publishes as a new revision.

**Fact tags are matched exactly.** The receipt ID ends at the first `#`; everything after it is the tag. An
attachment ID such as `x#att-1` or `p#primary` is therefore a different file from `att-1` or `primary`, and a
lookup never matches a fact by suffix.

**Durable state** (`state/docbank-publish/<consumer>.json`, `0600`, part of bucket
backups): per upstream key and file the node ID, content version ID, fact identity,
SHA-256, receipt ID and current path, plus the vault ID. State is a cache of what the
vault already says; losing it costs a lookup, never a duplicate (see below).

## Never assume a fresh target

Before every write the publisher asks the vault what already exists, through
`GET /api/v1/provenance/versions` for `collector.receipt/v1` + `<receipt_id>#<tag>`.
Local state is a hint, not authority. For each file:

1. **The fact already exists and is active** (an earlier run, a lost state file, a crashed
   run, or another writer): the publisher *adopts* it and records the node, version and
   fact identity. No `POST` or `PUT` is sent.
2. **No fact, but an earlier receipt of the same item was published:** the publisher walks
   the item's receipt history newest to oldest, looks up each `<receipt>#<tag>`, and sends
   `PUT /api/v1/nodes/{id}/content` with `If-Match` and `supersedes` set to the vault's
   **active** fact on that node (read back, never taken from cached state). `supersedes`
   only works on the same node, so a revision is never a re-upload by name.
3. **No collector fact anywhere, but a file sits at the target path:**
   - same bytes: the upload converges on that node and binds the collector fact (nothing
     is overwritten);
   - the node carries an active collector fact for the same file: it is revised;
   - other bytes with no collector provenance: the file is **blocked** and left alone.
4. **Nothing exists:** `POST /api/v1/uploads` with `X-Docbank-Blob-Hash`,
   `X-Docbank-Blob-Size` and the provenance header.

**Recorded state is a hint.** Even when state says a file is already at this receipt, the publisher checks that the
receipt's fact is still the node's active fact (another writer or an earlier failed run may have changed it) before it
counts the file as unchanged. A replay of an old window also checks the item's later events: it never creates a file a
later event no longer has (a removed attachment), and never a second node for a renamed file.

**Order decides, not receipt identity.** Every comparison uses the change feed's event
order. A file whose receipt's latest event is *later* than the event being published is
newer in the vault: replaying an older, never-published window (for example receipt A
after B was published, with no local state) writes nothing, reports `skipped_older`, and
never rolls the vault back. A receipt can legitimately come back: if upstream reverts to
earlier content, the bucket reuses that receipt ID and appends a new change event. When
that event is later than the one behind the vault's active fact, the publisher publishes
it as a new version superseding the active fact (A, then B, then A leaves the vault at A
with the first A fact kept as inactive history), and the window is acknowledged because
the content was published. A replay with `--from-seq/--to-seq` never acknowledges.

To avoid duplicate writes against a vault that may already hold collector provenance
(for example one published by another collector instance, an earlier tool, or a restored
state directory): run with `--dry-run` first and read the `actions` list. Expect
`adopt`, not `create`, for items the vault already holds. Use a dedicated `--consumer`
per vault, and do not point two publishers with different `--parent-path` values at the
same vault for the same items: a changed `--parent-path` moves the recorded node (a
rename, not a second node), and only nodes the publisher placed are ever moved.

## Writes and recovery

- **Rename or move upstream:** the existing node is renamed or moved with
  `PATCH /nodes/{id}` (`dest_path`). A second node is never created, because uploads
  converge by parent and name. A move whose destination exists is blocked.
- **Upstream deletion (`unobserved`):** the publisher leaves the node in place. No change
  event is written for an unobserved item, and the upstream may hide an item for reasons
  other than deletion. Trash it in docbank if you decide it should go. Receipt lookup
  still returns versions on trashed nodes, so a trashed node is skipped
  (`skipped_trashed`) and never resurrected by a later revision.
- **Uncertain write** (timeout, reset, crash): before any retry the publisher reads the
  node's active fact. If it is this receipt's, the write committed and the file is adopted.
  If not, it re-reads the node and sends the write again once. A stale `If-Match` (`412`)
  reconciles the same way: it adopts a write that landed, skips when a later event landed,
  and otherwise retries with the node's current revision and **current active fact**, so a
  writer that revised the node in between never leaves the file blocked.
- **Locking and checkpoints:** one lock per consumer is held from window selection through the final state
  checkpoint and the acknowledgment, so two runs never share a window. State is written every
  `DOCBANK_STATE_CHECKPOINT_WRITES` changes (moves count) and when a run ends or is interrupted.
- **Moves:** a move whose response is lost, or whose revision is stale, reads the node back and is not repeated once it
  landed; an interrupted move-only batch resumes with only the moves still missing. A node an operator relocated keeps
  its place: the recorded path stays the publisher's own, so later layout changes do not drag it back.
- **Acknowledgement:** `collector changes ack` for the consumer happens only after every
  selected file is durable in the vault and in local state, and only for the default
  window. A blocked file, an error or a handling refusal leaves the cursor where it was,
  and the next run retries only what is missing.
- **Re-running** over the same window writes nothing: every file is unchanged.

## Integration test (the contract)

`tests/docbank_scenarios.py` is the contract: new item, retry, new revision with
`supersedes`, two receipts with the same bytes, attachment, partial receipt skipped,
handling refusal, rename, lost response then reconcile, lost state, a preexisting file
and a preexisting fact. It runs two ways:

- `tests/test_docbank_publish.py` against a synthetic in-process vault, in every test run;
- `tests/test_docbank_contract.py` against a real docbank daemon built from the commit in
  `tests/docbank_pin.json`.

To run the real-daemon test:

```bash
bin=$(python3 scripts/build_scratch_docbank.py)       # builds the pinned commit; needs git and Go
COLLECTOR_DOCBANK_BIN=$bin python3 -m unittest discover -s tests -p 'test_docbank_contract.py' -v
```

Each test starts its own scratch daemon with `[intake] api_only = true` (so the
publication path is `POST /api/v1/uploads` alone; `GET /api/v1/restrictions` confirms
it), its own `HOME`, vault directory, loopback port and API key, and stops it afterwards.
It never contacts a live instance and changes no timer or real cursor. Receipts are
synthetic.

### CI lane for the real daemon

`.github/workflows/docbank-contract.yml` runs these suites against the pinned build, separately from `ci.yml`
(which keeps the in-process vault and skips the real-daemon classes). Triggers: a pull request that touches the
publisher, client, change feed or export code (`src/collector/docbank_*.py`, `cli.py`, `bucket.py`, `changes.py`,
`export.py`), the docbank tests and scenarios, the pin, the build or lane scripts or the workflow itself, and manual
`workflow_dispatch`. It has read-only `contents` permission, a 20-minute limit and no secrets; it builds the pin with
`scripts/build_scratch_docbank.py` and starts only loopback scratch daemons.

The lane runs `scripts/run_docbank_contract.py`, which executes the pinned-daemon classes only (publish, history,
legacy adoption, policy holds and the embedded `--primary-mode original` daemon class), prints executed and skipped
totals per class and the duration, and exits non-zero when the binary is missing or not the pinned commit, a required
class is absent or selected no tests, any test is skipped, or any test fails. Reproduce it locally:

```bash
export COLLECTOR_DOCBANK_BIN=$(python3 scripts/build_scratch_docbank.py)   # needs git and Go
python3 scripts/run_docbank_contract.py
```

A local `COLLECTOR_DOCBANK_BIN` run of the plain `unittest` commands above keeps working, and skips when it is unset.
The pin check in `tests/test_docbank_contract_gate.py` runs in every default test run.

`scripts/eval_docbank_ordering.py` prints the ordering outcomes (vault content, writes,
acknowledgement) for a replay of an older receipt and a reversion, each in its own scratch
daemon, with `COLLECTOR_DOCBANK_BIN` set the same way.

The pin changes only through a deliberate commit: edit `tests/docbank_pin.json`, rebuild,
and re-run the contract test. If docbank behavior seems to need a change, open a docbank
task that stands on its own as a generic gain for any docbank user.
