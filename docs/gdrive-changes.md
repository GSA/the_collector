# Poll Google Drive changes (`collector gdrive collect --changes`)

`collector gdrive collect --changes` reads the Drive changes feed and collects only the files that changed under the
approved roots. A new or edited file reaches the bucket, with a `collector.receipt/v1` receipt, within one poll
interval and no person starts a run. Drive access stays read-only (`GET` only). Push notifications (`changes.watch`)
need a public HTTPS callback and are not used; polling needs no inbound connection.

```bash
collector --profile alpha-program gdrive collect --changes
collector gdrive collect --changes --bucket B --folder 1SyntheticFolderId --drive-id 0ASyntheticDriveA1
collector --profile alpha-program gdrive collect --changes --full-rescan   # list every root again
```

Roots are approved exactly as for a plain `gdrive collect` (`gdrive.collect_roots`; `--folder` and `--drive-id` must be
among them). My Drive folders share one feed; each shared drive has its own feed and its own page token.

## What a run does

| Feed state | Behavior | Drive calls |
| --- | --- | --- |
| Saved token | Read the changes since it, keep files under an approved root, collect those | one `changes.list` per feed when idle, plus one download per changed file |
| No token (first run) | Read the start token, then list and collect every approved root | one full listing |
| Token expired or invalid (HTTP 400 or 410) | Same as no token | one full listing |
| Approved roots differ from the saved ones | Same as no token | one full listing |
| `--full-rescan` | Same as no token | one full listing |

- The start token is read **before** the listing, so a change made during the listing is replayed by the next poll.
  Files already retained are recognised by their upstream version and cost no download and no new receipt, so a
  fallback leaves no gap and no duplicate.
- The cursor is a `collector.cursors/v1` page token per feed (`page_token`, with the resolved roots in `metadata`).
- A folder moved or renamed into an approved root is walked, because its files report no change of their own. A change
  to an approved root itself (moved into a shared drive, renamed) resolves that root again and gives it a fresh
  listing and token on its current feed. A folder tree deeper than 64 levels is reported as an error, never skipped.
- Trashed, removed and access-revoked files are ignored: Drive hides them, and a change feed cannot prove absence. A
  full listing still reports `unobserved` files as `gdrive collect` does. Shortcuts are reported as skipped.

## Rate limits, server errors, and exit status

HTTP 429 and 5xx responses, and transient connection drops (reset by peer, TLS EOF, remote disconnect, timeout,
temporary DNS failure), back off (1, 2, 4, 8 seconds, at most 60) and retry up to four times. Authentication
failures, other 4xx responses, certificate errors and unknown hosts are not retried. A failure that
persists, or any change that cannot be collected, makes the run `partial` and exits `1`. **The saved token does not
move past a change that failed**: the next poll reads the same changes again, and unchanged files cost nothing.

## Report

The usual `gdrive collect` report gains a `changes` object with counts only:

```json
{"changes": {"feeds": [{"feed": "user", "mode": "incremental", "reason": "token", "changes_seen": 3,
                        "collected": 1, "unchanged": 0, "out_of_scope": 2, "ignored": 0, "cursor_saved": true}],
             "seen": 3, "collected": 1, "out_of_scope": 2, "api_calls": 2}}
```

`api_calls` counts every HTTP request of the run, retries included.

## Running it on a timer

Run the command from a scheduler such as a systemd user timer or cron every 15 minutes (add a randomized delay and
make the timer persistent so a missed run fires at the next start). The unit lives on the instance, not in this
repository. Staging for downstream consumers is a separate step (`collector export ...`).
