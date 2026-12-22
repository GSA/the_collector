# Google Docs that exceed Drive's export size limit

Drive refuses to export a Google Doc, Sheet or Slides file above its export size limit (HTTP 403 with the reason
`exportSizeLimitExceeded`). The refusal is permanent for that version. `collector gdrive collect` (full and
`--changes`) treats exactly this refusal as an **export omission** instead of a failed run:

- The version is not collected and no receipt is written for it. Receipts, bytes and provenance already retained for
  that file stay unchanged and stay the latest receipt.
- The run reports it under `export_omissions` and in `export_omissions_outstanding`, and the command prints a warning
  on stderr while any omission is outstanding. An omission is never a successful receipt and never silent.
- An otherwise complete run is `complete`, so its feed saves its changes token and the next poll costs one
  `changes.list` request per feed instead of relisting every file.
- A new version of the document is requested normally. If it exports, it is collected and the omission clears.

Only a 403 whose structured error carries that reason is an omission. Other 403 responses (permission, quota,
rate limit), 4xx and 5xx responses, malformed bodies and incomplete listings remain errors: the run is `partial`, exits
`1`, and the feed does not save its token, so no unprocessed change is lost.

## Report

```json
{"export_omissions": [{"file_id": "1SyntheticDocId", "name": "Meeting Minutes", "path": "Projects",
                       "reason": "export-size-limit", "upstream_version": "v4;export=application/vnd...document",
                       "status": "new", "first_observed_at": "2026-12-22T00:00:00Z",
                       "retained_receipt_id": "rcpt-..."}],
 "export_omissions_outstanding": 1}
```

`status` is `new` the first time a version is refused and `known` when the same version is seen again (it is listed
but not requested again). `retained_receipt_id` appears only when an earlier version was collected.
`export_omissions_outstanding` counts every recorded omission, including ones not met in this run.

## State

Omissions live in `state/gdrive-export-omissions.json` (`collector.gdrive-export-omissions/v1`, mode `0600`): file ID,
name, path, root, version and first-seen time. It holds no document content and is rebuildable; deleting it makes the
next run request each oversized version once and record it again.

## Recover skipped items

1. Split or shrink the document in Drive, or accept the omission. A changed version is collected on the next run.
2. To request an unchanged version again (for example after Drive raised a limit), run
   `collector gdrive collect --retry-omitted [--changes]`. It re-reads each recorded file by ID, with no folder walk, checks it is still under an approved root,
   and collects it if the export now succeeds. A still-too-large file stays recorded.
3. A trashed, removed or moved-out file drops out of the list when a change reports it or `--retry-omitted` reads it.

Drive access stays read-only (`GET` only).
