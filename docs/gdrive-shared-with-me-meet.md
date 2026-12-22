# Collect Meet transcripts and Gemini notes that others organize

When someone else organizes a Google Meet, Meet saves the transcript and the Gemini notes as Google Docs in the
organizer's My Drive and shares them with the attendees. No folder the collector owns covers them. A profile can
name the organizers it trusts, and `collector gdrive collect` (with or without `--changes`) then collects exactly
those organizers' Meet documents from shared-with-me. Everything else in shared-with-me stays unread. Drive access
stays read-only (`GET` only).

```json
"gdrive": {
  "collect_roots": ["1SyntheticFolderId"],
  "shared_with_me": {
    "organizers": [{"id": "organizer-a", "email": "organizer.a@example.test"}]
  }
}
```

A profile may list only `shared_with_me` and no `collect_roots`. Keep real addresses in the git-ignored
`config/profiles.local.json` (mode `0600`), never in a tracked file.

## What is selected

A file is collected only when all of these hold; any other file is ignored, so an unknown owner fails closed:

- Drive marks it as shared with the caller (`sharedWithMeTime`) and it is not trashed;
- it is a native Google Doc whose name ends in ` - Transcript` or ` - Notes by Gemini`;
- it has exactly one owner, and that owner's email (case-insensitive) is a listed organizer.

Recordings (for example `mp4`) and shortcuts are out of scope. A Gemini-notes Doc holds the Summary, Details and
Transcript in one document, so the Doc is the whole record. The selector reads the Docs themselves from
shared-with-me; it does not follow the shortcuts in a `Google Meet` folder, which would cost one metadata call per
shortcut and would miss later edits of the target (an edit changes the target, not the shortcut).

The receipt is an ordinary `collector.receipt/v1` for the `gdrive` connector, keyed on the Drive file ID, with the
same `.docx` artifact and plain-text rendition as any Google Doc. Its `metadata` adds `organizer` (the profile ID,
never an email or display name), `meeting_role` (`transcript` or `gemini-notes`), and, outside an approved folder root, `path` and `collect_root` set to
`shared-with-me`. `collector profiles show` prints organizer IDs only.

## How it fits the poll

Drive's user changes feed reports a file when it is shared with the caller (the change carries `sharedWithMeTime`
and the owner). The selector therefore reads the same `changes.list` response the
folder roots use, so an idle poll still costs one `changes.list` call and adds none.

| Situation | Behavior | Drive calls |
| --- | --- | --- |
| Saved token | Select Meet files from the changes already read | none beyond the feed |
| First run, expired token, `--full-rescan` | One bounded `files.list` per organizer (`sharedWithMe`, Doc, name filter, owner) | one listing per organizer |
| Organizer list changed (cursor reason `organizers-changed`) | Same listing, so a new organizer's earlier meetings are collected | one listing per organizer |

The cursor stores a short fingerprint of the organizer list, never the addresses. A later edit of a collected
document adds a new revision receipt; replays of an unchanged document cost no download and write no receipt. The
report gains `shared_with_me.selected` (a count) next to the usual `changes` counts. Transcripts can contain
controlled information: the bucket and exports follow the profile's handling floor like any other Drive file.
