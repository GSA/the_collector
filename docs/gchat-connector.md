# Google Chat Connector (`collector gchat`)

A strictly read-only connector for Google Chat over the REST API v1 (`https://chat.googleapis.com/v1`). It stages
thread and daily transcripts, plus uploaded attachments, as `collector.receipt/v1` receipts that
`export librarian-drop`, `export cohort-inbox`, and `export docbank` (prose mode) pick up like any other connector.
The `gchat` connector has no production history yet, so treat its commands and JSON keys as experimental (see
[`versioning-and-compatibility.md`](versioning-and-compatibility.md)).

## Read-only guarantees

- Only `GET` requests. Scopes are `chat.spaces.readonly`, `chat.messages.readonly`, and `chat.memberships.readonly`;
  any other scope is refused at login.
- Requests reuse the shared Google OAuth client and the keep-alive HTTPS opener, with bounded backoff on dropped
  connections, `429`, and `5xx`.
- A profile must list the spaces it may collect (`gchat.allow_spaces`). Any space outside the list is refused before a
  request is sent.

## One-time setup

1. In a Google Cloud project, enable the **Google Chat API** (`chat.googleapis.com`). If your Workspace restricts
   creating internal projects, create an OAuth consent screen of type **External**, publish it **In production**
   (so refresh tokens do not expire after seven days), and add your account.
2. You do not need to configure a Chat app for user-OAuth reads. Chat then answers `spaceEvents` with HTTP `404`
   (`Google Chat app not found`); the connector falls back to message scanning on its own.
3. Create a **Desktop** OAuth client, download its JSON, and save it as `~/.config/the_collector/google-oauth.json`
   with mode `0600` (see [`google-oauth-and-gmail-history.md`](google-oauth-and-gmail-history.md)).
4. Sign in with the Chat scopes added to the defaults:

```bash
collector google login --with-chat
```

`--with-chat` appends the three Chat scopes to whatever you request (or to the Drive and Gmail defaults), so you do
not repeat `--scope`. Plain `collector google login` keeps its Drive + Gmail default.

### WSL, SSH, and remote hosts

When the browser runs on a different machine than the collector, the redirect to `http://127.0.0.1:<port>/callback`
cannot reach a listener here. Use manual mode:

```bash
collector google login --with-chat --manual
```

1. Open the printed authorization URL in any browser and approve access.
2. The browser lands on a `127.0.0.1` page that fails to load. Copy the **full address** from the address bar.
3. Paste it at the prompt. A bare query string (`?code=...&state=...`) also works.

The collector verifies `state`, exchanges the code with the PKCE verifier, and writes the token with mode `0600`.
A state mismatch, an `error=` parameter, or a missing code aborts without writing anything. Start the login and paste
the redirected address within one session, because the expected `state` lives in that process.

## Discover spaces and scope collection

```bash
collector gchat spaces [--max N] [--type SPACE|GROUP_CHAT|DIRECT_MESSAGE] [--json]
```

Prints `name`, `spaceType`, `spaceThreadingState`, an allowed flag (`yes`/`no` against the active profile, `-`
without one), and `displayName`. Copy the IDs you want into `profiles.local.json`:

```json
"gchat": { "allow_spaces": ["spaces/AAAAEXAMPLE1"] }
```

Entries must match `spaces/<id>` exactly (`A-Z a-z 0-9 _ -`). `gchat.allow_spaces` defaults to `[]`, so a profile
collects no Chat space until you list one.

## Read and collect

```bash
collector --profile P gchat get spaces/AAAAEXAMPLE1/threads/T1   # one thread as Markdown
collector --profile P gchat get spaces/AAAAEXAMPLE1 --max 25      # newest messages of a space
collector --profile P gchat collect                               # every gchat.allow_spaces entry
collector gchat collect --bucket B --space spaces/AAAAEXAMPLE1 --since 2026-01-01T00:00:00Z --no-attachments
collector --profile P sync --connector gchat --export --material-only
```

`collect` options: `--space` (repeatable; defaults to the profile list), `--since ISO` (an explicit window; it does not move the stored watermark), `--full-rescan`,
`--max N` (messages newer than the watermark read per space per run, default 100; the overlap window is always read in full), `--no-attachments`, `--overlap-seconds`,
`--cursor-state`. `collector sync` collects `gchat.allow_spaces` incrementally with the other domains. A run is
partial (exit `1`) when any receipt is not `complete`, for example when an attachment download fails.

## What a receipt holds

- **Conversation unit** (`origin.upstream_id`): in threaded spaces (`THREADED_MESSAGES`, `GROUPED_MESSAGES`) one
  receipt per thread, `spaces/<id>/threads/<id>`. In unthreaded spaces and direct messages, one receipt per UTC
  calendar day, `spaces/<id>/days/YYYY-MM-DD`. A new or edited message re-reads its whole thread (or day), oldest
  first, so the receipt carries the complete conversation. A conversation over 5000 messages is recorded `partial`
  (exit `1`, cursor held) instead of passing as complete.
- **Artifact**: canonical JSON (`gchat-<id>.json`) with space metadata, a `users/<id>` to display-name and role map,
  and the ordered messages. Signed download URIs are removed so unchanged conversations re-hash identically.
- **Markdown rendition** (`role = markdown`): header (Space, Space Type, Thread or Window, Message Count, Time Span),
  then each message with timestamp, resolved sender (falling back to `users/<id>`), quoted text, edit and deletion
  notes, and attachment names. This rendition is what prose exports stage.
- **Attachments**: `UPLOADED_CONTENT` bytes come from `GET /v1/media/{resourceName}?alt=media` and become receipt
  attachments (skipped by `--no-attachments`, which marks the receipt `attachments_skipped`; files over 25 MiB are
  listed in `metadata.attachments_oversize`). Retained bytes are reused when a thread gains a reply. Google Drive
  attachments are never downloaded: they appear as links in the transcript and as
  `metadata.related_ids` entries `{"system": "gdrive", "id": "<driveFileId>", "relationship": "references"}`.
  Collect the files themselves through `collector gdrive` under its own scope rules.
- **`upstream_version`**: `count:<N>|latest:<max lastUpdateTime or createTime>|sha256:<hex>` from
  `build_gchat_version`. The digest covers each message's name, create/update/delete times, text, and attachment
  references, so a reply, edit, or deletion yields a new receipt and a material `collector.diff/v1`, while an
  unchanged re-poll reuses the existing receipt.

## Incremental behavior

Each space has its own cursor (`connector = gchat`, scope key `instance:https://chat.googleapis.com|space:<name>`).
A run lists messages with `createTime > <watermark minus overlap>` in ascending order. When a watermark exists it
also asks `spaceEvents` for `message.v1.updated` and `message.v1.deleted` events, which catches edits and deletions
in older threads. If `spaceEvents` answers `404` or `403`, the run continues with message scanning only. In that
mode an edit to a message older than the watermark appears at the next `--full-rescan` or when the conversation
next receives a message.

## Health

`collector google status` reports `gchat` (requires all three Chat scopes plus cursor freshness) when the token
carries a Chat scope, `gchat` cursors exist, or the active profile lists `gchat.allow_spaces`. Drive + Gmail-only
installations keep their current output.
