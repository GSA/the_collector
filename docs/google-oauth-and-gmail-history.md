# Shared Google OAuth, Direct Gmail History Feed, and Unified Health Status

The Collector supports one shared, read-only Google OAuth 2.0 client for both Google Drive (`drive.readonly`) and Gmail (`gmail.readonly`), plus a direct Gmail `historyId` incremental feed and one unified `ok` / `stale` / `needs-login` health check.

## Read-only scopes and 0600 storage

- Only read-only scopes are permitted (`https://www.googleapis.com/auth/drive.readonly` and `https://www.googleapis.com/auth/gmail.readonly`). Any non-read-only scope is refused.
- OAuth client credentials (`google-oauth.json`) and tokens (`google-token.json`) reside under `~/.config/the_collector/` (or `COLLECTOR_CONFIG_DIR`) with `0600` file permissions and symlink checks.
- Override paths with `COLLECTOR_GOOGLE_OAUTH_CREDENTIALS` and `COLLECTOR_GOOGLE_OAUTH_TOKEN` when needed.
- Access tokens are cached in memory and refreshed directly over HTTPS against `https://oauth2.googleapis.com/token` without spawning external subprocesses.

## One-time sign-in

Place a Desktop OAuth client JSON file at `~/.config/the_collector/google-oauth.json` (`chmod 0600`), then run:

```bash
collector google login
```

The loopback PKCE flow sends `access_type=offline` and `prompt=consent` so Google returns a `refresh_token`. Use `--no-browser` in headless or WSL environments to print the authorization URL, and `--scope drive.readonly` or `--scope gmail.readonly` to limit scopes.

When `~/.config/the_collector/google-token.json` carries the required scope, `collector gdrive` and `collector email` automatically use it over a persistent keep-alive HTTPS connection. Existing `rclone_remote`, `bearer_token`, and Apps Script `webapp_url` configurations remain supported as fallbacks.

## Incremental Gmail collection (`--history`)

```bash
collector email collect --bucket /path/to/bucket --history --query "newer_than:7d" --max 100
```

- On the first run, `--full-rescan`, or an expired `historyId` (HTTP 404), the collector snapshots `profile.historyId`, runs the bounded `--query` fallback up to `--max`, and saves `history_id` only when the run completes cleanly.
- On subsequent runs, the collector polls `GET /gmail/v1/users/me/history` (`historyTypes=messageAdded`) — or Apps Script `action=history` when using the web-app fallback — and fetches only newly added messages.

## Unified health status

```bash
collector google status --bucket /path/to/bucket --max-age-minutes 60
```

Outputs JSON with a top-level `state` of `ok`, `stale`, or `needs-login`, plus per-source `gdrive` and `gmail` scope and cursor freshness details. Exits `0` when `ok` and `1` when `stale` or `needs-login`.
