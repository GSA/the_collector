# Working agreements (`the_collector`)

- Before editing code, read the `architecture.md` sections for the modules you touch.
  Keep documentation concise, affirmative, and aligned with
  shipped behavior.
- Document a new connector, export or command in a new file under `docs/`
  named for it, with one link line in its sorted position in `README.md` or
  `docs/design/architecture.md`. In those shared docs, change only the lines the
  change makes wrong and keep all other text byte-identical, so parallel
  workspaces merge cleanly.
- Centralize product names, environment variable prefixes, and configuration
  paths in `src/collector/constants.py` and `src/collector/config.py` with
  explicit fallback support; never hard-code product/project names, internal
  hostnames, or config directories across modules.
- Stay inside the Bronze boundary in `~/AGENTS.md`/`docs/design/architecture.md`: read-only collection, immutable bytes, receipts, and deterministic exports. No ETL, ontology inference, or code analysis. Connectors use read-only scopes only.
- Keep changes, plans, reviews, and recommendations inside the requested task or
  ticket scope; ask before expanding scope, changing adjacent code, or proposing
  extra work. Fix or recommend actions only for problems observed in code,
  tests, logs, or a reproduced run. Do not add guards, fixes, or follow-up
  suggestions for hypothetical issues you have not hit.
- Validate only what you changed: run the test modules for the code you edited plus `ruff check`. Run the full suite at most once before opening a PR. Do not run `scripts/build_scratch_docbank.py`, the docbank contract lane, or eval/bench scripts unless the task changes docbank publishing or explicitly asks.
- Evolve `collector.receipt/v1` additively only: add enum values to
  `CONNECTORS` / `RENDITION_ROLES` and the schema together, never rename, remove,
  or repurpose them. Build `upstream_version` for ServiceNow and Drive with
  `src/collector/versions.py`.
- Never fabricate `upstream_version` or remote identity from filenames; local
  path and `.eml` sources record `upstream_version: null`.
- Enforce `0700` directory and `0600` file permissions on credential files and
  retained buckets, refuse symlinks and path traversal, detect concurrent local
  file mutation during ingest, and refuse non-gitignored destinations inside a
  Git working tree.
- Keep this public GSA repository completely free of customer data, internal
  project names, real Jira keys/URLs, CUI, credentials, and machine-specific
  paths. Use synthetic fixtures in tests and documentation.
- Track tasks with `kata` (`.kata.toml` binds `the_collector`). Search before
  creating, claim before editing, deliver on feature branches via pull requests
  (never commit or push to `main`), run `roborev review --branch --wait
  --min-severity medium` at most once per delivery, and leave Kata tasks open
  with `work.pr_url` and `needs-review` until the pull request merges.
