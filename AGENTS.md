# Working agreements (`the_collector`)

- Read `docs/design/architecture.md` and `schemas/collector-receipt-v1.schema.json`
  before editing code. Keep documentation concise, affirmative, and aligned with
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
- Preserve strict separation of authority across the four-product Medallion architecture:
  - `the_collector` (Bronze) handles read-only external source collection
    (Gmail/EML, Jira, Confluence, local dropbox, Google Drive, and planned
    ServiceNow), immutable SHA-256 blob storage, `collector.receipt/v1` +
    `collector.diff/v1` provenance, derived rebuildable lookup indexes, and
    deterministic staging exports (`.librarian-drop`, cohort inboxes,
    structured evidence batches, and normalized ticket JSON). Never add
    schema-mutating ETL, ontology inference, or code analysis here.
  - `the_librarian` (Silver — Business Context & Ontology) owns extraction,
    standing-policy qualification, normalized work-item and CMDB projections,
    evidence-backed business-process/domain ontologies, contradiction-driven
    claim corrections, selection, and qualified MCP retrieval.
  - `the_explorer` (Silver — Code/Cloud + Gold) owns repository/cloud graph
    indexing and cross-domain archival, refactor, and service-consolidation
    correlation consuming `the_librarian`.
  - `the_engineer` owns the local agentic coding platform.
  - Connectors are strictly read-only (`GET` / read-only OAuth scopes); never
    add upstream write, upload, modify, or delete operations.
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
