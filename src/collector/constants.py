"""Centralized constants, schema identifiers, environment keys, and format tables."""

import re

APP_NAME = "the_collector"
APP_SLUG = "collector"
APP_VERSION = "1.0.0"

# Receipt `origin.connector` values. Not sync domains: `email` covers both Gmail and EML.
DROPBOX_CONNECTOR = "human-dropbox"
GMAIL_CONNECTOR = "gmail"
EML_CONNECTOR = "eml"
JIRA_CONNECTOR = "jira"
CONFLUENCE_CONNECTOR = "confluence"
GDRIVE_CONNECTOR = "gdrive"
GCHAT_CONNECTOR = "gchat"

BUCKET_SCHEMA = "collector.bucket/v1"
BUCKET_MANIFEST = "collector-bucket.json"
RECEIPT_SCHEMA = "collector.receipt/v1"
CURSOR_SCHEMA = "collector.cursors/v1"
CURSOR_STATE_FILENAME = "cursors.json"
DEFAULT_OVERLAP_SECONDS = 300
DIFF_SCHEMA = "collector.diff/v1"
CHANGE_SCHEMA = "collector.change/v1"
BATCH_SCHEMA = "collector.batch/v1"
BATCH_MANIFEST_FILENAME = "batch.json"
CONSUMER_SCHEMA = "collector.consumer/v1"
CATALOG_SCHEMA = "collector.catalog/v1"
CATALOG_RELATIVE = "index/catalog.sqlite"
INSTANCE_SCHEMA = "collector.instance/v1"
INSTANCE_MANIFEST = "instance.json"
PROFILES_SCHEMA = "collector.profiles/v1"
MANIFEST_SCHEMA = "collector.manifest/v1"
PEERS_SCHEMA = "collector.peers/v1"
BACKUP_SCHEMA = "collector.backup/v1"
BACKUP_MARKER_SCHEMA = "collector.backup-remote/v1"
BACKUP_MARKER = "collector-backup.json"
BACKUP_SNAPSHOT_ID_RE = re.compile(r"^snap-[0-9]{6}-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8}$")

# Derived, rebuildable metadata inventory of upstream files and locations (never content bytes).
INVENTORY_SCHEMA = "collector.inventory/v1"
INVENTORY_RELATIVE = "index/inventory.sqlite"
# Peer-reported items keep their original platform and carry a `via` chain; "collector" is not a platform.
INVENTORY_PLATFORMS = frozenset({"gdrive", "gmail", "confluence", "jira", "dropbox"})
INVENTORY_PEER_SCOPE_PREFIX = "collector:"
INVENTORY_STATES = frozenset({"observed", "unobserved"})
INVENTORY_DEFAULT_LIMIT = 100
INVENTORY_MAX_LIMIT = 1000
INVENTORY_CURSOR_PREFIX = "inventory:"

# Google Drive (read-only inventory; drive.readonly scope or an rclone read-only token).
GDRIVE_API_BASE = "https://www.googleapis.com/drive/v3"
GDRIVE_INSTANCE = "https://drive.google.com"
GDRIVE_COLLECTIONS = ("my-drive", "shared-with-me", "shared-drive")

# Shared read-only Google OAuth 2.0 (Drive + Gmail; strictly read-only scopes).
GOOGLE_OAUTH_AUTH_URL = "https://accounts.google.com/o/oauth2/v2/auth"
GOOGLE_OAUTH_TOKEN_URL = "https://oauth2.googleapis.com/token"
GOOGLE_DRIVE_READONLY_SCOPE = "https://www.googleapis.com/auth/drive.readonly"
GOOGLE_GMAIL_READONLY_SCOPE = "https://www.googleapis.com/auth/gmail.readonly"
GOOGLE_CHAT_SPACES_READONLY_SCOPE = "https://www.googleapis.com/auth/chat.spaces.readonly"
GOOGLE_CHAT_MESSAGES_READONLY_SCOPE = "https://www.googleapis.com/auth/chat.messages.readonly"
GOOGLE_CHAT_MEMBERSHIPS_READONLY_SCOPE = "https://www.googleapis.com/auth/chat.memberships.readonly"
GOOGLE_CHAT_READONLY_SCOPES = (
    GOOGLE_CHAT_SPACES_READONLY_SCOPE,
    GOOGLE_CHAT_MESSAGES_READONLY_SCOPE,
    GOOGLE_CHAT_MEMBERSHIPS_READONLY_SCOPE,
)
GOOGLE_READONLY_SCOPES = (GOOGLE_DRIVE_READONLY_SCOPE, GOOGLE_GMAIL_READONLY_SCOPE)
# Scopes requested when `collector google login` gets no `--scope` (Chat is opt-in through `--with-chat`).
GOOGLE_DEFAULT_SCOPES = GOOGLE_READONLY_SCOPES
GOOGLE_ALLOWED_READONLY_SCOPES = frozenset((*GOOGLE_READONLY_SCOPES, *GOOGLE_CHAT_READONLY_SCOPES))
GOOGLE_OAUTH_CREDENTIALS_FILENAME = "google-oauth.json"
GOOGLE_OAUTH_TOKEN_FILENAME = "google-token.json"
GOOGLE_TOKEN_REFRESH_MARGIN_SECONDS = 120
GOOGLE_HEALTH_STATES = frozenset({"ok", "stale", "needs-login"})
GOOGLE_DEFAULT_MAX_AGE_SECONDS = 3600

# Direct Gmail REST API v1 (read-only GET; gmail.readonly scope).
GMAIL_API_BASE = "https://gmail.googleapis.com/gmail/v1"
GMAIL_RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})
GMAIL_MAX_RETRIES = 4
GMAIL_MAX_BACKOFF_SECONDS = 60

# Direct Google Chat REST API v1 (read-only GET; chat.*.readonly scopes).
GCHAT_API_BASE = "https://chat.googleapis.com/v1"
GCHAT_INSTANCE = "https://chat.googleapis.com"
GCHAT_RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})
GCHAT_MAX_RETRIES = 4
GCHAT_MAX_BACKOFF_SECONDS = 60
GCHAT_DEFAULT_COLLECT_LIMIT = 100
GCHAT_MAX_ATTACHMENT_BYTES = 25 * 1024 * 1024
GCHAT_SPACE_RE = re.compile(r"^spaces/[A-Za-z0-9_-]+$")
GCHAT_THREAD_RE = re.compile(r"^spaces/[A-Za-z0-9_-]+/threads/[A-Za-z0-9_-]+$")
GCHAT_PAGE_SIZE = 100
GCHAT_MAX_PAGE_SIZE = 1000
GCHAT_MAX_CONVERSATION_MESSAGES = 5000
GCHAT_MAX_EVENT_PAGES = 10
GCHAT_WEB_BASE = "https://chat.google.com/room"
GDRIVE_FILE_VIEW_URL = "https://drive.google.com/file/d/{file_id}/view"
GCHAT_SPACE_TYPES = ("SPACE", "GROUP_CHAT", "DIRECT_MESSAGE")
GCHAT_THREADED_STATES = frozenset({"THREADED_MESSAGES", "GROUPED_MESSAGES"})
GCHAT_EVENT_MESSAGE_UPDATED = "google.workspace.chat.message.v1.updated"
GCHAT_EVENT_MESSAGE_DELETED = "google.workspace.chat.message.v1.deleted"
GDRIVE_FOLDER_MIME = "application/vnd.google-apps.folder"
GDRIVE_SHORTCUT_MIME = "application/vnd.google-apps.shortcut"
GDRIVE_NATIVE_MIME_PREFIX = "application/vnd.google-apps."
GDRIVE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{5,128}$")
# Native Google files are exported to Office formats the Librarian already ingests; text/plain is a companion
# rendition where Drive offers a faithful one (Sheets have none: CSV export covers only the first sheet).
GDRIVE_NATIVE_EXPORTS: dict[str, tuple[str, str]] = {
    "application/vnd.google-apps.document": (
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        ".docx",
    ),
    "application/vnd.google-apps.spreadsheet": (
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        ".xlsx",
    ),
    "application/vnd.google-apps.presentation": (
        "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        ".pptx",
    ),
}
GDRIVE_TEXT_EXPORTS = frozenset(
    {"application/vnd.google-apps.document", "application/vnd.google-apps.presentation"}
)
GDRIVE_TEXT_EXPORT_MIME = "text/plain"
# Meet transcripts and Gemini notes that other people organize (profile `gdrive.shared_with_me`).
GDRIVE_MEET_DOC_MIME = "application/vnd.google-apps.document"
GDRIVE_MEET_NAME_RE = re.compile(r" - (Transcript|Notes by Gemini)$", re.IGNORECASE)
GDRIVE_MEET_ROLES = {"transcript": "transcript", "notes by gemini": "gemini-notes"}
GDRIVE_ORGANIZER_ID_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")
GDRIVE_ORGANIZER_EMAIL_RE = re.compile(r"^[^@\s'\"\\]+@[^@\s'\"\\]+\.[^@\s'\"\\]+$")
GDRIVE_SHARED_WITH_ME_ROOT = "shared-with-me"
GDRIVE_DEFAULT_COLLECT_LIMIT = 500
GDRIVE_MAX_DOWNLOAD_BYTES = 100 * 1024 * 1024
GDRIVE_MAX_FOLDER_DEPTH = 64
# Changes-feed polling: back off on rate limits and 5xx, then give up so the run exits non-zero.
GDRIVE_RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})
GDRIVE_MAX_RETRIES = 4
GDRIVE_MAX_BACKOFF_SECONDS = 60
GDRIVE_STALE_TOKEN_STATUSES = frozenset({400, 410})
# Drive's permanent refusal to export a native file above its export size limit (HTTP 403 `error.errors[].reason`).
GDRIVE_EXPORT_TOO_LARGE_REASON = "exportSizeLimitExceeded"
# Operator-visible export omissions: private state, one entry per file, holding no document content.
GDRIVE_OMISSIONS_FILENAME = "gdrive-export-omissions.json"
GDRIVE_OMISSIONS_SCHEMA = "collector.gdrive-export-omissions/v1"
# Rebuildable per-root observation state for collection (never part of receipts).
GDRIVE_OBSERVED_FILENAME = "gdrive-observed.json"
GDRIVE_OBSERVED_SCHEMA = "collector.gdrive-observed/v1"
GDRIVE_COLLECTION_USER = "user"
GDRIVE_COLLECTION_DRIVE = "drive"

# ServiceNow Table API (read-only GET; keyset pagination; fail-closed table allowlist).
SERVICENOW_CONNECTOR = "servicenow"
SERVICENOW_TICKET_TABLES = ("incident", "problem", "change_request")
SERVICENOW_CMDB_TABLES = ("cmdb_ci", "cmdb_rel_ci")
SERVICENOW_TABLES = (*SERVICENOW_TICKET_TABLES, "kb_knowledge", *SERVICENOW_CMDB_TABLES)
# Child tables are read per ticket (their ACLs are independent of the parent); they are never collected on their own.
SERVICENOW_CHILD_TABLES = ("sys_journal_field", "sysapproval_approver", "sys_attachment")
SERVICENOW_ATTACHMENT_API_PATH = "/api/now/attachment"
SERVICENOW_MAX_ATTACHMENT_BYTES = 100 * 1024 * 1024
SERVICENOW_MAX_CMDB_CLASSES = 50
SERVICENOW_OBSERVED_FILENAME = "servicenow-observed.json"
SERVICENOW_OBSERVED_SCHEMA = "collector.servicenow-observed/v1"
SERVICENOW_TABLE_RE = re.compile(r"^[a-z][a-z0-9_]{0,79}$")
SERVICENOW_SYS_ID_RE = re.compile(r"^[0-9a-f]{32}$")
SERVICENOW_API_PATH = "/api/now/table"
SERVICENOW_DEFAULT_PAGE_SIZE = 100
SERVICENOW_MIN_PAGE_SIZE = 10
SERVICENOW_MAX_RETRIES = 5
SERVICENOW_PUBLISHED_STATE = "published"
SERVICENOW_MAX_QUERY_LENGTH = 2000
SERVICENOW_MAX_BACKOFF_SECONDS = 60

# Generic publisher for any docbank vault over its public HTTP API (docs/docbank-publish.md).
DOCBANK_DEPRECATION = "deprecated; will be removed in the next major release"
DOCBANK_STATE_SCHEMA = "collector.docbank-publish/v1"
DOCBANK_STATE_DIRNAME = "docbank-publish"
DOCBANK_SOURCE_KIND = RECEIPT_SCHEMA
DOCBANK_DEFAULT_PARENT_PATH = "/"
DOCBANK_PRIMARY_MODES = ("prose", "original")
DOCBANK_DEFAULT_PRIMARY_MODE = "prose"
# History replay (docs/docbank-history.md): `latest` publishes the newest event per item in the window; `all` replays
# every eligible revision in change-feed order.
DOCBANK_HISTORY_MODES = ("latest", "all")
DOCBANK_DEFAULT_HISTORY_MODE = "latest"
# Durable policy holds (docs/docbank-policy-holds.md): `refuse` stops a window that has a prohibited receipt; `hold`
# withholds those items, persists a minimal per-consumer record, and publishes the rest.
DOCBANK_HOLDS_SCHEMA = "collector.docbank-holds/v1"
DOCBANK_HOLDS_DIRNAME = "docbank-holds"
DOCBANK_POLICY_MODES = ("refuse", "hold")
DOCBANK_DEFAULT_POLICY_MODE = "refuse"
DOCBANK_HOLD_REASONS = frozenset(
    f"{owner}-{field}" for owner in ("profile", "target") for field in ("source-scope", "cui", "markings")
)
# Adoption of a legacy publisher's checkpoint (docs/docbank-legacy-adoption.md). The legacy checkpoint is a read-only
# SQLite file with one `published` row per file the old publisher placed in the vault.
DOCBANK_LEGACY_TABLE = "published"
DOCBANK_LEGACY_COLUMNS = ("target_uid", "receipt_id", "origin", "sha256", "node_id", "version_id", "fact_id")
DOCBANK_LEGACY_SCHEMA = "collector.docbank-legacy/v1"
DOCBANK_LEGACY_DIRNAME = "docbank-legacy"
DOCBANK_API_PREFIX = "/api/v1"
DOCBANK_PROVENANCE_HEADER = "X-Docbank-Provenance"
DOCBANK_BLOB_HASH_HEADER = "X-Docbank-Blob-Hash"
DOCBANK_BLOB_SIZE_HEADER = "X-Docbank-Blob-Size"
DOCBANK_API_KEY_HEADER = "X-Api-Key"
DOCBANK_MAX_PROVENANCE_BYTES = 8 << 10
DOCBANK_REQUEST_TIMEOUT_SECONDS = 60
DOCBANK_LOOKUP_PAGE_SIZE = 1000
DOCBANK_STATE_CHECKPOINT_WRITES = 25
DOCBANK_PARENT_PATH_RE = re.compile(r"^/(?:[^/\x00]+(?:/[^/\x00]+)*)?$")
ENV_DOCBANK_URL = ("COLLECTOR_DOCBANK_URL",)
ENV_DOCBANK_API_KEY_FILE = ("COLLECTOR_DOCBANK_API_KEY_FILE",)

PROFILES_LOCAL_RELATIVE = "config/profiles.local.json"
# Optional per-instance override; the packaged template below is the fallback shipped in the wheel.
PROFILES_EXAMPLE_RELATIVE = "config/profiles.example.json"
PROFILES_TEMPLATE_RESOURCE = "data/profiles.example.json"
# Gitignored by the existing `config/*.local.json` rule; one registry per profile.
# Published self-description inside the bucket (read by parents; never carries credentials or bytes).
PUBLISHED_MANIFEST_RELATIVE = "index/manifest.json"
PEERS_LOCAL_TEMPLATE = "config/peers.{profile}.local.json"

# Federation: connector label for receipts recorded from another collector instance.
FEDERATION_CONNECTOR = "collector"
PEER_MODES = frozenset({"reference", "mirror"})
DEFAULT_FEDERATION_MAX_DEPTH = 8
MAX_FEDERATION_DEPTH_LIMIT = 32
FEDERATION_CURSOR_SCOPE_PREFIX = "peer:"

DIFF_CLASSIFICATIONS = frozenset({"initial", "identical", "trivial", "material"})
MATERIAL_CLASSIFICATIONS = frozenset({"initial", "material"})

# Environment variable names (centralized here; modules never hard-code env names).
ENV_CONFIG_DIR = "COLLECTOR_CONFIG_DIR"
ENV_LEGACY_CONFIG_DIRS = "COLLECTOR_LEGACY_CONFIG_DIRS"
ENV_DEFAULT_BUCKET = "COLLECTOR_BUCKET_DIR"
ENV_INSTANCE_ROOT = "COLLECTOR_INSTANCE_ROOT"
ENV_PROFILE = "COLLECTOR_PROFILE"
ENV_PROFILES_CONFIG = "COLLECTOR_PROFILES_CONFIG"

# Container runtime contract (see collector.container and docs/design/architecture.md).
ENV_PROFILES_SOURCE = "COLLECTOR_PROFILES_SOURCE"
ENV_PROFILES_JSON = "COLLECTOR_PROFILES_JSON"
ENV_HANDOFF_ROOT = "COLLECTOR_HANDOFF_ROOT"
ENV_SYNC_INTERVAL = "COLLECTOR_SYNC_INTERVAL_SECONDS"
ENV_SYNC_MAX_ITERATIONS = "COLLECTOR_SYNC_MAX_ITERATIONS"
DEFAULT_INSTANCE_ROOT = "/var/lib/collector"
DEFAULT_HANDOFF_ROOT = "/mnt/intake-handoff"
DEFAULT_PROFILES_SOURCE = "/etc/collector/profiles.json"
DEFAULT_SECRETS_DIR = "/run/secrets/collector"
DEFAULT_SYNC_INTERVAL_SECONDS = 3600

ENV_MAIL_WEBAPP_URL = ("COLLECTOR_MAIL_WEBAPP_URL", "MAIL_WEBAPP_URL")
ENV_MAIL_BEARER_TOKEN = ("COLLECTOR_MAIL_BEARER_TOKEN",)
ENV_MAIL_RCLONE_REMOTE = ("COLLECTOR_MAIL_RCLONE_REMOTE", "MAIL_RCLONE_REMOTE")

ENV_ATLASSIAN_BASE = ("COLLECTOR_ATLASSIAN_BASE", "JIRA_BASE")
ENV_CONFLUENCE_BASE = ("COLLECTOR_CONFLUENCE_BASE", "CONFLUENCE_BASE")
ENV_ATLASSIAN_EMAIL = ("COLLECTOR_ATLASSIAN_EMAIL", "JIRA_EMAIL")
ENV_ATLASSIAN_TOKEN = ("COLLECTOR_ATLASSIAN_TOKEN", "JIRA_TOKEN")

ENV_SERVICENOW_BASE = ("COLLECTOR_SERVICENOW_BASE",)
ENV_SERVICENOW_USER = ("COLLECTOR_SERVICENOW_USER",)
ENV_SERVICENOW_PASSWORD = ("COLLECTOR_SERVICENOW_PASSWORD",)
ENV_SERVICENOW_BEARER_TOKEN = ("COLLECTOR_SERVICENOW_BEARER_TOKEN",)

ENV_GDRIVE_BEARER_TOKEN = ("COLLECTOR_GDRIVE_BEARER_TOKEN",)
ENV_GDRIVE_RCLONE_REMOTE = ("COLLECTOR_GDRIVE_RCLONE_REMOTE",)

ENV_GOOGLE_OAUTH_CREDENTIALS = ("COLLECTOR_GOOGLE_OAUTH_CREDENTIALS",)
ENV_GOOGLE_OAUTH_TOKEN = ("COLLECTOR_GOOGLE_OAUTH_TOKEN",)

MAIL_ENV_FILENAMES = ("mail.env",)
GDRIVE_ENV_FILENAMES = ("gdrive.env",)
SERVICENOW_ENV_FILENAMES = ("servicenow.env",)
ATLASSIAN_ENV_FILENAMES = ("atlassian.env", "jira.env")

# collector.receipt/v1 enum policy: values are only ever added (never renamed, removed, or repurposed).
# Readers fail closed on values outside their own set, so upgrade readers before ingesting new connectors.
# Keep these sets identical to the enums in schemas/collector-receipt-v1.schema.json (enforced by tests).
CONNECTORS = frozenset(
    {
        DROPBOX_CONNECTOR,
        GMAIL_CONNECTOR,
        EML_CONNECTOR,
        JIRA_CONNECTOR,
        CONFLUENCE_CONNECTOR,
        GDRIVE_CONNECTOR,
        GCHAT_CONNECTOR,
        SERVICENOW_CONNECTOR,
        FEDERATION_CONNECTOR,
    }
)
ORIGIN_KINDS = frozenset({"declared-remote", "local-path", "operator-supplied"})
# Connectors whose canonical JSON artifact is structured evidence, never prose for .librarian-drop or cohort inboxes.
STRUCTURED_RECORD_CONNECTORS = frozenset({"servicenow"})
RENDITION_ROLES = frozenset({"markdown", "storage-xhtml", "normalized-ticket", "plain-text", "structured-record"})
SOURCE_SCOPES = frozenset({"restricted", "internal", "public"})
SOURCE_SCOPE_RANK: dict[str, int] = {"public": 0, "internal": 1, "restricted": 2}
SCAN_COMPLETENESS = frozenset({"complete", "partial"})
CONSUMER_KINDS = frozenset({"librarian-drop", "cohort-inbox"})

SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
RECEIPT_ID_RE = re.compile(r"^rcpt-[0-9a-f]{24}$")
COLLECTOR_ID_RE = re.compile(r"^coll-[0-9a-f]{24}$")
UTC_ISO_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$")
SAFE_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,199}$")
PROFILE_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")
JIRA_PROJECT_KEY_RE = re.compile(r"^[A-Z][A-Z0-9_]*$")
CONFLUENCE_SPACE_KEY_RE = re.compile(r"^[A-Za-z0-9_~-]+$")
JIRA_KEY_RE = re.compile(r"^[A-Z][A-Z0-9_]+-[0-9]+$")

# Local dropbox ignore patterns (OS/browser sidecars, incomplete transfers, Librarian markers).
IGNORED_EXACT_NAMES = frozenset(
    {
        ".DS_Store",
        "Thumbs.db",
        "desktop.ini",
        ".librarian-drop",
        "submission.json",
        BUCKET_MANIFEST,
    }
)
IGNORED_SUFFIXES = (
    ":Zone.Identifier",
    ".submission.json",
    ".part",
    ".tmp",
    ".crdownload",
    ".swp",
)

# Librarian v1 drop format mapping (mirrors the_librarian tools.intake.upload FORMATS).
LIBRARIAN_DROP_MARKER = ".librarian-drop"
LIBRARIAN_DESCRIPTOR_SUFFIX = ".submission.json"
LIBRARIAN_EXTENSION_FORMATS: dict[str, str] = {
    ".pdf": "pdf",
    ".png": "image",
    ".jpg": "image",
    ".jpeg": "image",
    ".odt": "odt",
    ".doc": "doc",
    ".docx": "docx",
    ".xls": "xls",
    ".xlsx": "xlsx",
    ".ppt": "ppt",
    ".pptx": "pptx",
    ".rtf": "rtf",
    ".vsd": "vsd",
    ".vsdx": "vsdx",
    ".eml": "mhtml",
    ".mht": "mhtml",
    ".mhtml": "mhtml",
    ".txt": "text",
    ".md": "text",
    ".markdown": "text",
    ".json": "text",
    ".csv": "text",
    ".tsv": "text",
    ".xml": "text",
    ".html": "text",
    ".htm": "text",
    ".xhtml": "text",
    ".yaml": "text",
    ".yml": "text",
    ".log": "text",
}
