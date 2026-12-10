"""The Collector: read-only external connectors and content-addressed provenance bucket."""

from collector.constants import (
    APP_VERSION,
    BUCKET_SCHEMA,
    CHANGE_SCHEMA,
    CONSUMER_SCHEMA,
    DIFF_SCHEMA,
    INSTANCE_SCHEMA,
    PROFILES_SCHEMA,
    RECEIPT_SCHEMA,
)

__all__ = [
    "APP_VERSION",
    "BUCKET_SCHEMA",
    "CHANGE_SCHEMA",
    "CONSUMER_SCHEMA",
    "DIFF_SCHEMA",
    "INSTANCE_SCHEMA",
    "PROFILES_SCHEMA",
    "RECEIPT_SCHEMA",
]
__version__ = APP_VERSION
