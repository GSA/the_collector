"""Shared lifecycle for derived, rebuildable SQLite caches (the lookup catalog and the inventory)."""

from __future__ import annotations

import contextlib
import os
import sqlite3
from collections.abc import Callable, Sequence
from pathlib import Path

from collector.bucket import BucketError


def open_readonly(path: Path, *, row_factory: bool = False) -> sqlite3.Connection:
    conn = sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True)
    if row_factory:
        conn.row_factory = sqlite3.Row
    return conn


def read_meta(conn: sqlite3.Connection) -> dict[str, str]:
    return dict(conn.execute("SELECT key, value FROM meta").fetchall())


def schema_usable(path: Path, schema: str, tables: Sequence[str]) -> bool:
    """True when `path` opens read-only, carries `schema` in its meta table, and every table is readable."""
    try:
        with contextlib.closing(open_readonly(path)) as conn:
            meta = read_meta(conn)
            for table in tables:
                conn.execute(f"SELECT 1 FROM {table} LIMIT 1").fetchall()  # noqa: S608 - fixed table names
    except sqlite3.Error:
        return False
    return meta.get("schema") == schema


def build_private_cache(
    target: Path,
    ddl: str,
    meta: Sequence[tuple[str, str]],
    *,
    label: str,
    populate: Callable[[sqlite3.Connection], None] | None = None,
) -> None:
    """Build a cache in a private (0600) temp file beside `target`, then swap it in atomically."""
    target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(target.parent, 0o700)
    tmp = target.with_name(f".{target.name}.tmp.{os.getpid()}")
    tmp.unlink(missing_ok=True)
    os.close(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600))
    try:
        with contextlib.closing(sqlite3.connect(tmp)) as conn:
            conn.executescript(ddl)
            with conn:
                if populate is not None:
                    populate(conn)
                conn.executemany("INSERT INTO meta (key, value) VALUES (?, ?)", list(meta))
        os.chmod(tmp, 0o600)
        if target.is_symlink():
            raise BucketError(f"Refusing to overwrite symlinked {label} path: {target}")
        os.replace(tmp, target)
    finally:
        tmp.unlink(missing_ok=True)
