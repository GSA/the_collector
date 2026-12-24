"""Outcome tests for the 1.0 machine contracts listed in docs/versioning-and-compatibility.md.

Other stable contracts are proven where they live: receipt, diff, batch and manifest schemas
(test_bucket_and_export, test_diff, test_evidence_batch, test_federation), exit codes
(test_cli, test_gdrive_collect, test_container, test_docbank_publish), exports (test_bucket_and_export,
test_evidence_batch, docbank_*_scenarios) and cursors (test_cursors). This file pins what had no test:
identity derivation, bucket layout, change-feed and consumer-cursor shapes, version consistency and
fail-closed verification.
"""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import re
import stat
import tempfile
import tomllib
import unittest
from pathlib import Path

from collector.bucket import CollectorBucket, RenditionInput, compute_upstream_key
from collector.cli import build_parser, run
from collector.constants import APP_VERSION

REPO = Path(__file__).resolve().parent.parent
INTERNAL = {"cui": False, "markings": [], "detected_banner": None, "source_scope": "internal"}


def _cli(argv: list[str]) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = run(argv)
    return rc, out.getvalue(), err.getvalue()


class VersionConsistencyTests(unittest.TestCase):
    def test_package_version_cli_version_and_changelog_agree(self) -> None:
        pyproject = tomllib.loads((REPO / "pyproject.toml").read_text(encoding="utf-8"))
        self.assertEqual(pyproject["project"]["version"], APP_VERSION)

        out = io.StringIO()
        with contextlib.redirect_stdout(out), self.assertRaises(SystemExit) as raised:
            build_parser().parse_args(["--version"])
        self.assertEqual(raised.exception.code, 0)
        self.assertEqual(out.getvalue().strip(), f"collector {APP_VERSION}")

        changelog = (REPO / "CHANGELOG.md").read_text(encoding="utf-8")
        self.assertRegex(changelog, rf"(?m)^## \[{re.escape(APP_VERSION)}\]")


class IdentityDerivationTests(unittest.TestCase):
    """receipt_id and the upstream key are how consumers de-duplicate; changing them re-ingests everything."""

    def test_receipt_id_and_upstream_key_are_pinned(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            bucket = CollectorBucket(Path(tmp) / "bucket")
            local = bucket.record(
                connector="human-dropbox",
                origin_kind="local-path",
                system="human-dropbox",
                instance=None,
                upstream_id="notes/a.md",
                upstream_version=None,
                locator="notes/a.md",
                artifact_bytes=b"# a\n",
                artifact_filename="a.md",
                handling=INTERNAL,
                observed_at="2026-12-09T12:00:00Z",
            )
            self.assertEqual(local.receipt["receipt_id"], "rcpt-4147df825d269b60f8af29e2")
            self.assertEqual(compute_upstream_key(local.receipt["origin"]), "9e54fe070477c606a59c48c6")

            remote = bucket.record(
                connector="jira",
                origin_kind="declared-remote",
                system="jira",
                instance="https://example.atlassian.net",
                upstream_id="PROJ-1",
                upstream_version="2026-12-09T12:00:00.000+0000",
                locator="https://example.atlassian.net/browse/PROJ-1",
                artifact_bytes=b'{"key":"PROJ-1"}\n',
                artifact_filename="PROJ-1.json",
                artifact_mime="application/json",
                renditions=[
                    RenditionInput(role="markdown", data=b"# PROJ-1\n", filename="PROJ-1.md", mime="text/markdown")
                ],
                handling=INTERNAL,
                observed_at="2026-12-09T12:00:00Z",
            )
            self.assertEqual(remote.receipt["receipt_id"], "rcpt-65ecaf137fc1554260303ba8")
            self.assertEqual(compute_upstream_key(remote.receipt["origin"]), "d3bdf80f4040dcdcdee854f2")


class BucketLayoutAndFeedTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        root = Path(self._tmp.name)
        self.bucket_dir = root / "bucket"
        inbox = root / "inbox"
        inbox.mkdir()
        self.payload = b"# Guide\n"
        (inbox / "guide.md").write_bytes(self.payload)
        self.assertEqual(_cli(["dropbox", "scan", str(inbox), "--bucket", str(self.bucket_dir)])[0], 0)
        self.assertEqual(
            _cli(["changes", "ack", "--bucket", str(self.bucket_dir), "--consumer", "c1", "--seq", "1"])[0], 0
        )

    def test_layout_is_private_and_matches_the_documented_tree(self) -> None:
        digest = hashlib.sha256(self.payload).hexdigest()
        files = {p.relative_to(self.bucket_dir).as_posix() for p in self.bucket_dir.rglob("*") if p.is_file()}
        feed = json.loads((self.bucket_dir / "index" / "changes.jsonl").read_text(encoding="utf-8"))
        files.discard("state/.bucket.lock")
        self.assertEqual(
            files,
            {
                "collector-bucket.json",
                f"blobs/sha256/{digest[:2]}/{digest}",
                f"receipts/{feed['receipt_id']}.json",
                f"index/by-upstream/{feed['upstream_key']}.json",
                "index/changes.jsonl",
                "state/consumers/c1.json",
            },
        )
        for path in self.bucket_dir.rglob("*"):
            mode = stat.S_IMODE(path.stat().st_mode)
            self.assertEqual(mode, 0o700 if path.is_dir() else 0o600, str(path))

        manifest = json.loads((self.bucket_dir / "collector-bucket.json").read_text(encoding="utf-8"))
        self.assertEqual(set(manifest), {"schema", "receipt_schema", "collector_id", "created_at"})
        self.assertEqual(
            (manifest["schema"], manifest["receipt_schema"]), ("collector.bucket/v1", "collector.receipt/v1")
        )

    def test_change_event_and_consumer_state_have_the_documented_shape(self) -> None:
        feed_line = (self.bucket_dir / "index" / "changes.jsonl").read_text(encoding="utf-8")
        event = json.loads(feed_line)
        self.assertEqual(
            set(event),
            {
                "schema",
                "seq",
                "observed_at",
                "upstream_key",
                "origin",
                "previous_receipt_id",
                "receipt_id",
                "upstream_version",
                "classification",
                "changed_fields",
                "changed_sections",
            },
        )
        self.assertEqual(event["schema"], "collector.change/v1")
        self.assertEqual(set(event["origin"]), {"connector", "kind", "system", "instance", "upstream_id", "locator"})

        rc, out, _ = _cli(["changes", "list", "--bucket", str(self.bucket_dir), "--json"])
        self.assertEqual(rc, 0)
        self.assertEqual(json.loads(out), [event])

        consumer = json.loads((self.bucket_dir / "state" / "consumers" / "c1.json").read_text(encoding="utf-8"))
        self.assertEqual(set(consumer), {"schema", "consumer", "acked_seq", "updated_at", "items"})
        self.assertEqual((consumer["schema"], consumer["acked_seq"]), ("collector.consumer/v1", 1))

    def test_verify_exits_nonzero_for_a_tampered_blob(self) -> None:
        rc, out, _ = _cli(["bucket", "verify", "--bucket", str(self.bucket_dir)])
        self.assertEqual((rc, json.loads(out)), (0, {"receipts_verified": 1, "blob_refs_verified": 1}))
        blob = next(p for p in (self.bucket_dir / "blobs").rglob("*") if p.is_file())
        blob.write_bytes(b"tampered")
        rc, _, err = _cli(["bucket", "verify", "--bucket", str(self.bucket_dir)])
        self.assertEqual(rc, 1)
        self.assertIn("collector error", err)

    def test_verify_refuses_a_path_that_is_not_a_bucket(self) -> None:
        """A mistyped bucket path must not read as a clean, empty bucket."""
        missing = self.bucket_dir.parent / "no-such-bucket"
        rc, out, err = _cli(["bucket", "verify", "--bucket", str(missing)])
        self.assertEqual(rc, 1, out)
        self.assertIn("collector error", err)
        self.assertFalse(missing.exists())


if __name__ == "__main__":
    unittest.main()
