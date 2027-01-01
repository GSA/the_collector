"""`collector export docbank` against a synthetic in-process vault (runs in every CI job)."""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import tempfile
import unittest
from pathlib import Path

from docbank_fake_backend import FakeVaultBackend
from docbank_scenarios import CONSUMER, INTERNAL, PARENT, DocbankScenarios
from fake_docbank import FakeDocbank

from collector.bucket import CollectorBucket
from collector.changes import load_consumer_state
from collector.cli import run
from collector.config import ConfigError, load_docbank_api_key
from collector.docbank_client import DocbankClient, DocbankError
from collector.docbank_publish import PublishError, plan_files
from collector.export import export_librarian_drop


class FakeVaultPublishTests(FakeVaultBackend, DocbankScenarios, unittest.TestCase):
    def test_existing_node_with_identical_bytes_and_foreign_provenance_binds_our_fact(self) -> None:
        stored = self.doc("SYN-1", "1", b"body\n")
        spec = plan_files(stored.receipt, PARENT)[0]
        parent, name = spec.path.rsplit("/", 1)
        pre = self.client()
        pre.ensure_dir(parent)
        pre.upload(
            parent,
            name,
            b"body\n",
            stored.receipt["artifact"]["sha256"],
            "text/markdown",
            {"source_kind": "other.app/v1", "source_description": "x-1", "original_path": "origin://other/x-1"},
        )
        result = self.publish()
        self.assertEqual((result["created"], result["blocked"]), (1, []))
        facts = self.facts(stored)
        self.assertEqual(len(facts), 1)
        self.assertEqual(facts[0]["node_id"], pre.node_at(spec.path).id)

    def test_consumer_that_tracks_librarian_drop_items_is_refused(self) -> None:
        self.doc("SYN-1", "1", b"body\n", filename="SYN-1.md")
        export_librarian_drop(self.bucket, self.root / "drop", consumer=CONSUMER)
        self.assertTrue(load_consumer_state(self.bucket, CONSUMER)["items"])
        client = self.client()
        with self.assertRaisesRegex(PublishError, "dedicated --consumer"):
            self.publish(client)
        self.assertEqual(client.writes, [])

    def test_publish_state_is_private(self) -> None:
        self.doc("SYN-1", "1", b"body\n")
        self.publish()
        path = self.bucket.root / "state" / "docbank-publish" / f"{CONSUMER}.json"
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.assertEqual(path.parent.stat().st_mode & 0o777, 0o700)

    def test_unobserved_upstream_items_leave_the_vault_untouched(self) -> None:
        self.doc("SYN-1", "1", b"body\n")
        self.publish()
        client = self.client()
        self.publish(client, from_seq=1, to_seq=1)
        self.assertEqual(client.writes, [])  # no change event exists for an unobserved item, so nothing is trashed


class DocbankCliTests(unittest.TestCase):
    def setUp(self) -> None:
        self.vault = FakeDocbank().start()
        self.addCleanup(self.vault.stop)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        cfg = self.root / "config" / "profiles.local.json"
        cfg.parent.mkdir()
        spec = {
            "audience": "alpha-audience",
            "handling": {"source_scope": "internal", "cui": False, "markings": []},
            "bucket": ".local/bucket/alpha",
            "state_dir": ".local/state/alpha",
            "outbox_dir": ".local/outbox/alpha",
            "dropbox": {"paths": ["drops/alpha"], "system": "alpha-dropbox"},
        }
        cfg.write_text(json.dumps({"schema": "collector.profiles/v1", "profiles": {"alpha": spec}}))
        cfg.chmod(0o600)
        self.key_file = self.root / "docbank.key"
        self.key_file.write_text(self.vault.api_key + "\n")
        self.key_file.chmod(0o600)
        bucket = CollectorBucket(self.root / ".local" / "bucket" / "alpha")
        bucket.record(
            connector="human-dropbox",
            origin_kind="local-path",
            system="alpha-dropbox",
            instance=None,
            upstream_id="notes/a.md",
            upstream_version=None,
            locator="notes/a.md",
            artifact_bytes=b"synthetic note\n",
            artifact_filename="a.md",
            handling=INTERNAL,
        )

    def _run(self, *extra: str) -> tuple[int, str]:
        argv = [
            "export", "docbank", "--root", str(self.root), "--profile", "alpha", "--consumer", "vault-a",
            "--url", self.vault.url, "--api-key-file", str(self.key_file), "--parent-path", "/intake",
            "--target-source-scope", "internal", *extra,
        ]  # fmt: skip
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
            return run(argv), out.getvalue()

    def test_cli_publishes_then_a_rerun_writes_nothing(self) -> None:
        code, out = self._run()
        self.assertEqual(code, 0)
        first = json.loads(out)
        self.assertEqual((first["created"], first["acked_seq"]), (1, 1))
        writes = len(self.vault.writes())
        code, out = self._run()
        self.assertEqual(code, 0)
        self.assertFalse(json.loads(out)["published"])
        self.assertEqual(len(self.vault.writes()), writes)

    def test_cli_dry_run_writes_nothing(self) -> None:
        code, out = self._run("--dry-run")
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out)["actions"][0]["action"], "create")
        self.assertEqual(self.vault.writes(), [])

    def test_cli_exits_one_and_withholds_the_ack_when_a_file_is_blocked(self) -> None:
        pre = DocbankClient(self.vault.url, self.vault.api_key)

        other = b"someone else's file\n"
        receipt = CollectorBucket(self.root / ".local" / "bucket" / "alpha").iter_receipts()[0]
        spec = plan_files(receipt, "/intake")[0]
        parent, name = spec.path.rsplit("/", 1)
        pre.ensure_dir(parent)
        pre.upload(
            parent,
            name,
            other,
            hashlib.sha256(other).hexdigest(),
            "text/markdown",
            {"source_kind": "other.app/v1", "source_description": "x", "original_path": "origin://o"},
        )
        code, out = self._run()
        self.assertEqual(code, 1)
        report = json.loads(out)
        self.assertEqual(len(report["blocked"]), 1)
        self.assertNotIn("acked_seq", report)

    def test_cli_warns_on_stderr_that_the_command_is_deprecated_and_keeps_stdout_json(self) -> None:
        err = io.StringIO()
        with contextlib.redirect_stdout(io.StringIO()) as out, contextlib.redirect_stderr(err):
            code = run([
                "export", "docbank", "--root", str(self.root), "--profile", "alpha", "--consumer", "vault-a",
                "--url", self.vault.url, "--api-key-file", str(self.key_file), "--target-source-scope", "internal",
                "--dry-run",
            ])  # fmt: skip
        self.assertEqual(code, 0)
        self.assertIn("deprecated", err.getvalue())
        json.loads(out.getvalue())

    def test_cli_requires_a_declared_target_floor(self) -> None:
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            run(["export", "docbank", "--root", str(self.root), "--profile", "alpha", "--consumer", "v", "--url", "x"])

    def test_api_key_file_must_be_private_and_hold_one_key(self) -> None:
        self.key_file.chmod(0o644)
        with self.assertRaisesRegex(ConfigError, "0600"):
            load_docbank_api_key(self.key_file)
        self.key_file.chmod(0o600)
        self.key_file.write_text("DOCBANK_API_KEY='abc123'\n")
        self.assertEqual(load_docbank_api_key(self.key_file), "abc123")
        self.key_file.write_text("one\ntwo\n")
        with self.assertRaisesRegex(ConfigError, "exactly one"):
            load_docbank_api_key(self.key_file)

    def test_client_refuses_plain_http_off_loopback_and_url_paths(self) -> None:
        for bad in ("http://vault.example.test", "ftp://127.0.0.1", "https://vault.example.test/api", "127.0.0.1:1"):
            with self.assertRaises(DocbankError, msg=bad):
                DocbankClient(bad, "key")
        DocbankClient("https://vault.example.test", "key")
        DocbankClient("http://127.0.0.1:7777", "key")


if __name__ == "__main__":
    unittest.main()
