"""`collector inventory` CLI: scan, list, get, search, profile scope, CUI audience, credentials, exit codes."""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import unittest
import unittest.mock
from pathlib import Path
from typing import Any

from fake_drive import FOLDER, FakeDrive, meta

from collector.bucket import CollectorBucket
from collector.cli import run
from collector.config import ConfigError
from collector.connectors.gdrive import DriveClient
from collector.cursors import CursorStore, build_scope_key
from collector.inventory_scan import GDRIVE_INSTANCE

PROFILE = {
    "audience": "synthetic-audience",
    "handling": {"source_scope": "internal", "cui": False, "markings": []},
    "bucket": ".local/bucket/alpha",
    "state_dir": ".local/state/alpha",
    "outbox_dir": ".local/outbox/alpha",
    "gdrive": {"collections": ["my-drive"], "allow_drives": ["drive-aaaa1"]},
}


class InventoryCliTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.bucket = str(self.root / "bucket")
        self.api = FakeDrive()
        self.api.files["rootid"] = meta("rootid", "My Drive", mimeType=FOLDER)
        self.api.put(meta("fold-1", "Reports", mimeType=FOLDER, parents=["rootid"]))
        self.api.put(meta("file-1", "budget.pdf", parents=["fold-1"], size="5"))
        self.api.put(meta("file-2", "secret.pdf", parents=["fold-1"]))
        self.api.drives = {"drive-aaaa1": "Team Drive"}
        client = DriveClient(
            token_provider=lambda: "synthetic-token",
            api_base="https://drive.example.test/drive/v3",
            opener=self.api.opener,
        )
        patcher = unittest.mock.patch("collector.cli._build_gdrive_client", return_value=client)
        self.builder = patcher.start()
        self.addCleanup(patcher.stop)

    def call(self, argv: list[str], *, expect: int = 0) -> str:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = run(argv)
        self.assertEqual(rc, expect, err.getvalue())
        return out.getvalue()

    def js(self, argv: list[str]) -> Any:
        return json.loads(self.call(argv))

    def scan(self, *extra: str) -> Any:
        return self.js(
            ["inventory", "scan", "--bucket", self.bucket, "--platform", "gdrive", "--collection", "my-drive", *extra]
        )

    def test_scan_then_list_get_search_json(self) -> None:
        report = self.scan()
        self.assertEqual(report["scans"][0]["scan_completeness"], "complete")
        listing = self.js(["inventory", "list", "--bucket", self.bucket, "--json"])
        self.assertEqual({i["item_id"] for i in listing["items"]}, {"fold-1", "file-1", "file-2"})
        one = self.js(["inventory", "get", "gdrive", "file-1", "--bucket", self.bucket])
        self.assertEqual((one["name"], one["path"]), ("budget.pdf", "Reports"))
        found = self.js(["inventory", "search", "budget", "--bucket", self.bucket, "--json"])
        self.assertEqual([i["item_id"] for i in found["items"]], ["file-1"])
        text = self.call(["inventory", "list", "--bucket", self.bucket, "--mime", "application/pdf"])
        self.assertIn("gdrive:file-1\tbudget.pdf\tReports\tapplication/pdf\t5", text)
        self.assertIn("total=2", text)

    def test_get_missing_item_fails(self) -> None:
        self.scan()
        self.call(["inventory", "get", "gdrive", "nope", "--bucket", self.bucket], expect=1)

    def test_list_before_any_scan_explains_next_step(self) -> None:
        self.call(["inventory", "list", "--bucket", self.bucket], expect=1)

    def test_cui_scan_hides_items_unless_include_cui(self) -> None:
        self.scan("--cui", "--marking", "CUI//SP-PRVCY")
        hidden = self.js(["inventory", "list", "--bucket", self.bucket, "--json"])
        self.assertEqual(hidden["total"], 0)
        self.call(["inventory", "get", "gdrive", "file-1", "--bucket", self.bucket], expect=1)
        shown = self.js(["inventory", "list", "--bucket", self.bucket, "--json", "--include-cui"])
        self.assertEqual(shown["total"], 3)
        self.assertEqual(shown["items"][0]["handling"]["markings"], ["CUI//SP-PRVCY"])

    def test_receipt_join_and_collected_filter(self) -> None:
        self.scan()
        self.call(["bucket", "init", "--bucket", self.bucket])
        from collector.bucket import CollectorBucket

        stored = CollectorBucket(self.bucket).record(
            connector="gdrive",
            origin_kind="declared-remote",
            system="gdrive",
            instance="https://drive.google.com",
            upstream_id="file-1",
            upstream_version="rev:r1",
            locator="https://drive.example.test/file/file-1",
            artifact_bytes=b"hello\n",
            artifact_filename="budget.txt",
            artifact_mime="text/plain",
            handling={"cui": False, "markings": [], "detected_banner": None, "source_scope": "internal"},
        )
        got = self.js(["inventory", "list", "--bucket", self.bucket, "--collected", "--json"])
        self.assertEqual(
            [(i["item_id"], i["collected"]) for i in got["items"]], [("file-1", stored.receipt["receipt_id"])]
        )

    def test_profile_scan_uses_profile_scope_and_enforces_drive_allowlist(self) -> None:
        cfg = self.root / "config" / "profiles.local.json"
        cfg.parent.mkdir(parents=True)
        cfg.write_text(json.dumps({"schema": "collector.profiles/v1", "profiles": {"alpha": PROFILE}}))
        cfg.chmod(0o600)
        base = ["--root", str(self.root), "--profile", "alpha"]
        report = self.js([*base, "inventory", "scan", "--platform", "gdrive"])
        self.assertEqual({s["collection"] for s in report["scans"]}, {"my-drive", "shared-drive"})
        listing = self.js([*base, "inventory", "list", "--json"])
        self.assertTrue(listing["total"] >= 3)
        self.assertEqual({i["profile"] for i in listing["items"]}, {"alpha"})
        self.assertEqual({i["handling"]["source_scope"] for i in listing["items"]}, {"internal"})
        self.call([*base, "inventory", "scan", "--platform", "gdrive", "--drive-id", "drive-bbbb2"], expect=1)

    def test_profile_gdrive_section_fails_closed_on_bad_values(self) -> None:
        from collector.config import ConfigError
        from collector.instance import validate_profiles_payload

        def load(gdrive: object) -> None:
            validate_profiles_payload(
                {"schema": "collector.profiles/v1", "profiles": {"alpha": {**PROFILE, "gdrive": gdrive}}},
                instance_root=self.root,
                enforce_private=False,
            )

        for bad in ({"collections": ["everything"]}, {"allow_drives": ["bad id!"]}, {"collections": ["shared-drive"]}):
            with self.subTest(bad=bad), self.assertRaises(ConfigError):
                load(bad)
        load({"collections": ["my-drive"]})

    def test_failed_scan_exits_nonzero_but_reports(self) -> None:
        self.api.fail_list_after = 0
        out = self.call(
            ["inventory", "scan", "--bucket", self.bucket, "--platform", "gdrive", "--collection", "my-drive"], expect=1
        )
        self.assertEqual(json.loads(out)["scans"][0]["scan_completeness"], "partial")

    def _client_with_token(self, provider: Any) -> DriveClient:
        return DriveClient(
            token_provider=provider, api_base="https://drive.example.test/drive/v3", opener=self.api.opener
        )

    def test_token_failure_is_reported_in_json_not_aborted(self) -> None:
        def failing() -> str:
            raise ConfigError("Google OAuth token refresh failed. Run: rclone config reconnect synth:")

        self.builder.return_value = self._client_with_token(failing)
        out = self.call(
            ["inventory", "scan", "--bucket", self.bucket, "--platform", "gdrive", "--collection", "my-drive"], expect=1
        )
        report = json.loads(out)
        self.assertNotEqual(report["scans"][0]["scan_completeness"], "complete")
        self.assertTrue(any("token refresh failed" in e for e in report["scans"][0]["errors"]))

    def test_rclone_timeout_is_reported_in_json(self) -> None:
        import subprocess

        from collector.config import resolve_rclone_bearer_token

        def timing_out(cmd: list[str]) -> Any:
            raise subprocess.TimeoutExpired(cmd, 60)

        self.builder.return_value = self._client_with_token(
            lambda: resolve_rclone_bearer_token("synth", runner=timing_out)
        )
        out = self.call(
            ["inventory", "scan", "--bucket", self.bucket, "--platform", "gdrive", "--collection", "my-drive"], expect=1
        )
        report = json.loads(out)
        self.assertTrue(any("could not run" in e for e in report["scans"][0]["errors"]))

    def test_missing_token_source_is_reported_in_json(self) -> None:
        self.builder.side_effect = ConfigError("No Google Drive read-only token source configured.")
        out = self.call(
            ["inventory", "scan", "--bucket", self.bucket, "--platform", "gdrive", "--collection", "my-drive"], expect=1
        )
        report = json.loads(out)
        self.assertEqual(report["scans"], [])
        self.assertEqual(len(report["errors"]), 1)
        self.assertIn("gdrive: No Google Drive read-only token source", report["errors"][0])

    def test_mid_run_token_failure_does_not_advance_cursor(self) -> None:
        self.scan()
        store = CursorStore(CollectorBucket(self.bucket))
        before = store.get_cursor("inventory:gdrive", self._cursor_key(), profile="default")
        self.assertIsNotNone(before)
        calls = {"n": 0}

        def flaky() -> str:
            calls["n"] += 1
            if calls["n"] > 1:
                raise ConfigError("Google OAuth token refresh failed.")
            return "synthetic-token"

        self.builder.return_value = self._client_with_token(flaky)
        self.api.put(meta("file-3", "new.pdf", parents=["fold-1"]))
        out = self.call(
            ["inventory", "scan", "--bucket", self.bucket, "--platform", "gdrive", "--collection", "my-drive"], expect=1
        )
        self.assertNotEqual(json.loads(out)["scans"][0]["scan_completeness"], "complete")
        after = store.get_cursor("inventory:gdrive", self._cursor_key(), profile="default")
        self.assertEqual(after.page_token, before.page_token)

    @staticmethod
    def _cursor_key() -> str:
        return build_scope_key("gdrive", instance=GDRIVE_INSTANCE, drive_scope="gdrive:my-drive")

    def test_no_collection_is_an_error(self) -> None:
        self.call(["inventory", "scan", "--bucket", self.bucket, "--platform", "gdrive"], expect=1)


class InventoryCredentialTests(unittest.TestCase):
    def test_token_resolves_from_private_env_file_never_arguments(self) -> None:
        from collector.config import ConfigError, load_gdrive_config

        with tempfile.TemporaryDirectory() as tmp:
            cfg = Path(tmp) / "gdrive.env"
            cfg.write_text("COLLECTOR_GDRIVE_RCLONE_REMOTE=synthetic-remote\n")
            cfg.chmod(0o644)
            with self.assertRaises(ConfigError):
                load_gdrive_config(config_file=cfg, environ={})
            cfg.chmod(0o600)
            self.assertEqual(load_gdrive_config(config_file=cfg, environ={})["rclone_remote"], "synthetic-remote")
        parser_args = __import__("collector.cli", fromlist=["build_parser"]).build_parser().format_help()
        self.assertNotIn("--token", parser_args)


if __name__ == "__main__":
    unittest.main()
