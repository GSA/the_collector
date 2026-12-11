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

from collector.cli import run
from collector.connectors.gdrive import DriveClient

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


class InventoryMultiPlatformCliTests(unittest.TestCase):
    """One profile scan covers every configured platform, peers first, and reports per platform."""

    def setUp(self) -> None:
        from fake_services import FakeAtlassian, FakeGmail

        from collector.connectors.atlassian import AtlassianClient
        from collector.connectors.email import GmailWebAppClient

        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        (self.root / "drop").mkdir()
        (self.root / "drop" / "a.pdf").write_bytes(b"12")
        gmail, atl = FakeGmail(), FakeAtlassian()
        gmail.add("m1", "1796000000000", ("a.pdf", "application/pdf", 10, "att1"))
        atl.issue("ALPHA-1", "2026-12-01T10:00:00.000+0000", ("1001", "spec.pdf", "application/pdf", 100))
        atl.page("101", "DOCS", "Home", "2026-12-01T10:00:00.000Z")
        spec = {
            **PROFILE,
            "gdrive": {},
            "email": {"queries": ["label:synthetic"], "eml_paths": []},
            "jira": {"allow_projects": ["ALPHA"], "jql_scopes": []},
            "confluence": {"allow_spaces": ["DOCS"], "cql_scopes": []},
            "dropbox": {"paths": ["drop"], "system": "human-dropbox"},
        }
        cfg = self.root / "config" / "profiles.local.json"
        cfg.parent.mkdir(parents=True)
        cfg.write_text(json.dumps({"schema": "collector.profiles/v1", "profiles": {"alpha": spec}}))
        cfg.chmod(0o600)
        patches = [
            unittest.mock.patch(
                "collector.cli._build_gmail_client",
                return_value=GmailWebAppClient(
                    webapp_url=FakeGmail.URL, token_provider=lambda: "t", opener=gmail.opener
                ),
            ),
            unittest.mock.patch(
                "collector.cli._build_atlassian_client",
                return_value=AtlassianClient(
                    base_url=FakeAtlassian.BASE, email="e@example.test", token="t", opener=atl.opener
                ),
            ),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)

    def call(self, *argv: str, expect: int = 0) -> str:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = run(["--root", str(self.root), "--profile", "alpha", *argv])
        self.assertEqual(rc, expect, err.getvalue())
        return out.getvalue()

    def test_profile_scan_covers_every_configured_platform(self) -> None:
        report = json.loads(self.call("inventory", "scan"))
        self.assertEqual({s["platform"] for s in report["scans"]}, {"gmail", "jira", "confluence", "dropbox"})
        listing = json.loads(self.call("inventory", "list", "--json"))
        self.assertEqual(
            {(i["platform"], i["item_id"]) for i in listing["items"]},
            {("gmail", "m1/att1"), ("jira", "1001"), ("confluence", "101"), ("dropbox", "a.pdf")},
        )
        only = json.loads(self.call("inventory", "list", "--json", "--platform", "jira"))
        self.assertEqual([i["item_id"] for i in only["items"]], ["1001"])

    def test_requested_platform_outside_profile_scope_is_refused(self) -> None:
        self.call("inventory", "scan", "--platform", "jira", "--project", "OTHER", expect=1)
        self.call("inventory", "scan", "--platform", "confluence", "--space", "OTHER", expect=1)
        self.call("inventory", "scan", "--platform", "gmail", "--email-query", "label:other", expect=1)

    def test_platform_collector_needs_a_profile(self) -> None:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = run(["inventory", "scan", "--bucket", str(self.root / "b"), "--platform", "collector"])
        self.assertEqual(rc, 1)
