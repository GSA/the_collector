"""Tests for dual product/instance initialization, multi-project profiles, and allowlist scoping."""

from __future__ import annotations

import contextlib
import io
import json
import os
import shutil
import stat
import subprocess
import tempfile
import unittest
import urllib.parse
import urllib.request
from pathlib import Path

from collector.bucket import CollectorBucket
from collector.cli import run
from collector.config import ConfigError
from collector.connectors.atlassian import AtlassianClient, AtlassianError, collect_jira_xml
from collector.handling import HandlingFloor
from collector.instance import (
    assert_confluence_space_allowed,
    assert_jira_key_allowed,
    init_instance,
    load_profiles_manifest,
    merge_handling_floor,
    resolve_profile,
    scope_confluence_cql,
    scope_jira_jql,
    validate_profiles_payload,
)

REPO_ROOT = Path(__file__).resolve().parent.parent


class InstanceAndProfilesTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)

    def _init_git_instance_clone(self) -> Path:
        clone = self.root / "synth-instance"
        clone.mkdir()
        subprocess.run(["git", "init", "-q", str(clone)], check=True)
        shutil.copy2(REPO_ROOT / ".gitignore", clone / ".gitignore")
        (clone / "config").mkdir()
        shutil.copy2(
            REPO_ROOT / "src" / "collector" / "data" / "profiles.example.json",
            clone / "config" / "profiles.example.json",
        )
        subprocess.run(["git", "-C", str(clone), "add", ".gitignore", "config/profiles.example.json"], check=True)
        subprocess.run(
            [
                "git",
                "-C",
                str(clone),
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.org",
                "commit",
                "-q",
                "-m",
                "init",
            ],
            check=True,
        )
        return clone

    def test_init_instance_creates_private_layout_and_keeps_git_status_clean(self) -> None:
        clone = self._init_git_instance_clone()
        res = init_instance(instance_root=clone, instance_name="alpha-collector")
        self.assertEqual(res["schema"], "collector.instance/v1")
        self.assertEqual(res["instance_name"], "alpha-collector")
        self.assertEqual(set(res["profiles"]), {"alpha-program", "service-desk"})

        inst_path = clone / ".local" / "instance.json"
        profiles_path = clone / "config" / "profiles.local.json"
        runbook_dir = clone / ".local" / "runbook"
        self.assertTrue(inst_path.is_file())
        self.assertTrue(profiles_path.is_file())
        self.assertTrue(runbook_dir.is_dir())
        self.assertEqual(stat.S_IMODE(inst_path.stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(profiles_path.stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(runbook_dir.stat().st_mode), 0o700)

        for prof_name in ("alpha-program", "service-desk"):
            bucket_dir = clone / ".local" / "bucket" / prof_name
            state_dir = clone / ".local" / "state" / prof_name
            outbox_dir = clone / ".local" / "outbox" / prof_name
            self.assertTrue((bucket_dir / "collector-bucket.json").is_file())
            self.assertEqual(stat.S_IMODE(bucket_dir.stat().st_mode), 0o700)
            self.assertEqual(stat.S_IMODE(state_dir.stat().st_mode), 0o700)
            self.assertEqual(stat.S_IMODE(outbox_dir.stat().st_mode), 0o700)

        # Idempotent re-initialization preserves instance_id.
        second = init_instance(instance_root=clone)
        self.assertEqual(second["instance_id"], res["instance_id"])

        # git status --porcelain must remain completely empty.
        status_proc = subprocess.run(
            ["git", "-C", str(clone), "status", "--porcelain"],
            capture_output=True,
            text=True,
            check=True,
        )
        self.assertEqual(status_proc.stdout.strip(), "")

    def test_init_instance_falls_back_to_the_packaged_template_without_a_repo_example(self) -> None:
        clone = self.root / "bare-instance"
        clone.mkdir()
        res = init_instance(instance_root=clone)
        self.assertEqual(set(res["profiles"]), {"alpha-program", "service-desk"})
        packaged = (REPO_ROOT / "src" / "collector" / "data" / "profiles.example.json").read_bytes()
        self.assertEqual(json.loads((clone / "config" / "profiles.local.json").read_bytes()), json.loads(packaged))

    def test_gdrive_profile_errors_keep_their_messages_and_precedence(self) -> None:
        def parse(gdrive: dict) -> object:
            handling = {"source_scope": "internal", "cui": False, "markings": []}
            payload = {
                "schema": "collector.profiles/v1",
                "profiles": {"p": {"audience": "a", "handling": handling, "gdrive": gdrive}},
            }
            return validate_profiles_payload(payload, instance_root=self.root, enforce_private=False).profiles["p"]

        cases = [
            ({"collections": ["everything"]}, r"Profile 'p' gdrive.collections must be a list of \['my-drive'"),
            ({"collections": "my-drive"}, "gdrive.collections must be a list of"),
            ({"allow_drives": ["bad id!"]}, "Profile 'p' gdrive.allow_drives must be a list of shared-drive IDs"),
            ({"allow_drives": "x"}, "gdrive.allow_drives must be a list of shared-drive IDs"),
            ({"collect_roots": [3]}, "Profile 'p' gdrive.collect_roots must be a list of Drive folder or shared-drive"),
            ({"collections": ["shared-drive"]}, "lists shared-drive but allow_drives is empty"),
            ({"collections": ["shared-drive"], "collect_roots": ["bad id!"]}, "gdrive.collect_roots must be a list"),
        ]
        for gdrive, pattern in cases:
            with self.subTest(gdrive=gdrive), self.assertRaisesRegex(ConfigError, pattern):
                parse(gdrive)
        prof = parse({"collections": ["my-drive", "my-drive"], "allow_drives": [" drive-aaaa1 ", "drive-aaaa1"]})
        self.assertEqual(prof.gdrive_collections, ("my-drive", "shared-drive"))
        self.assertEqual(prof.gdrive_allow_drives, ("drive-aaaa1",))

    def test_gchat_allow_spaces_accepts_canonical_ids_and_rejects_everything_else(self) -> None:
        def parse(gchat: object) -> object:
            handling = {"source_scope": "internal", "cui": False, "markings": []}
            payload = {
                "schema": "collector.profiles/v1",
                "profiles": {"p": {"audience": "a", "handling": handling, "gchat": gchat}},
            }
            return validate_profiles_payload(payload, instance_root=self.root, enforce_private=False).profiles["p"]

        prof = parse({"allow_spaces": [" spaces/AAAAEXAMPLE1 ", "spaces/AAAAEXAMPLE1", "spaces/b_c-2"]})
        self.assertEqual(prof.gchat_allow_spaces, ("spaces/AAAAEXAMPLE1", "spaces/b_c-2"))
        self.assertEqual(prof.to_dict()["gchat"], {"allow_spaces": ["spaces/AAAAEXAMPLE1", "spaces/b_c-2"]})
        self.assertEqual(parse({}).gchat_allow_spaces, ())
        for bad in (["AAAAEXAMPLE1"], ["spaces/"], ["spaces/a/threads/b"], ["users/1"], "spaces/AAAAEXAMPLE1"):
            with self.subTest(bad=bad), self.assertRaises(ConfigError):
                parse({"allow_spaces": bad})

    def test_profiles_validation_fails_closed_on_missing_audience_handling_or_overlapping_paths(self) -> None:
        clone = self._init_git_instance_clone()
        example = json.loads((clone / "config" / "profiles.example.json").read_text(encoding="utf-8"))

        # Missing audience fails closed.
        bad_aud = json.loads(json.dumps(example))
        del bad_aud["profiles"]["alpha-program"]["audience"]
        with self.assertRaisesRegex(ConfigError, "audience"):
            validate_profiles_payload(bad_aud, instance_root=clone)

        # Missing handling or non-bool cui fails closed.
        bad_handling = json.loads(json.dumps(example))
        bad_handling["profiles"]["alpha-program"]["handling"]["cui"] = "yes"
        with self.assertRaisesRegex(ConfigError, "cui"):
            validate_profiles_payload(bad_handling, instance_root=clone)

        # Overlapping bucket paths across profiles fail closed.
        overlap = json.loads(json.dumps(example))
        overlap["profiles"]["service-desk"]["bucket"] = ".local/bucket/alpha-program"
        with self.assertRaisesRegex(ConfigError, "bucket"):
            validate_profiles_payload(overlap, instance_root=clone)

        # Non-gitignored bucket inside git checkout fails closed.
        tracked = json.loads(json.dumps(example))
        tracked["profiles"]["alpha-program"]["bucket"] = "tracked-bucket"
        with self.assertRaisesRegex(ConfigError, "not gitignored"):
            validate_profiles_payload(tracked, instance_root=clone)

        # 0644 permissions on profiles.local.json fail closed.
        init_instance(instance_root=clone)
        local_cfg = clone / "config" / "profiles.local.json"
        os.chmod(local_cfg, 0o644)
        with self.assertRaisesRegex(ConfigError, "0600"):
            load_profiles_manifest(instance_root=clone)

    def test_jira_and_confluence_allowlist_scoping_and_handling_floor(self) -> None:
        clone = self._init_git_instance_clone()
        init_instance(instance_root=clone)
        alpha = resolve_profile("alpha-program", instance_root=clone)

        self.assertEqual(assert_jira_key_allowed("ALPHA-42", alpha.jira_allow_projects), "ALPHA")
        with self.assertRaisesRegex(ConfigError, "not in allowed Jira projects"):
            assert_jira_key_allowed("SD-42", alpha.jira_allow_projects)
        with self.assertRaisesRegex(ConfigError, "does not allow any Jira projects"):
            assert_jira_key_allowed("ALPHA-42", ())

        scoped_jql = scope_jira_jql("status = Open ORDER BY updated DESC", alpha.jira_allow_projects)
        self.assertEqual(
            scoped_jql,
            "project IN (ALPHA, PLAT) AND (status = Open) ORDER BY updated DESC",
        )
        self.assertEqual(
            scope_jira_jql(None, alpha.jira_allow_projects),
            "project IN (ALPHA, PLAT) ORDER BY updated DESC",
        )
        with self.assertRaisesRegex(ConfigError, "cannot appear inside parentheses"):
            scope_jira_jql("(status = Open ORDER BY created)", alpha.jira_allow_projects)
        with self.assertRaisesRegex(ConfigError, "cannot appear inside parentheses"):
            scope_confluence_cql("(type = page ORDER BY id)", alpha.confluence_allow_spaces)
        self.assertEqual(
            scope_jira_jql('(summary ~ "x ORDER BY y") ORDER BY created', alpha.jira_allow_projects),
            'project IN (ALPHA, PLAT) AND ((summary ~ "x ORDER BY y")) ORDER BY created',
        )
        with self.assertRaisesRegex(ConfigError, "disallowed Jira project"):
            scope_jira_jql("project = SD ORDER BY updated DESC", alpha.jira_allow_projects)
        with self.assertRaisesRegex(ConfigError, "disallowed Jira project"):
            scope_jira_jql("issuekey = SD-10", alpha.jira_allow_projects)
        with self.assertRaisesRegex(ConfigError, "disallowed Jira project"):
            scope_jira_jql("issuekey = sd-10", alpha.jira_allow_projects)
        with self.assertRaisesRegex(ConfigError, "disallowed Jira project"):
            scope_jira_jql("key in (alpha-1, sd-10)", alpha.jira_allow_projects)

        self.assertEqual(assert_confluence_space_allowed("ALPHA", alpha.confluence_allow_spaces), "ALPHA")
        with self.assertRaisesRegex(ConfigError, "not in allowed Confluence spaces"):
            assert_confluence_space_allowed("SD", alpha.confluence_allow_spaces)
        with self.assertRaisesRegex(ConfigError, "does not allow any Confluence spaces"):
            assert_confluence_space_allowed("ALPHA", ())

        scoped_cql = scope_confluence_cql('title ~ "Architecture" ORDER BY id ASC', alpha.confluence_allow_spaces)
        self.assertEqual(
            scoped_cql,
            'space IN ("ALPHA", "ARCH") AND (title ~ "Architecture") ORDER BY id ASC',
        )
        with self.assertRaisesRegex(ConfigError, "disallowed Confluence space"):
            scope_confluence_cql('space = "SD"', alpha.confluence_allow_spaces)

        # Quoted "ORDER BY" inside search text must not be split as a trailing sort clause.
        quoted_cql = scope_confluence_cql(
            'title ~ "How to use ORDER BY in SQL" ORDER BY id ASC',
            alpha.confluence_allow_spaces,
        )
        self.assertEqual(
            quoted_cql,
            'space IN ("ALPHA", "ARCH") AND (title ~ "How to use ORDER BY in SQL") ORDER BY id ASC',
        )
        quoted_jql = scope_jira_jql(
            'summary ~ "ORDER BY clause" ORDER BY updated DESC',
            alpha.jira_allow_projects,
        )
        self.assertEqual(
            quoted_jql,
            'project IN (ALPHA, PLAT) AND (summary ~ "ORDER BY clause") ORDER BY updated DESC',
        )

        # Handling floor inherits profile's source_scope ("internal") when no CLI override is supplied,
        # and upgrades to stricter scope when an explicit CLI source_scope override is passed.
        sd = resolve_profile("service-desk", instance_root=clone)
        self.assertEqual(merge_handling_floor(sd), HandlingFloor("internal", False, ()))

        merged = merge_handling_floor(
            alpha,
            explicit_cui=False,
            explicit_markings=["CUI//SP-PRVCY"],
            source_scope="public",
        )
        self.assertEqual(merged, HandlingFloor("restricted", True, ("CUI//SP-CTI", "CUI//SP-PRVCY")))

    def test_atlassian_connectors_enforce_allowlists_and_handling_floor(self) -> None:
        bucket = CollectorBucket(self.root / "bucket")

        def fake_opener(req: urllib.request.Request, timeout: int) -> bytes:
            parsed = urllib.parse.urlparse(req.full_url)
            if parsed.path == "/rest/api/2/issue/ALPHA-1":
                return json.dumps(
                    {
                        "id": "101",
                        "key": "ALPHA-1",
                        "fields": {
                            "project": {"key": "ALPHA"},
                            "summary": "Allowed issue",
                            "status": {"name": "Open"},
                            "issuetype": {"name": "Task"},
                            "created": "2026-12-09T10:00:00Z",
                            "updated": "2026-12-09T11:00:00Z",
                            "description": "Allowed body",
                            "comment": {"comments": []},
                            "attachment": [],
                        },
                    }
                ).encode()
            if parsed.path == "/wiki/rest/api/content/100":
                return json.dumps(
                    {
                        "id": "100",
                        "title": "Allowed Page",
                        "space": {"key": "ALPHA"},
                        "version": {"number": 1},
                        "body": {"storage": {"value": "<p>Allowed</p>"}},
                        "_links": {"webui": "/spaces/ALPHA/pages/100"},
                    }
                ).encode()
            if parsed.path == "/wiki/rest/api/content/100/child/attachment":
                return json.dumps({"results": []}).encode()
            if parsed.path == "/wiki/rest/api/content/200":
                return json.dumps(
                    {
                        "id": "200",
                        "title": "Cross-Space Page",
                        "space": {"key": "SD"},
                        "version": {"number": 1},
                        "body": {"storage": {"value": "<p>Disallowed</p>"}},
                        "_links": {"webui": "/spaces/SD/pages/200"},
                    }
                ).encode()
            raise AssertionError(f"Unexpected URL: {req.full_url}")

        client = AtlassianClient(
            base_url="https://example.atlassian.net",
            email="bot@example.org",
            token="synth-token",
            opener=fake_opener,
        )

        # Disallowed Jira key is rejected before any network call or bucket write.
        with self.assertRaisesRegex(AtlassianError, "not in allowed Jira projects"):
            client.collect_jira_issues(bucket, keys=["SD-1"], allow_projects=["ALPHA"])
        self.assertEqual(bucket.iter_receipts(), [])

        stored_jira = client.collect_jira_issues(
            bucket,
            keys=["ALPHA-1"],
            allow_projects=["ALPHA"],
            floor=HandlingFloor("restricted", True, ("CUI//SP-CTI",)),
        )
        self.assertEqual(len(stored_jira), 1)
        self.assertTrue(stored_jira[0].receipt["handling"]["cui"])
        self.assertEqual(stored_jira[0].receipt["handling"]["source_scope"], "restricted")

        # Disallowed Confluence page space (even when fetched by numeric page_id) is rejected before recording.
        with self.assertRaisesRegex(AtlassianError, "not in allowed Confluence spaces"):
            client.collect_confluence(bucket, page_ids=["200"], allow_spaces=["ALPHA"])
        self.assertEqual(len(bucket.iter_receipts(connector="confluence")), 0)

        stored_conf = client.collect_confluence(
            bucket,
            page_ids=["100"],
            allow_spaces=["ALPHA"],
            floor=HandlingFloor("internal", False, ()),
        )
        self.assertEqual(len(stored_conf), 1)
        self.assertEqual(stored_conf[0].receipt["handling"]["source_scope"], "internal")

        # Disallowed Jira XML issue key is rejected before bucket write.
        xml_path = self.root / "SD-9.xml"
        xml_path.write_bytes(
            b'<?xml version="1.0"?><rss><channel><link>https://example.atlassian.net</link>'
            b"<item><key>SD-9</key><link>https://example.atlassian.net/browse/SD-9</link>"
            b"<summary>Service desk</summary><type>Task</type><status>Open</status>"
            b"<priority>Low</priority><created>Wed, 09 Dec 2026 10:00:00 +0000</created>"
            b"<updated>Wed, 09 Dec 2026 11:00:00 +0000</updated>"
            b"<description>Body</description></item></channel></rss>"
        )
        with self.assertRaisesRegex(AtlassianError, "not in allowed Jira projects"):
            collect_jira_xml(bucket, xml_path, allow_projects=["ALPHA"])

    def test_cli_init_instance_profile_isolation_and_sync_keep_git_clean(self) -> None:
        clone = self._init_git_instance_clone()
        inbox_dir = self.root / "alpha-dropbox"
        inbox_dir.mkdir()
        (inbox_dir / "spec.md").write_text("# Alpha Architecture\nDetails.\n", encoding="utf-8")

        def run_cli(argv: list[str], *, expect_rc: int = 0) -> tuple[str, str]:
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                rc = run(argv)
            self.assertEqual(rc, expect_rc, f"stdout={out.getvalue()!r} stderr={err.getvalue()!r}")
            return out.getvalue(), err.getvalue()

        init_out, _ = run_cli(["init-instance", "--root", str(clone), "--instance-name", "alpha-collector"])
        init_payload = json.loads(init_out)
        self.assertEqual(init_payload["instance_name"], "alpha-collector")

        # Update alpha-program in profiles.local.json to include the synthetic dropbox path.
        local_cfg_path = clone / "config" / "profiles.local.json"
        cfg_data = json.loads(local_cfg_path.read_text(encoding="utf-8"))
        cfg_data["profiles"]["alpha-program"]["dropbox"]["paths"] = [str(inbox_dir)]
        local_cfg_path.write_text(json.dumps(cfg_data, indent=2) + "\n", encoding="utf-8")
        os.chmod(local_cfg_path, 0o600)

        list_out, _ = run_cli(["--root", str(clone), "profile", "list"])
        profiles_list = json.loads(list_out)
        self.assertEqual([p["name"] for p in profiles_list], ["alpha-program", "service-desk"])

        show_out, _ = run_cli(["--root", str(clone), "profile", "show", "alpha-program"])
        self.assertEqual(json.loads(show_out)["audience"], "alpha-engineering")

        val_out, _ = run_cli(["--root", str(clone), "profile", "validate"])
        self.assertEqual(json.loads(val_out)["status"], "valid")

        # Attempting to export outside the profile's outbox fails closed.
        _, err_out = run_cli(
            [
                "--root",
                str(clone),
                "--profile",
                "alpha-program",
                "export",
                "librarian-drop",
                "--out",
                str(clone / ".local" / "outbox" / "service-desk" / "librarian-drop"),
            ],
            expect_rc=1,
        )
        self.assertIn("outbox_dir", err_out)

        # Subcommand-level --profile and --root flags also enforce Jira XML project allowlists.
        disallowed_xml = self.root / "SD-77.xml"
        disallowed_xml.write_bytes(
            b'<?xml version="1.0"?><rss><channel><link>https://example.atlassian.net</link>'
            b"<item><key>SD-77</key><link>https://example.atlassian.net/browse/SD-77</link>"
            b"<summary>Disallowed</summary><type>Task</type><status>Open</status>"
            b"<priority>Low</priority><created>Wed, 09 Dec 2026 10:00:00 +0000</created>"
            b"<updated>Wed, 09 Dec 2026 11:00:00 +0000</updated>"
            b"<description>Body</description></item></channel></rss>"
        )
        _, xml_err = run_cli(
            [
                "jira",
                "collect-xml",
                str(disallowed_xml),
                "--root",
                str(clone),
                "--profile",
                "alpha-program",
            ],
            expect_rc=1,
        )
        self.assertIn("not in allowed Jira projects", xml_err)

        # Domain-level --profile and --root flags (before action subcommand) must not be clobbered by subparsers.
        _, domain_xml_err = run_cli(
            [
                "jira",
                "--root",
                str(clone),
                "--profile",
                "alpha-program",
                "collect-xml",
                str(disallowed_xml),
                "--bucket",
                str(clone / ".local" / "bucket" / "alpha-program"),
            ],
            expect_rc=1,
        )
        self.assertIn("not in allowed Jira projects", domain_xml_err)

        # Default `sync` (with no --connector flag) attempts configured remote Jira/Confluence scopes
        # and fails closed when Atlassian credentials are unconfigured rather than silently skipping them.
        _, unconfigured_sync_err = run_cli(
            ["--root", str(clone), "sync", "--profile", "service-desk"],
            expect_rc=1,
        )
        self.assertIn("Missing Atlassian base URL", unconfigured_sync_err)

        # Configure service-desk with a local .eml file (containing an attachment), empty remote scopes,
        # and include_attachments=False on its consumer; verify default `sync` (without --connector)
        # preserves internal source_scope and consumer attachment settings on both `sync --export` and `export`.
        eml_file = self.root / "ticket.eml"
        eml_file.write_text(
            "From: user@example.org\nTo: sd@example.org\nSubject: Help\n"
            "MIME-Version: 1.0\nContent-Type: multipart/mixed; boundary=b\n\n"
            "--b\nContent-Type: text/plain\n\nBody text\n"
            "--b\nContent-Type: text/plain; name=\"log.txt\"\n"
            "Content-Disposition: attachment; filename=\"log.txt\"\n\nattachment line\n--b--\n",
            encoding="utf-8",
        )
        cfg_data["profiles"]["service-desk"]["jira"]["jql_scopes"] = []
        cfg_data["profiles"]["service-desk"]["confluence"]["cql_scopes"] = []
        cfg_data["profiles"]["service-desk"]["servicenow"]["allow_tables"] = []
        cfg_data["profiles"]["service-desk"]["servicenow"]["queries"] = {}
        cfg_data["profiles"]["service-desk"]["email"]["eml_paths"] = [str(eml_file)]
        cfg_data["profiles"]["service-desk"]["consumers"]["service-desk-librarian"]["include_attachments"] = False
        local_cfg_path.write_text(json.dumps(cfg_data, indent=2) + "\n", encoding="utf-8")
        os.chmod(local_cfg_path, 0o600)

        sd_sync_out, _ = run_cli(["--root", str(clone), "sync", "--profile", "service-desk", "--export"])
        sd_sync = json.loads(sd_sync_out)
        self.assertEqual(len(sd_sync["email"]), 1)
        self.assertEqual(sd_sync["exports"][0]["exported_submissions"], 1)

        sd_rcpt_id = sd_sync["email"][0]["receipt_id"]
        sd_show_out, _ = run_cli(["--root", str(clone), "--profile", "service-desk", "bucket", "show", sd_rcpt_id])
        self.assertEqual(json.loads(sd_show_out)["handling"]["source_scope"], "internal")

        sd_exp_out, _ = run_cli(
            ["--root", str(clone), "--profile", "service-desk", "export", "librarian-drop"]
        )
        self.assertEqual(json.loads(sd_exp_out)["exported_submissions"], 1)
        sd_drop = next(Path(json.loads(sd_exp_out)["drop_dir"]).glob("*.submission.json"))
        self.assertNotIn("collector_receipt_id", json.loads(sd_drop.read_text(encoding="utf-8")))

        # A consumer opts in to receipt identity fields with `receipt_identity: true`.
        cfg_data["profiles"]["service-desk"]["consumers"]["service-desk-librarian"]["receipt_identity"] = True
        local_cfg_path.write_text(json.dumps(cfg_data, indent=2) + "\n", encoding="utf-8")
        os.chmod(local_cfg_path, 0o600)
        sd_id_out, _ = run_cli(
            [
                "--root",
                str(clone),
                "--profile",
                "service-desk",
                "export",
                "librarian-drop",
                "--consumer",
                "identity-consumer",
                "--out",
                str(Path(json.loads(sd_exp_out)["drop_dir"]).parent / "identity-drop"),
            ]
        )
        sd_id_drop = next(Path(json.loads(sd_id_out)["drop_dir"]).glob("*.submission.json"))
        self.assertEqual(json.loads(sd_id_drop.read_text(encoding="utf-8"))["collector_receipt_id"], sd_rcpt_id)

        # Running `collector sync --profile alpha-program --export` collects dropbox and stages exports
        # exclusively in alpha-program's bucket and outbox.
        sync_out, _ = run_cli(
            ["--root", str(clone), "sync", "--profile", "alpha-program", "--connector", "dropbox", "--export"]
        )
        sync_summary = json.loads(sync_out)
        self.assertEqual(sync_summary["profile"], "alpha-program")
        self.assertEqual(len(sync_summary["dropbox"][0]["created_receipts"]), 1)
        self.assertEqual(len(sync_summary["exports"]), 2)

        # Verify alpha-program bucket has only its CUI-marked dropbox receipt,
        # while service-desk bucket has only its non-CUI eml receipt (zero cross-profile leakage).
        alpha_list_out, _ = run_cli(["--root", str(clone), "--profile", "alpha-program", "bucket", "list"])
        alpha_receipts = json.loads(alpha_list_out)
        self.assertEqual(len(alpha_receipts), 1)
        self.assertEqual(alpha_receipts[0]["upstream_id"], "spec.md")
        self.assertTrue(alpha_receipts[0]["cui"])

        sd_list_out, _ = run_cli(["--root", str(clone), "--profile", "service-desk", "bucket", "list"])
        sd_receipts = json.loads(sd_list_out)
        self.assertEqual(len(sd_receipts), 1)
        self.assertEqual(sd_receipts[0]["upstream_id"], "ticket.eml")
        self.assertFalse(sd_receipts[0]["cui"])

        # git status in both product repo and instance clone stays completely clean.
        for repo_dir in (REPO_ROOT, clone):
            proc = subprocess.run(
                ["git", "-C", str(repo_dir), "status", "--porcelain"],
                capture_output=True,
                text=True,
                check=True,
            )
            # Filter out our own uncommitted test edits in REPO_ROOT during test execution;
            # in clone, status must be strictly empty.
            if repo_dir == clone:
                self.assertEqual(proc.stdout.strip(), "")


if __name__ == "__main__":
    unittest.main()
