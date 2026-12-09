"""Tests for dual product/instance initialization, multi-project profiles, and allowlist scoping."""

from __future__ import annotations

import json
import os
import shutil
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path

from collector.config import ConfigError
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
            REPO_ROOT / "config" / "profiles.example.json",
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
        with self.assertRaisesRegex(ConfigError, "disallowed Jira project"):
            scope_jira_jql("project = SD ORDER BY updated DESC", alpha.jira_allow_projects)
        with self.assertRaisesRegex(ConfigError, "disallowed Jira project"):
            scope_jira_jql("issuekey = SD-10", alpha.jira_allow_projects)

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

        # Handling floor merges markings and preserves stricter source_scope.
        cui, markings, scope = merge_handling_floor(
            alpha,
            explicit_cui=False,
            explicit_markings=["CUI//SP-PRVCY"],
            source_scope="public",
        )
        self.assertTrue(cui)
        self.assertEqual(markings, ["CUI//SP-CTI", "CUI//SP-PRVCY"])
        self.assertEqual(scope, "restricted")


if __name__ == "__main__":
    unittest.main()
