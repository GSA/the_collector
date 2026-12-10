"""Tests for the container entrypoint, filesystem contract, and shipped deployment templates."""

from __future__ import annotations

import contextlib
import io
import json
import os
import re
import stat
import tempfile
import unittest
from pathlib import Path

from collector import container
from collector.config import load_atlassian_config

REPO_ROOT = Path(__file__).resolve().parent.parent
EXAMPLE_MANIFEST = REPO_ROOT / "config" / "profiles.container.example.json"


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.lstat().st_mode)


class ContainerEntrypointTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.base = Path(self._tmp.name)
        self.root = self.base / "var-lib-collector"
        self.handoff = self.base / "intake-handoff"
        self.source = self.base / "etc" / "profiles.json"
        self.root.mkdir(mode=0o755)
        self.handoff.mkdir(mode=0o755)
        self.source.parent.mkdir()
        # The shipped template uses the production mount points; point them at the temp tree.
        text = EXAMPLE_MANIFEST.read_text(encoding="utf-8").replace(container.DEFAULT_HANDOFF_ROOT, str(self.handoff))
        self.source.write_text(text, encoding="utf-8")
        os.chmod(self.source, 0o644)  # ConfigMap-style mount: not owner-only.
        self.env = {
            "COLLECTOR_INSTANCE_ROOT": str(self.root),
            "COLLECTOR_PROFILES_SOURCE": str(self.source),
            "COLLECTOR_HANDOFF_ROOT": str(self.handoff),
            "COLLECTOR_PROFILE": "example",
            "COLLECTOR_CONFIG_DIR": str(self.base / "no-secrets"),
        }

    def _main(self, argv: list[str], env: dict[str, str] | None = None) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = container.main(argv, environ=self.env if env is None else env)
        return rc, out.getvalue(), err.getvalue()

    def test_bootstrap_initializes_empty_volume_with_private_permissions(self) -> None:
        rc, out, err = self._main(["bootstrap"])
        self.assertEqual(rc, 0, err)
        summary = json.loads(out)
        self.assertEqual(summary["profile"], "example")
        cfg = self.root / "config" / "profiles.local.json"
        self.assertEqual(_mode(cfg), 0o600)
        for directory in (
            self.root,
            self.root / "bucket" / "example",
            self.root / "state" / "example",
            self.handoff,
            self.handoff / "example",
            self.handoff / "example" / "cohort-inbox",
        ):
            self.assertEqual(_mode(directory), 0o700, str(directory))
        self.assertTrue((self.root / "bucket" / "example" / "collector-bucket.json").is_file())
        self.assertTrue((self.root / "dropbox" / "example").is_dir())

    def test_bootstrap_is_idempotent_and_keeps_instance_identity(self) -> None:
        _, first, _ = self._main(["bootstrap"])
        rc, second, err = self._main(["bootstrap"])
        self.assertEqual(rc, 0, err)
        self.assertEqual(json.loads(first)["instance_id"], json.loads(second)["instance_id"])

    def test_bootstrap_refuses_symlinked_instance_root(self) -> None:
        link = self.base / "link-root"
        link.symlink_to(self.root, target_is_directory=True)
        env = {**self.env, "COLLECTOR_INSTANCE_ROOT": str(link)}
        rc, _, err = self._main(["bootstrap"], env)
        self.assertEqual(rc, container.EXIT_CONFIG)
        self.assertIn("symlink", err)

    def test_bootstrap_requires_a_profile_manifest(self) -> None:
        self.source.unlink()
        rc, _, err = self._main(["bootstrap"])
        self.assertEqual(rc, container.EXIT_CONFIG)
        self.assertIn("manifest", err)

    def test_bootstrap_rejects_group_readable_live_manifest(self) -> None:
        cfg = self.root / "config" / "profiles.local.json"
        cfg.parent.mkdir(mode=0o700)
        cfg.write_bytes(self.source.read_bytes())
        os.chmod(cfg, 0o644)
        # An empty source disables the copy, so the loose live manifest on the volume is used and refused.
        rc, _, err = self._main(["bootstrap"], {**self.env, "COLLECTOR_PROFILES_SOURCE": ""})
        self.assertEqual(rc, container.EXIT_CONFIG)
        self.assertIn("0600", err)

    def test_missing_explicit_manifest_source_is_an_error(self) -> None:
        env = {**self.env, "COLLECTOR_PROFILES_SOURCE": str(self.base / "absent.json")}
        rc, _, err = self._main(["bootstrap"], env)
        self.assertEqual(rc, container.EXIT_CONFIG)
        self.assertIn("does not exist", err)

    def test_profile_is_required_and_validated(self) -> None:
        env = {k: v for k, v in self.env.items() if k != "COLLECTOR_PROFILE"}
        rc, _, err = self._main(["once"], env)
        self.assertEqual(rc, container.EXIT_CONFIG)
        self.assertIn("COLLECTOR_PROFILE", err)
        rc, _, err = self._main(["once"], {**self.env, "COLLECTOR_PROFILE": "missing"})
        self.assertEqual(rc, container.EXIT_CONFIG)

    def test_once_stages_material_cohort_inbox_deterministically_and_privately(self) -> None:
        dropbox = self.root / "dropbox" / "example"
        dropbox.mkdir(parents=True, mode=0o700)
        (dropbox / "spec.md").write_text("# Synthetic spec\nBody.\n", encoding="utf-8")
        rc, out, err = self._main(["once"])
        self.assertEqual(rc, 0, err)
        summary = json.loads(out)
        self.assertEqual(len(summary["exports"]), 1)
        inbox = self.handoff / "example" / "cohort-inbox"
        staged = sorted(p.relative_to(inbox).as_posix() for p in inbox.rglob("*") if p.is_file())
        self.assertEqual(staged, ["human-dropbox/spec.md"])
        for path in inbox.rglob("*"):
            self.assertEqual(_mode(path), 0o700 if path.is_dir() else 0o600, str(path))
        # Re-running with no upstream change leaves the staged tree byte-identical.
        before = {p: p.read_bytes() for p in inbox.rglob("*") if p.is_file()}
        rc, _, err = self._main(["once"])
        self.assertEqual(rc, 0, err)
        after = {p: p.read_bytes() for p in inbox.rglob("*") if p.is_file()}
        self.assertEqual(before, after)

    def test_verify_mode_checks_bucket(self) -> None:
        rc, out, err = self._main(["verify"])
        self.assertEqual(rc, 0, err)
        self.assertEqual(json.loads(out), {"receipts_verified": 0, "blob_refs_verified": 0})

    def test_loop_is_bounded_by_iteration_count(self) -> None:
        env = {
            **self.env,
            "COLLECTOR_SYNC_INTERVAL_SECONDS": "0",
            "COLLECTOR_SYNC_MAX_ITERATIONS": "2",
        }
        rc, out, err = self._main(["loop"], env)
        self.assertEqual(rc, 0, err)
        self.assertEqual(len(re.findall(r'"exports":', out)), 2)

    def test_loop_rejects_invalid_bounds(self) -> None:
        rc, _, err = self._main(["loop"], {**self.env, "COLLECTOR_SYNC_MAX_ITERATIONS": "0"})
        self.assertEqual(rc, container.EXIT_CONFIG)
        self.assertIn("COLLECTOR_SYNC_MAX_ITERATIONS", err)

    def test_other_arguments_pass_through_to_collector_cli(self) -> None:
        rc, out, err = self._main(["profile", "list"])
        self.assertEqual(rc, 0, err)
        self.assertEqual([p["name"] for p in json.loads(out)], ["example"])

    def test_atlassian_secrets_load_from_environment_without_env_files(self) -> None:
        empty_config_dir = self.base / "no-secrets"
        cfg = load_atlassian_config(
            environ={
                "COLLECTOR_CONFIG_DIR": str(empty_config_dir),
                "COLLECTOR_ATLASSIAN_BASE": "https://example.atlassian.net/",
                "COLLECTOR_ATLASSIAN_EMAIL": "operator@example.org",
                "COLLECTOR_ATLASSIAN_TOKEN": "synthetic-token",
            }
        )
        self.assertEqual(cfg["base_url"], "https://example.atlassian.net")
        self.assertIsNone(cfg["config_path"])
        self.assertFalse(empty_config_dir.exists())

    def test_mounted_secret_files_must_be_owner_only(self) -> None:
        secrets = self.base / "run-secrets"
        secrets.mkdir()
        env_file = secrets / "atlassian.env"
        env_file.write_text(
            "COLLECTOR_ATLASSIAN_BASE=https://example.atlassian.net\n"
            "COLLECTOR_ATLASSIAN_EMAIL=operator@example.org\n"
            "COLLECTOR_ATLASSIAN_TOKEN=synthetic-token\n",
            encoding="utf-8",
        )
        environ = {"COLLECTOR_CONFIG_DIR": str(secrets)}
        os.chmod(env_file, 0o644)
        with self.assertRaises(Exception) as ctx:
            load_atlassian_config(environ=environ)
        self.assertIn("0600", str(ctx.exception))
        os.chmod(env_file, 0o600)
        self.assertEqual(load_atlassian_config(environ=environ)["token"], "synthetic-token")


class DeploymentTemplateTests(unittest.TestCase):
    def test_container_example_manifest_declares_the_standard_layout(self) -> None:
        manifest = json.loads(EXAMPLE_MANIFEST.read_text(encoding="utf-8"))
        profile = manifest["profiles"][manifest["default_profile"]]
        name = manifest["default_profile"]
        self.assertEqual(profile["bucket"], f"bucket/{name}")
        self.assertEqual(profile["state_dir"], f"state/{name}")
        self.assertEqual(profile["dropbox"]["paths"], [f"dropbox/{name}"])
        self.assertEqual(profile["outbox_dir"], f"{container.DEFAULT_HANDOFF_ROOT}/{name}")
        cohort = profile["consumers"]["intake-cohort"]
        self.assertEqual(cohort["kind"], "cohort-inbox")
        self.assertEqual(cohort["out_dir"], f"{container.DEFAULT_HANDOFF_ROOT}/{name}/cohort-inbox")

    def test_containerfile_is_generic_non_root_and_stdlib_only(self) -> None:
        text = (REPO_ROOT / "Containerfile").read_text(encoding="utf-8")
        self.assertRegex(text, r"(?m)^ARG COLLECTOR_UID=\d+$")
        self.assertRegex(text, r"(?m)^ARG COLLECTOR_GID=\d+$")
        self.assertRegex(text, r"(?m)^USER \$\{COLLECTOR_UID\}:\$\{COLLECTOR_GID\}$")
        self.assertIn("ENTRYPOINT", text)
        self.assertIn("COLLECTOR_INSTANCE_ROOT=/var/lib/collector", text)
        self.assertIn("COLLECTOR_HANDOFF_ROOT=/mnt/intake-handoff", text)
        self.assertNotIn("COLLECTOR_ATLASSIAN_TOKEN", text)
        self.assertNotIn("profiles.local.json", text)

    def test_dockerignore_excludes_state_secrets_and_git(self) -> None:
        lines = (REPO_ROOT / ".dockerignore").read_text(encoding="utf-8").split()
        for required in (".git", ".local", ".env", "bucket", "config/*.local.json"):
            self.assertIn(required, lines)

    def test_kubernetes_template_prepares_volume_ownership_for_the_non_root_user(self) -> None:
        text = (REPO_ROOT / "deploy" / "kubernetes" / "collector.yaml").read_text(encoding="utf-8")
        self.assertIn("initContainers:", text)
        self.assertIn("chown 10001:10001", text)

    def test_ecs_task_definition_template_is_valid_json_with_secret_references(self) -> None:
        task = json.loads((REPO_ROOT / "deploy" / "ecs" / "task-definition.json").read_text(encoding="utf-8"))
        definition = task["containerDefinitions"][0]
        for secret in definition["secrets"]:
            self.assertRegex(secret["valueFrom"], r":(secret:|parameter/)")
        self.assertEqual({v["name"] for v in task["volumes"]}, {"instance", "handoff"})
        self.assertIn("COLLECTOR_PROFILES_JSON", {s["name"] for s in definition["secrets"]})
        mounts = {m["containerPath"] for m in definition["mountPoints"]}
        self.assertEqual(mounts, {"/var/lib/collector", "/mnt/intake-handoff"})


if __name__ == "__main__":
    unittest.main()
