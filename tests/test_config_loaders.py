from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path

from collector.config import (
    ConfigError,
    load_atlassian_config,
    load_gdrive_config,
    load_mail_config,
    load_servicenow_config,
)


class EnvLoaderTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)

    def _env_file(self, text: str, mode: int = 0o600) -> Path:
        path = self.base / "x.env"
        path.write_text(text, encoding="utf-8")
        os.chmod(path, mode)
        return path

    def test_mail_and_gdrive_resolve_env_over_file_with_legacy_aliases(self) -> None:
        path = self._env_file("MAIL_WEBAPP_URL=https://file.example\nCOLLECTOR_MAIL_BEARER_TOKEN=file-token\n")
        cfg = load_mail_config(config_file=path, environ={"COLLECTOR_MAIL_BEARER_TOKEN": "env-token"})
        self.assertEqual(
            cfg,
            {
                "webapp_url": "https://file.example",
                "bearer_token": "env-token",
                "rclone_remote": None,
                "config_path": str(path),
            },
        )
        gdrive = load_gdrive_config(config_file=path, environ={"COLLECTOR_GDRIVE_RCLONE_REMOTE": "synthetic"})
        self.assertEqual(list(gdrive), ["bearer_token", "rclone_remote", "config_path"])
        self.assertEqual(gdrive["rclone_remote"], "synthetic")

    def test_atlassian_confluence_base_defaults_to_wiki_and_trims_slashes(self) -> None:
        env = {
            "COLLECTOR_CONFIG_DIR": str(self.base / "none"),
            "COLLECTOR_ATLASSIAN_BASE": "https://example.atlassian.net//",
            "COLLECTOR_ATLASSIAN_EMAIL": "operator@example.org",
            "COLLECTOR_ATLASSIAN_TOKEN": "synthetic-token",
        }
        cfg = load_atlassian_config(environ=env)
        self.assertEqual(cfg["base_url"], "https://example.atlassian.net")
        self.assertEqual(cfg["confluence_base"], "https://example.atlassian.net/wiki")
        explicit = load_atlassian_config(environ={**env, "COLLECTOR_CONFLUENCE_BASE": "https://wiki.example/x/"})
        self.assertEqual(explicit["confluence_base"], "https://wiki.example/x")

    def test_missing_required_values_keep_error_messages(self) -> None:
        env = {"COLLECTOR_CONFIG_DIR": str(self.base / "none")}
        with self.assertRaisesRegex(
            ConfigError, r"^Missing Atlassian base URL, email, or API token\. Configure .*atlassian"
        ):
            load_atlassian_config(environ=env)
        with self.assertRaisesRegex(ConfigError, r"^Missing ServiceNow instance URL or credentials"):
            load_servicenow_config(environ=env)

    def test_servicenow_returns_stripped_base_and_all_keys(self) -> None:
        cfg = load_servicenow_config(
            environ={
                "COLLECTOR_CONFIG_DIR": str(self.base / "none"),
                "COLLECTOR_SERVICENOW_BASE": "https://example.service-now.com/",
                "COLLECTOR_SERVICENOW_USER": "svc",
                "COLLECTOR_SERVICENOW_PASSWORD": "synthetic",
            }
        )
        self.assertEqual(
            cfg,
            {
                "base_url": "https://example.service-now.com",
                "bearer_token": None,
                "user": "svc",
                "password": "synthetic",
                "config_path": None,
            },
        )
