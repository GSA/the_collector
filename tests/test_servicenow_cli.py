"""ServiceNow profile validation, credentials, and `collector servicenow` / `collector sync` wiring."""

from __future__ import annotations

import contextlib
import io
import json
import os
import tempfile
import unittest
import unittest.mock
from pathlib import Path
from typing import Any

from fake_servicenow import BASE, FakeServiceNow, make_ci, make_incident, make_journal, make_kb, sid

from collector.bucket import CollectorBucket, StoredReceipt
from collector.cli import run
from collector.config import ConfigError, load_servicenow_config
from collector.connectors.servicenow import CollectReport, ServiceNowClient
from collector.instance import validate_profiles_payload

PROFILE = {
    "audience": "synthetic-audience",
    "handling": {"source_scope": "internal", "cui": False, "markings": []},
    "bucket": ".local/bucket/alpha",
    "state_dir": ".local/state/alpha",
    "outbox_dir": ".local/outbox/alpha",
    "servicenow": {"allow_tables": ["incident"], "queries": {"incident": "priority<=2"}},
}


def _payload(servicenow: Any = None) -> dict[str, Any]:
    spec = json.loads(json.dumps(PROFILE))
    if servicenow is not None:
        spec["servicenow"] = servicenow
    return {"schema": "collector.profiles/v1", "default_profile": "alpha", "profiles": {"alpha": spec}}


class ServiceNowProfileTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)

    def test_profile_parses_allow_tables_queries_and_defaults(self) -> None:
        manifest = validate_profiles_payload(_payload(), instance_root=self.root)
        profile = manifest.profiles["alpha"]
        self.assertEqual(profile.servicenow_allow_tables, ("incident",))
        self.assertEqual(profile.servicenow_query("incident"), "priority<=2")
        self.assertIsNone(profile.servicenow_query("kb_knowledge"))
        self.assertFalse(profile.servicenow_include_drafts)
        self.assertEqual(profile.to_dict()["servicenow"]["allow_tables"], ["incident"])
        bare = _payload({})
        bare_profile = validate_profiles_payload(bare, instance_root=self.root).profiles["alpha"]
        self.assertEqual(bare_profile.servicenow_allow_tables, ())

    def test_profile_validation_fails_closed(self) -> None:
        bad_cases = {
            "unsupported table": {"allow_tables": ["sys_user"]},
            "table not a list": {"allow_tables": "incident"},
            "query for unlisted table": {"allow_tables": ["incident"], "queries": {"kb_knowledge": "a=1"}},
            "query with OR clause": {"allow_tables": ["incident"], "queries": {"incident": "a=1^ORb=2"}},
            "query with NQ": {"allow_tables": ["incident"], "queries": {"incident": "a=1^NQb=2"}},
            "empty query": {"allow_tables": ["incident"], "queries": {"incident": " "}},
            "drafts not bool": {"allow_tables": ["incident"], "include_drafts": "yes"},
            "query scoping a child table": {
                "allow_tables": ["incident", "sys_journal_field"],
                "queries": {"sys_journal_field": "element=comments"},
            },
            "cmdb table without classes": {"allow_tables": ["cmdb_ci"]},
            "cmdb class is a query fragment": {"allow_tables": ["cmdb_ci"], "cmdb_classes": ["a^ORb"]},
            "cmdb classes not a list": {"allow_tables": ["cmdb_ci"], "cmdb_classes": "cmdb_ci_server"},
        }
        for name, section in bad_cases.items():
            with self.subTest(name), self.assertRaises(ConfigError):
                validate_profiles_payload(_payload(section), instance_root=self.root)


class ServiceNowProfilePart2Tests(unittest.TestCase):
    def test_child_tables_and_cmdb_classes_are_explicit_profile_opt_ins(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            section = {
                "allow_tables": ["incident", "problem", "sys_journal_field", "sys_attachment", "cmdb_ci"],
                "cmdb_classes": ["cmdb_ci_server", "cmdb_ci_server", "cmdb_ci_appl"],
            }
            profile = validate_profiles_payload(_payload(section), instance_root=Path(tmp)).profiles["alpha"]
        self.assertEqual(profile.servicenow_child_tables, ("sys_journal_field", "sys_attachment"))
        self.assertEqual(profile.servicenow_collect_tables, ("incident", "problem", "cmdb_ci"))
        self.assertEqual(profile.servicenow_cmdb_classes, ("cmdb_ci_server", "cmdb_ci_appl"))
        self.assertEqual(profile.to_dict()["servicenow"]["cmdb_classes"], ["cmdb_ci_server", "cmdb_ci_appl"])


class ServiceNowConfigTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)

    def _env_file(self, text: str, mode: int = 0o600) -> Path:
        path = self.root / "servicenow.env"
        path.write_text(text, encoding="utf-8")
        path.chmod(mode)
        return path

    def test_credentials_load_only_from_private_files_or_environment(self) -> None:
        path = self._env_file(
            f"COLLECTOR_SERVICENOW_BASE={BASE}/\nCOLLECTOR_SERVICENOW_USER=svc\nCOLLECTOR_SERVICENOW_PASSWORD=synthetic\n"
        )
        cfg = load_servicenow_config(config_file=path, environ={})
        self.assertEqual((cfg["base_url"], cfg["user"]), (BASE, "svc"))
        with self.assertRaisesRegex(ConfigError, "0600"):
            load_servicenow_config(config_file=self._env_file("X=1\n", mode=0o644), environ={})
        env = {
            "COLLECTOR_SERVICENOW_BASE": BASE,
            "COLLECTOR_SERVICENOW_BEARER_TOKEN": "synthetic-token",
        }
        self.assertEqual(load_servicenow_config(environ=env)["bearer_token"], "synthetic-token")

    def test_missing_credentials_and_insecure_urls_are_refused(self) -> None:
        with self.assertRaisesRegex(ConfigError, "Missing ServiceNow"):
            load_servicenow_config(environ={"COLLECTOR_SERVICENOW_BASE": BASE, "COLLECTOR_SERVICENOW_USER": "svc"})
        insecure = {
            "COLLECTOR_SERVICENOW_BASE": "http://example.service-now.com",
            "COLLECTOR_SERVICENOW_BEARER_TOKEN": "t",
        }
        with self.assertRaisesRegex(ConfigError, "https"):
            load_servicenow_config(environ=insecure)
        loopback = {**insecure, "COLLECTOR_SERVICENOW_BASE": "http://127.0.0.1:8080"}
        self.assertEqual(load_servicenow_config(environ=loopback)["base_url"], "http://127.0.0.1:8080")


class ServiceNowCliTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.bucket = str(self.root / "bucket")
        self.fake = FakeServiceNow(
            {
                "incident": [make_incident(1, "2026-03-01 10:00:01"), make_incident(2, "2026-03-01 10:00:02")],
                "kb_knowledge": [make_kb(3, "2026-03-01 10:00:03")],
            }
        )
        client = ServiceNowClient(
            base_url=BASE, bearer_token="synthetic-token", opener=self.fake, sleeper=lambda _s: None
        )
        patcher = unittest.mock.patch("collector.cli._build_servicenow_client", return_value=client)
        patcher.start()
        self.addCleanup(patcher.stop)

    def call(self, argv: list[str], *, expect: int = 0) -> str:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = run(argv)
        self.assertEqual(rc, expect, err.getvalue())
        return out.getvalue() if expect == 0 else err.getvalue()

    def test_collect_get_and_search_without_a_profile(self) -> None:
        rows = json.loads(self.call(["servicenow", "collect", "incident", "--bucket", self.bucket]))
        self.assertEqual([r["created"] for r in rows], [True, True])
        self.assertEqual(rows[0]["record"], f"incident/{sid(1)}")
        self.assertEqual(rows[0]["upstream_version"], "1@2026-03-01T10:00:01Z")
        again = json.loads(self.call(["servicenow", "collect", "incident", "--bucket", self.bucket]))
        self.assertEqual([r["created"] for r in again], [False, False])
        listing = self.call(["servicenow", "search", "kb_knowledge"])
        self.assertIn(sid(3), listing)
        markdown = self.call(["servicenow", "get", "kb_knowledge", sid(3)])
        self.assertIn("# Synthetic article 3", markdown)

    def test_collect_child_tables_and_cmdb_classes_from_flags(self) -> None:
        inc = self.fake.tables["incident"][0]
        self.fake.tables["sys_journal_field"] = [
            make_journal(40, inc, "incident", "work_notes", "Synthetic note", "2026-03-01 09:00:00")
        ]
        self.fake.tables["cmdb_ci"] = [make_ci(41, "cmdb_ci_server", "2026-03-01 10:00:00")]
        rows = json.loads(
            self.call(
                ["servicenow", "collect", "incident", "--bucket", self.bucket, "--child-table", "sys_journal_field"]
            )
        )
        self.assertEqual({r["scan_completeness"] for r in rows}, {"complete"})
        kids = CollectorBucket(self.bucket).iter_receipts(connector="servicenow")[0]
        self.assertEqual(kids["metadata"]["child_status"], {"sys_journal_field": "complete"})
        self.assertIn("requires an explicit class allowlist", self.call(
            ["servicenow", "collect", "cmdb_ci", "--bucket", self.bucket], expect=1
        ))
        cmdb = json.loads(
            self.call(
                ["servicenow", "collect", "cmdb_ci", "--bucket", self.bucket, "--cmdb-class", "cmdb_ci_server"]
            )
        )
        self.assertEqual([r["record"] for r in cmdb], [f"cmdb_ci/{sid(41)}"])

    def test_unbounded_full_scan_reports_unobserved_records_and_bounded_scans_cannot(self) -> None:
        argv = ["servicenow", "collect", "incident", "--bucket", self.bucket]
        self.call(argv)
        gone = self.fake.tables["incident"].pop()
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            self.assertEqual(run(argv), 0)
        self.assertNotIn("unobserved", err.getvalue(), "a --max bounded scan cannot prove absence")
        err = io.StringIO()
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(err):
            self.assertEqual(run([*argv, "--all"]), 0)
        self.assertIn("unobserved in scope (not deleted)", err.getvalue())
        self.assertIn(gone["sys_id"], err.getvalue())
        self.assertEqual(len(CollectorBucket(self.bucket).iter_receipts(connector="servicenow")), 2)

    def test_profile_binds_tables_and_scopes_queries(self) -> None:
        cfg = self.root / "config"
        cfg.mkdir()
        manifest = cfg / "profiles.local.json"
        manifest.write_text(json.dumps(_payload()), encoding="utf-8")
        manifest.chmod(0o600)
        base = ["--root", str(self.root), "--profile", "alpha"]
        err = self.call(["servicenow", "search", "kb_knowledge", *base], expect=1)
        self.assertIn("not in allowed ServiceNow tables", err)
        self.assertEqual(self.fake.requests, [])
        self.call(["servicenow", "search", "incident", "--query", "state=2", *base])
        # Direct reads honor the profile query too: incident 1 has priority 3, outside priority<=2 scope.
        scoped = _payload({"allow_tables": ["incident"], "queries": {"incident": "priority<=2"}})
        manifest.write_text(json.dumps(scoped), encoding="utf-8")
        self.assertIn("not visible", self.call(["servicenow", "get", "incident", sid(1), *base], expect=1))
        self.assertIn(
            "not visible",
            self.call(["servicenow", "collect", "incident", "--sys-id", sid(1), *base], expect=1),
        )
        self.assertTrue(self.fake.queries[0].startswith("priority<=2^state=2^"), self.fake.queries[0])

    def test_sync_collects_each_allowed_table_with_profile_scope(self) -> None:
        cfg = self.root / "config"
        cfg.mkdir()
        manifest = cfg / "profiles.local.json"
        payload = _payload({"allow_tables": ["incident", "kb_knowledge"], "queries": {"incident": "priority<=3"}})
        manifest.write_text(json.dumps(payload), encoding="utf-8")
        manifest.chmod(0o600)
        argv = ["sync", "--root", str(self.root), "--profile", "alpha", "--connector", "servicenow"]
        summary = json.loads(self.call(argv))
        self.assertEqual(len(summary["servicenow"]), 3)
        self.assertTrue(all(r["created"] for r in summary["servicenow"]))
        self.assertTrue(any(q.startswith("priority<=3^") for q in self.fake.queries))
        self.assertTrue(any("workflow_state=published" in q for q in self.fake.queries))
        second = json.loads(self.call(argv))
        self.assertFalse(any(r["created"] for r in second["servicenow"]))
        self.assertEqual(os.environ.get("COLLECTOR_SERVICENOW_PASSWORD"), None)
        self.assertEqual(summary["servicenow_unobserved"], [])

    def _sync_profile_argv(self) -> list[str]:
        cfg = self.root / "config"
        cfg.mkdir(exist_ok=True)
        manifest = cfg / "profiles.local.json"
        manifest.write_text(json.dumps(_payload({"allow_tables": ["incident"]})), encoding="utf-8")
        manifest.chmod(0o600)
        return ["sync", "--root", str(self.root), "--profile", "alpha", "--connector", "servicenow"]

    def test_sync_lists_unobserved_records_found_by_a_complete_scan(self) -> None:
        argv = self._sync_profile_argv()
        self.assertEqual(json.loads(self.call(argv))["servicenow_unobserved"], [])
        gone = self.fake.tables["incident"].pop()
        # Only an unbounded scan proves absence; sync then keeps reporting the record until it reappears.
        self.call(["--root", str(self.root), "--profile", "alpha", "servicenow", "collect", "incident", "--all"])
        summary = json.loads(self.call(argv))
        self.assertEqual([r["upstream_id"] for r in summary["servicenow_unobserved"]], [f"incident/{gone['sys_id']}"])

    def test_sync_exits_nonzero_when_servicenow_receipts_are_partial(self) -> None:
        argv = self._sync_profile_argv()
        partial = StoredReceipt(
            receipt={
                "receipt_id": "r-synthetic",
                "origin": {"upstream_id": "incident/x", "upstream_version": "1"},
                "scan_completeness": "partial",
            },
            receipt_path=Path("synthetic"),
            created=True,
        )
        out, err = io.StringIO(), io.StringIO()
        with (
            unittest.mock.patch.object(
                ServiceNowClient, "collect_table_report", return_value=CollectReport(stored=[partial], unobserved=[])
            ),
            contextlib.redirect_stdout(out),
            contextlib.redirect_stderr(err),
        ):
            self.assertEqual(run(argv), 1, err.getvalue())
        self.assertEqual(json.loads(out.getvalue())["servicenow"][0]["scan_completeness"], "partial")


if __name__ == "__main__":
    unittest.main()
