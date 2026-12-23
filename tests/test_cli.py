"""End-to-end CLI smoke tests for collector subcommands."""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import unittest
import unittest.mock
from pathlib import Path

from collector.bucket import StoredReceipt
from collector.cli import run
from collector.cursors import CursorStore, ScopeCursor
from collector.handling import HandlingFloor


def _stored(completeness: str) -> list[StoredReceipt]:
    receipt = {
        "receipt_id": "r-synthetic",
        "origin": {"upstream_id": "SYN-1", "upstream_version": "1"},
        "scan_completeness": completeness,
    }
    return [StoredReceipt(receipt=receipt, receipt_path=Path("synthetic"), created=True)]


class SyncExitContractTests(unittest.TestCase):
    """`collector sync` exits 1 when any connector reports a partial scan (exit contract, see README)."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        cfg = self.root / "config"
        cfg.mkdir()
        path = cfg / "profiles.local.json"
        spec = {
            "audience": "synthetic-audience",
            "handling": {"source_scope": "internal", "cui": False, "markings": []},
            "bucket": ".local/bucket/alpha",
            "state_dir": ".local/state/alpha",
            "outbox_dir": ".local/outbox/alpha",
            "jira": {"allow_projects": ["SYN"], "jql_scopes": ["project = SYN"]},
            "confluence": {"allow_spaces": ["SYN"], "cql_scopes": ["space = SYN"]},
            "email": {"queries": ["label:synthetic"]},
        }
        path.write_text(json.dumps({"schema": "collector.profiles/v1", "profiles": {"alpha": spec}}))
        path.chmod(0o600)

    def _sync(self, connector: str, completeness: str) -> tuple[int, dict[str, object]]:
        client = unittest.mock.MagicMock()
        client.collect_jira_issues.return_value = _stored(completeness)
        client.collect_confluence.return_value = _stored(completeness)
        client.collect_messages.return_value = _stored(completeness)
        out = io.StringIO()
        with (
            unittest.mock.patch("collector.cli._build_atlassian_client", return_value=client),
            unittest.mock.patch("collector.cli._build_gmail_client", return_value=client),
            contextlib.redirect_stdout(out),
        ):
            rc = run(["sync", "--root", str(self.root), "--profile", "alpha", "--connector", connector])
        return rc, json.loads(out.getvalue())

    def test_partial_jira_confluence_and_gmail_runs_exit_nonzero(self) -> None:
        for connector in ("jira", "confluence", "email"):
            with self.subTest(connector=connector):
                self.assertEqual(self._sync(connector, "partial")[0], 1)
                rc, _ = self._sync(connector, "complete")
                self.assertEqual(rc, 0)


class CollectContextTests(unittest.TestCase):
    """`sync` and leaf `collect` hand each connector the same bucket, cursor store, and handling floor."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        (self.root / "config").mkdir()
        path = self.root / "config" / "profiles.local.json"
        spec = {
            "audience": "synthetic-audience",
            "handling": {"source_scope": "internal", "cui": True, "markings": ["SYN//FLOOR"]},
            "bucket": ".local/bucket/alpha",
            "state_dir": ".local/state/alpha",
            "outbox_dir": ".local/outbox/alpha",
            "jira": {"allow_projects": ["SYN"], "jql_scopes": ["project = SYN"]},
            "confluence": {"allow_spaces": ["SYN"], "cql_scopes": ["space = SYN"]},
            "email": {"queries": ["label:synthetic"]},
        }
        path.write_text(json.dumps({"schema": "collector.profiles/v1", "profiles": {"alpha": spec}}))
        path.chmod(0o600)

    def _call(self, argv: list[str], method: str, builder: str) -> dict[str, object]:
        client = unittest.mock.MagicMock()
        getattr(client, method).return_value = _stored("complete")
        with (
            unittest.mock.patch(f"collector.cli.{builder}", return_value=client),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            self.assertEqual(run([*argv, "--profile", "alpha", "--root", str(self.root)]), 0)
        return dict(getattr(client, method).call_args.kwargs) | {"bucket": getattr(client, method).call_args.args[0]}

    def test_sync_and_leaf_collect_share_floor_cursor_store_and_allowlists(self) -> None:
        cases = {
            "jira": (
                ["jira", "collect", "--jql", "project = SYN", "--incremental"],
                "collect_jira_issues",
                "_build_atlassian_client",
                "allow_projects",
            ),
            "confluence": (
                ["confluence", "collect", "--cql", "space = SYN", "--incremental"],
                "collect_confluence",
                "_build_atlassian_client",
                "allow_spaces",
            ),
            "email": (
                ["email", "collect", "--query", "label:synthetic", "--incremental"],
                "collect_messages",
                "_build_gmail_client",
                None,
            ),
        }
        for connector, (leaf, method, builder, allow) in cases.items():
            with self.subTest(connector=connector):
                synced = self._call(["sync", "--connector", connector], method, builder)
                leafed = self._call(leaf, method, builder)
                keys = [
                    "floor",
                    "include_attachments",
                    "incremental",
                    "full_rescan",
                    "overlap_seconds",
                    "profile",
                    *([allow] if allow else []),
                ]
                for key in keys:
                    self.assertEqual(synced[key], leafed[key], key)
                self.assertEqual(synced["floor"], HandlingFloor("internal", True, ("SYN//FLOOR",)))
                self.assertEqual(synced["bucket"].root, leafed["bucket"].root)
                self.assertEqual(synced["cursor_store"].state_path, leafed["cursor_store"].state_path)
                self.assertEqual(synced["profile"], "alpha")

    def test_leaf_collect_cannot_lower_the_profile_floor(self) -> None:
        got = self._call(
            ["jira", "collect", "--key", "SYN-1", "--marking", "SYN//EXTRA"],
            "collect_jira_issues",
            "_build_atlassian_client",
        )
        self.assertEqual(got["floor"], HandlingFloor("internal", True, ("SYN//FLOOR", "SYN//EXTRA")))


class LeafCollectInputTests(unittest.TestCase):
    """Leaf `collect` rejects an empty scope before any upstream call and honors flags in either position."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        (self.root / "config").mkdir()
        path = self.root / "config" / "profiles.local.json"
        profiles = {
            name: {
                "audience": "synthetic-audience",
                "handling": {"source_scope": "internal", "cui": False, "markings": []},
                "bucket": f".local/bucket/{name}",
                "state_dir": f".local/state/{name}",
                "outbox_dir": f".local/outbox/{name}",
                "jira": {"allow_projects": [name.upper()]},
            }
            for name in ("alpha", "beta")
        }
        path.write_text(json.dumps({"schema": "collector.profiles/v1", "profiles": profiles}))
        path.chmod(0o600)

    def _run(self, argv: list[str], builder: str, client: unittest.mock.MagicMock, env: dict[str, str] | None = None):
        out, err = io.StringIO(), io.StringIO()
        with (
            unittest.mock.patch(f"collector.cli.{builder}", return_value=client),
            unittest.mock.patch.dict("os.environ", env or {}),
            contextlib.redirect_stdout(out),
            contextlib.redirect_stderr(err),
        ):
            rc = run(argv)
        return rc, out.getvalue(), err.getvalue()

    def test_collect_without_a_scope_fails_before_calling_upstream(self) -> None:
        cases = (
            (["email", "collect"], "_build_gmail_client", "collect_messages"),
            (["jira", "collect"], "_build_atlassian_client", "collect_jira_issues"),
            (["confluence", "collect"], "_build_atlassian_client", "collect_confluence"),
        )
        for argv, builder, method in cases:
            with self.subTest(argv=argv):
                client = unittest.mock.MagicMock()
                rc, out, err = self._run([*argv, "--profile", "alpha", "--root", str(self.root)], builder, client)
                self.assertEqual((rc, out), (1, ""))
                self.assertIn("Specify --", err)
                getattr(client, method).assert_not_called()

    def test_profile_flag_before_or_after_the_subcommand_selects_the_same_profile(self) -> None:
        seen = []
        for argv in (
            ["--profile", "alpha", "--root", str(self.root), "jira", "collect", "--key", "ALPHA-1"],
            ["jira", "collect", "--key", "ALPHA-1", "--profile", "alpha", "--root", str(self.root)],
        ):
            client = unittest.mock.MagicMock()
            client.collect_jira_issues.return_value = _stored("complete")
            rc, out, _ = self._run(argv, "_build_atlassian_client", client)
            self.assertEqual(rc, 0)
            kwargs = client.collect_jira_issues.call_args.kwargs
            seen.append((kwargs["profile"], kwargs["allow_projects"], json.loads(out)))
        self.assertEqual(seen[0], seen[1])
        self.assertEqual(seen[0][:2], ("alpha", ("ALPHA",)))

    def test_explicit_profile_flag_wins_over_the_environment_profile(self) -> None:
        client = unittest.mock.MagicMock()
        client.collect_jira_issues.return_value = _stored("complete")
        argv = ["jira", "collect", "--key", "BETA-1", "--root", str(self.root)]
        rc, _, _ = self._run(
            [*argv, "--profile", "beta"], "_build_atlassian_client", client, {"COLLECTOR_PROFILE": "alpha"}
        )
        self.assertEqual(rc, 0)
        self.assertEqual(client.collect_jira_issues.call_args.kwargs["profile"], "beta")


class CliTests(unittest.TestCase):
    def _run_json(self, argv: list[str]) -> object:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = run(argv)
        self.assertEqual(rc, 0)
        return json.loads(out.getvalue())

    def test_cli_bucket_dropbox_export_and_verify_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bucket_dir = root / "bucket"
            inbox_dir = root / "inbox"
            drop_dir = root / "librarian-drop"
            inbox_dir.mkdir()
            (inbox_dir / "guide.md").write_text("# Operator Guide\nSteps.\n", encoding="utf-8")

            self._run_json(["bucket", "init", "--bucket", str(bucket_dir)])

            scan_data = self._run_json(["dropbox", "scan", str(inbox_dir), "--bucket", str(bucket_dir)])
            assert isinstance(scan_data, dict)
            self.assertEqual(len(scan_data["created_receipts"]), 1)

            exp_data = self._run_json(["export", "librarian-drop", "--bucket", str(bucket_dir), "--out", str(drop_dir)])
            assert isinstance(exp_data, dict)
            self.assertEqual(exp_data["exported_submissions"], 1)
            plain = json.loads(next(drop_dir.glob("*.submission.json")).read_text(encoding="utf-8"))
            self.assertNotIn("collector_receipt_id", plain)
            self.assertNotIn("upstream_id", plain["origin"])

            identity_dir = root / "librarian-drop-identity"
            self._run_json(
                [
                    "export",
                    "librarian-drop",
                    "--bucket",
                    str(bucket_dir),
                    "--out",
                    str(identity_dir),
                    "--receipt-identity",
                    "--consumer",
                    "identity-consumer",
                ]
            )
            with_identity = json.loads(next(identity_dir.glob("*.submission.json")).read_text(encoding="utf-8"))
            self.assertRegex(with_identity["collector_receipt_id"], r"^rcpt-[0-9a-f]{24}$")
            self.assertEqual(with_identity["origin"]["upstream_id"], "guide.md")

            verify_data = self._run_json(["bucket", "verify", "--bucket", str(bucket_dir)])
            assert isinstance(verify_data, dict)
            self.assertEqual(verify_data["receipts_verified"], 1)

            # `email eml-get` refuses symlinks cleanly via the shared regular-file guard.
            real_eml = root / "real.eml"
            real_eml.write_text("Subject: Hello\n\nBody\n", encoding="utf-8")
            sym_eml = root / "link.eml"
            sym_eml.symlink_to(real_eml)
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                rc = run(["email", "eml-get", str(sym_eml)])
            self.assertEqual(rc, 1)

    def test_cli_incremental_flags_and_status_reporting(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bucket_dir = root / "bucket"
            self._run_json(["bucket", "init", "--bucket", str(bucket_dir)])

            store = CursorStore(bucket_dir)
            store.save_cursor(
                ScopeCursor(
                    profile="default",
                    connector="jira",
                    scope_key="jql:project = PROJ",
                    watermark_updated_at="2026-12-09T12:00:00Z",
                    last_run_at="2026-12-09T12:05:00Z",
                    overlap_seconds=300,
                    last_batch_size=2,
                    last_created_count=2,
                    last_skipped_count=0,
                )
            )
            store.save_cursor(
                ScopeCursor(
                    profile="ops",
                    connector="confluence",
                    scope_key="space:ENG",
                    watermark_updated_at="2026-12-09T14:00:00Z",
                    last_run_at="2026-12-09T14:01:00Z",
                    overlap_seconds=300,
                    last_batch_size=1,
                    last_created_count=0,
                    last_skipped_count=1,
                )
            )

            status_all = self._run_json(["status", "--bucket", str(bucket_dir)])
            assert isinstance(status_all, dict)
            self.assertEqual(status_all["total_scopes"], 2)
            self.assertIsNotNone(status_all["scopes"][0]["lag_seconds"])

            status_filtered = self._run_json(
                ["status", "--bucket", str(bucket_dir), "--profile", "ops", "--connector", "confluence"]
            )
            assert isinstance(status_filtered, dict)
            self.assertEqual(status_filtered["total_scopes"], 1)
            self.assertEqual(status_filtered["scopes"][0]["scope_key"], "space:ENG")

            bucket_status = self._run_json(["bucket", "status", "--bucket", str(bucket_dir), "--connector", "jira"])
            assert isinstance(bucket_status, dict)
            self.assertEqual(bucket_status["total_scopes"], 1)
            self.assertEqual(bucket_status["scopes"][0]["connector"], "jira")

    def test_cli_changes_list_ack_and_material_only_exports(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bucket_dir = root / "bucket"
            inbox_dir = root / "inbox"
            drop_dir = root / "drop"
            inbox_dir.mkdir()

            (inbox_dir / "spec.md").write_text("# Spec v1\n", encoding="utf-8")
            self._run_json(["dropbox", "scan", str(inbox_dir), "--bucket", str(bucket_dir)])

            (inbox_dir / "spec.md").write_text("# Spec v2\n", encoding="utf-8")
            self._run_json(["dropbox", "scan", str(inbox_dir), "--bucket", str(bucket_dir)])

            changes_all = self._run_json(["changes", "list", "--bucket", str(bucket_dir), "--json"])
            assert isinstance(changes_all, list)
            self.assertEqual([c["seq"] for c in changes_all], [1, 2])
            self.assertEqual([c["classification"] for c in changes_all], ["initial", "material"])

            ack_res = self._run_json(
                ["changes", "ack", "--bucket", str(bucket_dir), "--consumer", "falcon-librarian", "--seq", "1"]
            )
            assert isinstance(ack_res, dict)
            self.assertEqual(ack_res["acked_seq"], 1)

            since_cursor = self._run_json(
                [
                    "changes",
                    "list",
                    "--bucket",
                    str(bucket_dir),
                    "--consumer",
                    "falcon-librarian",
                    "--material-only",
                    "--json",
                ]
            )
            assert isinstance(since_cursor, list)
            self.assertEqual([c["seq"] for c in since_cursor], [2])

            drop_res = self._run_json(
                [
                    "export",
                    "librarian-drop",
                    "--bucket",
                    str(bucket_dir),
                    "--out",
                    str(drop_dir),
                    "--consumer",
                    "falcon-librarian",
                    "--material-only",
                ]
            )
            assert isinstance(drop_res, dict)
            self.assertEqual(drop_res["exported_submissions"], 1)
            self.assertEqual(drop_res["acked_seq"], 2)


if __name__ == "__main__":
    unittest.main()
