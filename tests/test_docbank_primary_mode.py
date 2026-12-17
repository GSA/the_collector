"""`collector export docbank --primary-mode original`: selection, identity and fail-closed state (synthetic only).

Runs against the in-process synthetic vault in every test run and against the pinned scratch daemon when
COLLECTOR_DOCBANK_BIN is set (see docs/docbank-publish.md). Kept apart from the shared scenario suite on purpose.
"""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import unittest
from typing import Any

import test_docbank_contract as contract
from docbank_scenarios import CONSUMER, INTERNAL, PARENT, RESTRICTED_CUI, DocbankScenarios, _profile
from fake_docbank import FakeDocbank

from collector.bucket import AttachmentInput, BucketError, RenditionInput, StoredReceipt
from collector.changes import load_consumer_state
from collector.cli import run
from collector.docbank_primary import select_primary
from collector.docbank_publish import PublishError, load_publish_state, plan_files, recorded_primary_mode
from collector.instance import HandlingFloor

JSON_BYTES = b'{"key": "SYN-1", "summary": "synthetic structured body"}\n'
MD_BYTES = b"# SYN-1\n\nSynthetic markdown rendition, different bytes.\n"


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


# The shared suite's fixtures without its scenarios, so they are not re-run here.
_Fixtures = type(
    "_Fixtures", (), {k: v for k, v in vars(DocbankScenarios).items() if not k.startswith(("test_", "__"))}
)


class PrimaryModeScenarios(_Fixtures):
    """The shared fixtures plus the primary-mode scenarios."""

    # -- fixtures --------------------------------------------------------------------------------------------
    def json_with_markdown(self, upstream_id: str = "SYN-1", version: str = "1", **kw: Any) -> StoredReceipt:
        return self.bucket.record(
            connector="jira",
            origin_kind="declared-remote",
            system="jira",
            instance="https://synthetic.example.test",
            upstream_id=upstream_id,
            upstream_version=version,
            locator=f"https://synthetic.example.test/browse/{upstream_id}",
            artifact_bytes=kw.pop("json_bytes", JSON_BYTES),
            artifact_filename=f"{upstream_id}.json",
            artifact_mime="application/json",
            renditions=[
                RenditionInput(
                    role="markdown",
                    data=kw.pop("md_bytes", MD_BYTES),
                    filename=f"{upstream_id}.md",
                    mime="text/markdown",
                )
            ],
            attachments=kw.pop("attachments", []),
            handling=kw.pop("handling", INTERNAL),
            scan_completeness=kw.pop("completeness", "complete"),
            observed_at="2026-12-09T10:00:00Z",
        )

    def structured_only(self, upstream_id: str = "REC-1", data: bytes = b'{"sys_id": "0001"}\n') -> StoredReceipt:
        return self.bucket.record(
            connector="servicenow",
            origin_kind="declared-remote",
            system="servicenow",
            instance="https://synthetic.service-now.example.test",
            upstream_id=upstream_id,
            upstream_version="1@2026-12-09T12:00:00Z",
            locator=f"https://synthetic.service-now.example.test/{upstream_id}",
            artifact_bytes=data,
            artifact_filename=f"{upstream_id}.json",
            artifact_mime="application/json",
            renditions=[
                RenditionInput(
                    role="structured-record",
                    data=data,
                    filename=f"{upstream_id}.record.json",
                    mime="application/json",
                )
            ],
            handling=INTERNAL,
        )

    def binary(self, upstream_id: str = "BIN-1", data: bytes = b"\x00\x01\x02synthetic\xff") -> StoredReceipt:
        return self.bucket.record(
            connector="human-dropbox",
            origin_kind="local-path",
            system="alpha-dropbox",
            instance=None,
            upstream_id=upstream_id,
            upstream_version=None,
            locator=upstream_id,
            artifact_bytes=data,
            artifact_filename="blob.bin",
            artifact_mime="application/octet-stream",
            handling=INTERNAL,
        )

    def node_hash(self, receipt: StoredReceipt, tag: str = "primary") -> str:
        client = self.client()
        node = client.get_node(self.facts(receipt, tag)[0]["node_id"])
        assert node is not None
        return node.blob_hash or ""

    def state_files(self, consumer: str = CONSUMER) -> dict[str, Any]:
        return {k: v["files"] for k, v in load_publish_state(self.bucket, consumer)["items"].items()}

    # -- selection and identity ------------------------------------------------------------------------------
    def test_default_mode_still_publishes_the_markdown_rendition_of_json(self) -> None:
        stored = self.json_with_markdown()
        result = self.publish()
        self.assertEqual((result["created"], result["blocked"]), (1, []))
        self.assertNotIn("primary_mode", result)
        self.assertEqual(self.node_hash(stored), _sha(MD_BYTES))
        self.assertNotIn("primary_mode", load_publish_state(self.bucket, CONSUMER))
        self.assertEqual(recorded_primary_mode(load_publish_state(self.bucket, CONSUMER)), "prose")

    def test_original_mode_publishes_the_json_artifact_with_its_own_identity(self) -> None:
        stored = self.json_with_markdown()
        client = self.client()
        result = self.publish(client, primary_mode="original")
        self.assertEqual((result["created"], result["blocked"], result["primary_mode"]), (1, [], "original"))
        self.assertEqual(self.node_hash(stored), _sha(JSON_BYTES))
        spec = plan_files(stored.receipt, PARENT, 0, "original")[0]
        self.assertTrue(spec.path.endswith("/SYN-1.json"))
        node = self.client().node_at(spec.path)
        self.assertEqual(node.blob_hash, stored.receipt["artifact"]["sha256"])
        self.assertEqual(spec.ref["mime"], "application/json")
        self.assertEqual(spec.ref["byte_length"], len(JSON_BYTES))
        fact = self.facts(stored)[0]
        self.assertEqual(fact["original_path"], stored.receipt["origin"]["locator"])
        entry = next(iter(self.state_files().values()))["primary"]
        self.assertEqual(entry["sha256"], _sha(JSON_BYTES))
        self.assertEqual(recorded_primary_mode(load_publish_state(self.bucket, CONSUMER)), "original")
        adopted = [(s.tag, s.ref["sha256"]) for s in plan_files(stored.receipt, PARENT, 0, "original")]
        self.assertEqual(adopted, [("primary", entry["sha256"])])

    def test_structured_only_json_is_skipped_by_default_and_published_in_original_mode(self) -> None:
        stored = self.structured_only()
        client = self.client()
        default = self.publish(client)
        self.assertEqual((default["skipped_no_files"], default["created"], client.writes), (1, 0, []))
        self.assertEqual(self.facts(stored), [])
        result = self.publish(consumer="original-vault", primary_mode="original")
        self.assertEqual((result["created"], result["skipped_no_files"], result["blocked"]), (1, 0, []))
        self.assertEqual(self.node_hash(stored), _sha(b'{"sys_id": "0001"}\n'))

    def test_binary_and_plain_markdown_are_identical_in_both_modes(self) -> None:
        binary = self.binary()
        plain = self.doc("SYN-2", "1", b"# plain\n")
        for receipt in (binary, plain):
            self.assertEqual(
                [(s.tag, s.path, s.ref["sha256"]) for s in plan_files(receipt.receipt, PARENT)],
                [(s.tag, s.path, s.ref["sha256"]) for s in plan_files(receipt.receipt, PARENT, 0, "original")],
            )
        self.publish(primary_mode="original")
        self.assertEqual(self.node_hash(binary), _sha(b"\x00\x01\x02synthetic\xff"))
        self.assertEqual(self.node_hash(plain), _sha(b"# plain\n"))

    def test_attachments_keep_their_tags_paths_and_bytes(self) -> None:
        stored = self.json_with_markdown(
            attachments=[
                AttachmentInput("att-1", "one.txt", b"first\n", "text/plain"),
                AttachmentInput("att-1", "two.txt", b"second\n", "text/plain"),
            ]
        )
        default = [(s.tag, s.path, s.original_path) for s in plan_files(stored.receipt, PARENT)]
        original = [(s.tag, s.path, s.original_path) for s in plan_files(stored.receipt, PARENT, 0, "original")]
        self.assertEqual(default[1:], original[1:])
        self.assertEqual(len(original), 3)
        result = self.publish(primary_mode="original")
        self.assertEqual((result["created"], result["blocked"]), (3, []))
        files = next(iter(self.state_files().values()))
        self.assertEqual(len({f["node_id"] for f in files.values()}), 3)
        self.assertEqual(files["primary"]["sha256"], _sha(JSON_BYTES))

    def test_partial_receipts_are_skipped_and_prohibited_receipts_publish_nothing(self) -> None:
        self.json_with_markdown("SYN-1", completeness="partial")
        client = self.client()
        result = self.publish(client, primary_mode="original")
        self.assertEqual((result["skipped_partial"], result["created"], client.writes), (1, 0, []))
        self.json_with_markdown("SYN-2", handling=RESTRICTED_CUI)
        self.doc("SYN-3", "1", b"fine\n")
        with self.assertRaises(PublishError):
            self.publish(client, primary_mode="original")
        self.assertEqual(client.writes, [])
        self.assertEqual(load_consumer_state(self.bucket, CONSUMER)["acked_seq"], 1)

    def test_unretained_blobs_are_never_selected(self) -> None:
        stored = self.json_with_markdown()
        receipt = json.loads(json.dumps(stored.receipt))
        receipt["artifact"]["retained"] = False
        self.assertIsNone(select_primary(receipt, "original"))
        self.assertEqual(select_primary(receipt, "prose")["sha256"], _sha(MD_BYTES))
        receipt["renditions"][0]["retained"] = False
        self.assertIsNone(select_primary(receipt, "prose"))
        with self.assertRaises(BucketError):
            select_primary(receipt, "everything")

    # -- one primary mode per consumer -----------------------------------------------------------------------
    def test_original_mode_rerun_and_new_revision_use_the_same_node(self) -> None:
        first = self.json_with_markdown(version="1")
        self.publish(primary_mode="original")
        again = self.client()
        self.publish(again, primary_mode="original")
        self.assertEqual(again.writes, [])
        second = self.json_with_markdown(version="2", json_bytes=b'{"key": "SYN-1", "v": 2}\n')
        result = self.publish(primary_mode="original")
        self.assertEqual((result["revised"], result["created"], result["blocked"]), (1, 0, []))
        self.assertEqual(self.facts(first)[0]["node_id"], self.facts(second)[0]["node_id"])
        self.assertEqual(self.node_hash(second), _sha(b'{"key": "SYN-1", "v": 2}\n'))

    def test_switching_the_mode_of_a_consumer_is_refused_before_any_write(self) -> None:
        self.json_with_markdown()
        self.publish()
        self.json_with_markdown(version="2", md_bytes=b"# v2\n")
        client = self.client()
        with self.assertRaisesRegex(PublishError, "--primary-mode prose, not original"):
            self.publish(client, primary_mode="original")
        self.assertEqual(client.writes, [])
        self.assertEqual(load_consumer_state(self.bucket, CONSUMER)["acked_seq"], 1)
        self.publish(consumer="other-vault", primary_mode="original")
        with self.assertRaisesRegex(PublishError, "--primary-mode original, not prose"):
            self.publish(client, consumer="other-vault")

    def test_a_new_consumer_on_a_target_holding_prose_bytes_is_blocked_not_overwritten(self) -> None:
        stored = self.json_with_markdown()
        self.publish()
        client = self.client()
        result = self.publish(client, consumer="original-vault", primary_mode="original", dry_run=True)
        self.assertEqual(len(result["blocked"]), 1)
        self.assertIn("conflicting primary-file identity", result["blocked"][0]["reason"])
        result = self.publish(client, consumer="original-vault", primary_mode="original")
        self.assertEqual((len(result["blocked"]), result["created"], client.writes), (1, 0, []))
        self.assertNotIn("acked_seq", result)
        self.assertEqual(load_consumer_state(self.bucket, "original-vault")["acked_seq"], 0)
        self.assertEqual(self.node_hash(stored), _sha(MD_BYTES))

    def test_a_revision_never_continues_a_node_published_under_another_mode(self) -> None:
        first = self.json_with_markdown(version="1")
        self.publish()
        self.json_with_markdown(version="2", json_bytes=b'{"v": 2}\n')
        client = self.client()
        result = self.publish(client, consumer="original-vault", primary_mode="original")
        self.assertEqual([b["tag"] for b in result["blocked"]], ["primary"])
        self.assertIn("another primary mode", result["blocked"][0]["reason"])
        self.assertEqual(client.writes, [])
        self.assertEqual(self.node_hash(first), _sha(MD_BYTES))

    def test_a_prose_revision_never_replaces_structured_only_json_published_in_original_mode(self) -> None:
        first = self.structured_only("REC-1", b'{"v": 1}\n')
        self.publish(primary_mode="original")
        self.bucket.record(
            connector="servicenow",
            origin_kind="declared-remote",
            system="servicenow",
            instance="https://synthetic.service-now.example.test",
            upstream_id="REC-1",
            upstream_version="2@2026-12-10T12:00:00Z",
            locator="https://synthetic.service-now.example.test/REC-1",
            artifact_bytes=b'{"v": 2}\n',
            artifact_filename="REC-1.json",
            artifact_mime="application/json",
            renditions=[RenditionInput(role="markdown", data=b"# v2\n", filename="REC-1.md", mime="text/markdown")],
            handling=INTERNAL,
        )
        client = self.client()
        result = self.publish(client, consumer="prose-vault")
        self.assertEqual([b["tag"] for b in result["blocked"]], ["primary"])
        self.assertEqual(client.writes, [])
        self.assertNotIn("acked_seq", result)
        self.assertEqual(load_consumer_state(self.bucket, "prose-vault")["acked_seq"], 0)
        self.assertEqual(self.node_hash(first), _sha(b'{"v": 1}\n'))

    def test_recorded_state_with_other_bytes_blocks_instead_of_settling(self) -> None:
        stored = self.json_with_markdown()
        self.publish(primary_mode="original")
        path = self.bucket.root / "state" / "docbank-publish" / f"{CONSUMER}.json"
        state = json.loads(path.read_text())
        next(iter(state["items"].values()))["files"]["primary"]["sha256"] = _sha(MD_BYTES)
        path.write_text(json.dumps(state))
        client = self.client()
        result = self.publish(client, primary_mode="original", from_seq=1, to_seq=1)
        self.assertEqual(len(result["blocked"]), 1)
        self.assertEqual(client.writes, [])
        self.assertEqual(self.node_hash(stored), _sha(JSON_BYTES))

    def test_a_held_item_is_released_later_with_the_original_bytes(self) -> None:
        stored = self.json_with_markdown("SYN-9", handling=RESTRICTED_CUI)
        held = self.publish(primary_mode="original", on_policy_violation="hold")
        self.assertEqual((held["held"], held["created"], held["primary_mode"]), (1, 0, "original"))
        self.assertEqual(self.facts(stored), [])
        self.profiles["alpha"] = _profile("restricted", True, ("CUI//SP-SYN",))
        self._write_profiles()
        released = self.publish(
            primary_mode="original",
            on_policy_violation="hold",
            target_floor=HandlingFloor("restricted", True, ("CUI//SP-SYN",)),
        )
        self.assertEqual((released["created"], released["held"], released["holds_released"]), (1, 0, 1))
        self.assertEqual(self.node_hash(stored), _sha(JSON_BYTES))

    def test_dry_run_in_original_mode_writes_nothing_and_moves_no_cursor(self) -> None:
        self.json_with_markdown()
        client = self.client()
        result = self.publish(client, primary_mode="original", dry_run=True)
        self.assertEqual([a["action"] for a in result["actions"]], ["create"])
        self.assertTrue(result["actions"][0]["path"].endswith("/SYN-1.json"))
        self.assertEqual(client.writes, [])
        self.assertEqual(load_consumer_state(self.bucket, CONSUMER)["acked_seq"], 0)
        self.assertFalse((self.bucket.root / "state" / "docbank-publish" / f"{CONSUMER}.json").exists())


class FakeVaultPrimaryModeTests(PrimaryModeScenarios, unittest.TestCase):
    def fresh_vault(self) -> None:
        self.vault = FakeDocbank().start()
        self.addCleanup(self.vault.stop)
        self.vault_url, self.vault_key = self.vault.url, self.vault.api_key

    def trash(self, node_id: int) -> None:  # pragma: no cover - not used by these scenarios
        self.vault.trash(node_id)

    def test_cli_plumbs_primary_mode_and_rejects_unknown_values(self) -> None:
        stored = self.json_with_markdown()
        key = self.root / "docbank.key"
        key.write_text(self.vault_key + "\n")
        key.chmod(0o600)
        argv = [
            "export", "docbank", "--root", str(self.root), "--profile", "alpha", "--consumer", "cli-vault",
            "--url", self.vault_url, "--api-key-file", str(key), "--target-source-scope", "internal",
        ]  # fmt: skip
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(run([*argv, "--primary-mode", "original"]), 0)
        report = json.loads(out.getvalue())
        self.assertEqual((report["created"], report["primary_mode"]), (1, "original"))
        self.assertEqual(self.node_hash(stored), _sha(JSON_BYTES))
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            run([*argv, "--primary-mode", "everything"])
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
            code = run(argv)  # the default mode against original-mode state fails closed
        self.assertNotEqual(code, 0)


@unittest.skipUnless(contract.BINARY, "set COLLECTOR_DOCBANK_BIN to a binary from scripts/build_scratch_docbank.py")
class PinnedDaemonPrimaryModeTests(PrimaryModeScenarios, unittest.TestCase):
    fresh_vault = contract.PinnedDocbankContractTests.fresh_vault
    _wait_for_address = staticmethod(contract.PinnedDocbankContractTests._wait_for_address)
    _stop = staticmethod(contract.PinnedDocbankContractTests._stop)
    trash = contract.PinnedDocbankContractTests.trash


if __name__ == "__main__":
    unittest.main()
