"""collector.batch/v1 evidence batches: all revisions, byte-identical replay, recovery, and fail-closed checks."""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from typing import Any

from schema_check import schema_errors

from collector.bucket import BucketError, CollectorBucket, RenditionInput
from collector.changes import ack_consumer, load_consumer_state
from collector.cli import run
from collector.evidence_batch import BatchError, export_evidence_batch, upstream_effective_at
from collector.instance import resolve_profile

SCHEMA = json.loads(
    (Path(__file__).resolve().parent.parent / "schemas" / "collector-batch-v1.schema.json").read_text(encoding="utf-8")
)
INTERNAL = {"cui": False, "markings": [], "detected_banner": None, "source_scope": "internal"}
CONSUMER = "synthetic-librarian"


def _profile(name: str, *, source_scope: str = "internal", cui: bool = False, markings: tuple[str, ...] = ()) -> dict:
    return {
        "audience": f"{name}-audience",
        "handling": {"source_scope": source_scope, "cui": cui, "markings": list(markings)},
        "bucket": f".local/bucket/{name}",
        "state_dir": f".local/state/{name}",
        "outbox_dir": f".local/outbox/{name}",
        "dropbox": {"paths": [f"drops/{name}"], "system": f"{name}-dropbox"},
    }


class EvidenceBatchTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.profiles = {"alpha": _profile("alpha"), "beta": _profile("beta")}
        self._write_profiles()
        self.profile = resolve_profile("alpha", instance_root=self.root)
        self.bucket = CollectorBucket(self.profile.bucket_dir)

    def _write_profiles(self) -> None:
        cfg = self.root / "config" / "profiles.local.json"
        cfg.parent.mkdir(parents=True, exist_ok=True)
        cfg.write_text(json.dumps({"schema": "collector.profiles/v1", "profiles": self.profiles}), encoding="utf-8")
        cfg.chmod(0o600)

    def _ticket(
        self,
        version: str,
        *,
        classification: str | None = None,
        status: str = "Open",
        handling: dict[str, Any] | None = None,
        key: str = "SYN-1",
        completeness: str = "complete",
    ) -> Any:
        body = json.dumps({"key": key, "status": status}).encode()
        meta = {"diff": {"classification": classification}} if classification else None
        return self.bucket.record(
            connector="jira",
            origin_kind="declared-remote",
            system="jira",
            instance="https://synthetic.example.test",
            upstream_id=key,
            upstream_version=version,
            locator=f"https://synthetic.example.test/browse/{key}",
            artifact_bytes=body,
            artifact_filename=f"{key}.json",
            artifact_mime="application/json",
            renditions=[
                RenditionInput(
                    role="normalized-ticket", data=body + b"\n", filename=f"{key}.ticket.json", mime="application/json"
                )
            ],
            handling=handling or INTERNAL,
            metadata=meta,
            scan_completeness=completeness,
            observed_at="2026-12-09T10:00:00Z",
        )

    def _cmdb(self, version: str, ci: str = "ci-synth-01", record: str | None = None) -> Any:
        body = json.dumps({"sys_id": ci, "rev": version, "record": record}).encode()
        return self.bucket.record(
            connector="servicenow",
            origin_kind="declared-remote",
            system="servicenow",
            instance="https://synthetic.service-now.example.test",
            upstream_id=f"cmdb_ci:{ci}",
            upstream_version=version,
            locator=f"https://synthetic.service-now.example.test/cmdb_ci/{ci}",
            artifact_bytes=body,
            artifact_filename=f"{ci}.json",
            artifact_mime="application/json",
            renditions=[
                RenditionInput(
                    role="structured-record", data=body, filename=f"{ci}.record.json", mime="application/json"
                )
            ],
            handling=INTERNAL,
            observed_at="2026-12-09T11:00:00Z",
        )

    def _stage(self, name: str = "batch", **kwargs: Any) -> dict[str, Any]:
        return export_evidence_batch(
            self.bucket, self.profile.outbox_dir / name, profile=self.profile, consumer=CONSUMER, **kwargs
        )

    def _manifest(self, name: str = "batch") -> dict[str, Any]:
        return json.loads((self.profile.outbox_dir / name / "batch.json").read_text(encoding="utf-8"))

    def test_batch_carries_every_revision_with_digests_and_correction_chain(self) -> None:
        v1 = self._ticket("2026-12-09T09:00:00.000+0000")
        v2 = self._ticket("2026-12-09T09:30:00.000+0000", classification="trivial", status="Open")
        v3 = self._ticket("2026-12-09T09:45:00.000+0000", classification="material", status="Done")
        cmdb = self._cmdb("1@2026-12-09T08:00:00Z")

        result = self._stage()
        self.assertTrue(result["staged"])
        self.assertEqual((result["from_seq"], result["to_seq"], result["events"]), (1, 4, 4))
        manifest = self._manifest()
        self.assertEqual(schema_errors(manifest, SCHEMA), [])
        self.assertEqual(manifest["profile"], "alpha")
        self.assertEqual(manifest["audience"], "alpha-audience")
        self.assertEqual(manifest["consumer"], CONSUMER)
        self.assertEqual(manifest["handling_floor"], self.profile.handling.to_dict())
        self.assertEqual(manifest["producer"]["collector_id"], self.bucket.collector_id())

        events = manifest["events"]
        self.assertEqual([e["classification"] for e in events], ["initial", "trivial", "material", "initial"])
        self.assertEqual(
            [e["correction_of"] for e in events],
            [None, v1.receipt["receipt_id"], v2.receipt["receipt_id"], None],
        )
        self.assertEqual(events[2]["receipt_id"], v3.receipt["receipt_id"])
        self.assertEqual(events[0]["upstream_effective_at"], "2026-12-09T09:00:00Z")
        self.assertEqual(events[0]["observed_at"], "2026-12-09T10:00:00Z")
        self.assertEqual(events[3]["upstream_effective_at"], "2026-12-09T08:00:00Z")
        roles = {f["role"] for f in events[3]["files"]}
        self.assertEqual(roles, {"artifact", "rendition:structured-record"})
        for event in events:
            for entry in event["files"]:
                staged = self.profile.outbox_dir / "batch" / entry["path"]
                self.assertEqual(hashlib.sha256(staged.read_bytes()).hexdigest(), entry["sha256"])
        self.assertEqual(cmdb.receipt["receipt_id"], events[3]["receipt_id"])

    def test_replay_is_byte_identical_and_does_not_touch_consumer_state(self) -> None:
        self._ticket("2026-12-09T09:00:00.000+0000")
        self._ticket("2026-12-09T09:30:00.000+0000", classification="trivial", status="Blocked")
        first = self._stage("one")
        manifest_one = (self.profile.outbox_dir / "one" / "batch.json").read_bytes()
        self.assertFalse((self.bucket.consumers_dir / f"{CONSUMER}.json").exists())
        again = self._stage("one")
        other = self._stage("two")
        self.assertEqual((self.profile.outbox_dir / "one" / "batch.json").read_bytes(), manifest_one)
        self.assertEqual((self.profile.outbox_dir / "two" / "batch.json").read_bytes(), manifest_one)
        self.assertEqual(first["batch_id"], again["batch_id"])
        self.assertEqual(first["batch_id"], other["batch_id"])
        self.assertEqual(load_consumer_state(self.bucket, CONSUMER)["acked_seq"], 0)
        self.assertFalse((self.bucket.consumers_dir / f"{CONSUMER}.json").exists())

    def test_interrupted_consumer_recovers_without_losing_events(self) -> None:
        self._ticket("2026-12-09T09:00:00.000+0000")
        self._ticket("2026-12-09T09:30:00.000+0000", status="Done")
        first = self._stage()
        self.assertEqual((first["from_seq"], first["to_seq"]), (1, 2))
        # The consumer crashed after registering only seq 1, so it acknowledged 1 and nothing more.
        ack_consumer(self.bucket, CONSUMER, 1)
        self._ticket("2026-12-09T10:30:00.000+0000", status="Reopened")
        resumed = self._stage("resume")
        self.assertEqual((resumed["from_seq"], resumed["to_seq"]), (2, 3))
        self.assertEqual([e["seq"] for e in self._manifest("resume")["events"]], [2, 3])
        # Explicit replay of the original window still reproduces the first batch exactly.
        replay = self._stage("replay", from_seq=1, to_seq=2)
        self.assertEqual(replay["batch_id"], first["batch_id"])
        self.assertEqual(
            (self.profile.outbox_dir / "replay" / "batch.json").read_bytes(),
            (self.profile.outbox_dir / "batch" / "batch.json").read_bytes(),
        )
        # Fully caught up: nothing to stage and no manifest written.
        ack_consumer(self.bucket, CONSUMER, 3)
        idle = self._stage("idle")
        self.assertFalse(idle["staged"])
        self.assertFalse((self.profile.outbox_dir / "idle").exists())

    def test_window_validation(self) -> None:
        self._ticket("2026-12-09T09:00:00.000+0000")
        with self.assertRaisesRegex(BatchError, "beyond the highest"):
            self._stage(to_seq=9)
        with self.assertRaisesRegex(BatchError, "beyond the highest"):
            self._stage(from_seq=5)
        with self.assertRaisesRegex(BatchError, "positive integer"):
            self._stage(from_seq=0)
        self._ticket("2026-12-09T09:30:00.000+0000", status="Done")
        with self.assertRaisesRegex(BatchError, "greater than"):
            self._stage(from_seq=2, to_seq=1)

    def _assert_fails_closed_keeping_prior_batch(self, pattern: str, **kwargs: Any) -> None:
        before = (self.profile.outbox_dir / "batch" / "batch.json").read_bytes()
        with self.assertRaisesRegex(BucketError, pattern):
            self._stage(**kwargs)
        self.assertEqual((self.profile.outbox_dir / "batch" / "batch.json").read_bytes(), before)

    def test_missing_and_tampered_blobs_fail_closed(self) -> None:
        self._ticket("2026-12-09T09:00:00.000+0000")
        self._stage()
        stored = self._ticket("2026-12-09T09:30:00.000+0000", status="Done")
        blob = self.bucket.root / stored.receipt["artifact"]["blob_path"]
        original = blob.read_bytes()

        blob.write_bytes(original.replace(b"Done", b"Open"))
        self._assert_fails_closed_keeping_prior_batch("Integrity mismatch")
        blob.unlink()
        self._assert_fails_closed_keeping_prior_batch("Missing or unsafe blob")
        blob.write_bytes(original)
        self.assertTrue(self._stage()["staged"])

    def test_tampered_staged_copy_is_repaired_on_restage(self) -> None:
        self._ticket("2026-12-09T09:00:00.000+0000")
        self._stage()
        staged = next(p for p in sorted((self.profile.outbox_dir / "batch" / "blobs").rglob("*")) if p.is_file())
        good = staged.read_bytes()
        staged.write_bytes(b"tampered")
        self._stage()
        self.assertEqual(staged.read_bytes(), good)

    def test_handling_stronger_than_profile_floor_fails_closed(self) -> None:
        self._ticket("2026-12-09T09:00:00.000+0000")
        self._stage()
        restricted = dict(INTERNAL, source_scope="restricted")
        self._ticket("2026-12-09T09:30:00.000+0000", status="Done", handling=restricted)
        self._assert_fails_closed_keeping_prior_batch("source_scope 'restricted' is stronger")

    def test_cui_and_markings_stronger_than_floor_fail_closed(self) -> None:
        self._ticket("2026-12-09T09:00:00.000+0000")
        self._stage()
        self._ticket(
            "2026-12-09T09:30:00.000+0000",
            status="Done",
            handling=dict(INTERNAL, cui=True, markings=["CUI//SP-PRVCY"]),
        )
        self._assert_fails_closed_keeping_prior_batch("CUI handling is stronger")

        self.profiles["alpha"] = _profile("alpha", cui=True)
        self._write_profiles()
        self.profile = resolve_profile("alpha", instance_root=self.root)
        self._assert_fails_closed_keeping_prior_batch("markings not covered")

        self.profiles["alpha"] = _profile("alpha", cui=True, markings=("CUI//SP-PRVCY",))
        self._write_profiles()
        self.profile = resolve_profile("alpha", instance_root=self.root)
        self.assertTrue(self._stage()["staged"])

    def test_destination_must_be_inside_outbox_and_outside_bucket(self) -> None:
        self._ticket("2026-12-09T09:00:00.000+0000")
        self._cmdb("1@2026-12-09T08:00:00Z")
        blobs = sorted(p for p in self.bucket.root.rglob("*") if p.is_file() and "blobs" in p.parts)
        for bad in (self.bucket.root, self.bucket.root / "blobs", self.root / "elsewhere"):
            with self.assertRaisesRegex(BatchError, "outbox_dir|overlap"):
                export_evidence_batch(self.bucket, bad, profile=self.profile, consumer=CONSUMER, to_seq=1)
        self.assertEqual(blobs, sorted(p for p in self.bucket.root.rglob("*") if p.is_file() and "blobs" in p.parts))
        self.assertFalse((self.root / "elsewhere").exists())

    def test_altered_feed_event_disagreeing_with_receipt_fails_closed(self) -> None:
        self._ticket("2026-12-09T09:00:00.000+0000")
        self._stage()
        before = (self.profile.outbox_dir / "batch" / "batch.json").read_bytes()
        feed = self.bucket.changes_path
        original = feed.read_text(encoding="utf-8")
        for old, new in (
            ("2026-12-09T09:00:00.000+0000", "2026-12-09T09:59:00.000+0000"),
            ("https://synthetic.example.test/browse/SYN-1", "https://synthetic.example.test/browse/SYN-2"),
        ):
            feed.write_text(original.replace(old, new), encoding="utf-8")
            with self.assertRaisesRegex(BatchError, "does not match receipt"):
                self._stage()
            self.assertEqual((self.profile.outbox_dir / "batch" / "batch.json").read_bytes(), before)
        feed.write_text(original, encoding="utf-8")
        self.assertTrue(self._stage()["staged"])

    def test_inconsistent_byte_length_on_deduplicated_blob_fails_closed(self) -> None:
        stored = self._ticket("2026-12-09T09:00:00.000+0000")
        receipt_path = self.bucket.receipts_dir / f"{stored.receipt['receipt_id']}.json"
        doc = json.loads(receipt_path.read_text(encoding="utf-8"))
        # Make the rendition share the artifact's digest, then misstate only the artifact's length.
        doc["renditions"][0] = {**doc["artifact"], "role": "normalized-ticket"}
        doc["artifact"]["byte_length"] += 1
        receipt_path.write_text(json.dumps(doc), encoding="utf-8")
        with self.assertRaisesRegex(BucketError, "Integrity mismatch"):
            self._stage()
        self.assertFalse((self.profile.outbox_dir / "batch").exists())

    def test_concurrent_stagings_to_one_destination_keep_the_published_blobs(self) -> None:
        import threading

        self._ticket("2026-12-09T09:00:00.000+0000")
        self._cmdb("1@2026-12-09T08:00:00Z")
        dest = self.profile.outbox_dir / "shared"
        errors: list[BaseException] = []

        def worker(window: tuple[int, int]) -> None:
            try:
                bucket = CollectorBucket(self.profile.bucket_dir)
                for _ in range(15):
                    export_evidence_batch(
                        bucket, dest, profile=self.profile, consumer=CONSUMER, from_seq=window[0], to_seq=window[1]
                    )
            except BaseException as exc:  # noqa: BLE001 - surfaced after join
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(w,)) for w in ((1, 1), (2, 2))]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        manifest = json.loads((dest / "batch.json").read_text(encoding="utf-8"))
        for event in manifest["events"]:
            for entry in event["files"]:
                self.assertEqual(hashlib.sha256((dest / entry["path"]).read_bytes()).hexdigest(), entry["sha256"])

    def test_profile_mismatch_fails_closed(self) -> None:
        self._ticket("2026-12-09T09:00:00.000+0000")
        beta = resolve_profile("beta", instance_root=self.root)
        with self.assertRaisesRegex(BatchError, "does not belong to profile"):
            export_evidence_batch(self.bucket, self.profile.outbox_dir / "wrong", profile=beta, consumer=CONSUMER)
        self.assertFalse((self.profile.outbox_dir / "wrong").exists())

        # A bucket whose published manifest names a different profile is refused too.
        (self.bucket.root / "index").mkdir(parents=True, exist_ok=True)
        (self.bucket.root / "index" / "manifest.json").write_text(json.dumps({"profile": "beta"}), encoding="utf-8")
        with self.assertRaisesRegex(BatchError, "belongs to profile 'beta'"):
            self._stage("manifest-mismatch")

    def test_partial_scan_marks_batch_and_event_partial(self) -> None:
        self._ticket("2026-12-09T09:00:00.000+0000", completeness="partial")
        self._stage()
        manifest = self._manifest()
        self.assertEqual(manifest["scan_completeness"], "partial")
        self.assertEqual(manifest["events"][0]["scan_completeness"], "partial")

    def test_connector_filter_and_invalid_consumer(self) -> None:
        self._ticket("2026-12-09T09:00:00.000+0000")
        self._cmdb("1@2026-12-09T08:00:00Z")
        self._stage(connector="servicenow")
        self.assertEqual([e["origin"]["connector"] for e in self._manifest()["events"]], ["servicenow"])
        with self.assertRaisesRegex(BucketError, "Invalid consumer"):
            export_evidence_batch(self.bucket, self.profile.outbox_dir / "bad", profile=self.profile, consumer="../x")

    def test_restage_prunes_blobs_no_longer_referenced(self) -> None:
        self._ticket("2026-12-09T09:00:00.000+0000")
        self._cmdb("1@2026-12-09T08:00:00Z")
        self._stage()
        both = sum(1 for p in (self.profile.outbox_dir / "batch" / "blobs").rglob("*") if p.is_file())
        res = self._stage(connector="servicenow")
        left = sum(1 for p in (self.profile.outbox_dir / "batch" / "blobs").rglob("*") if p.is_file())
        self.assertLess(left, both)
        self.assertEqual(res["pruned_blobs"], both - left)

    def test_upstream_effective_at_never_guesses(self) -> None:
        sn = {"connector": "servicenow"}
        self.assertEqual(upstream_effective_at(sn, "3@2026-12-09T12:00:00Z"), "2026-12-09T12:00:00Z")
        self.assertEqual(
            upstream_effective_at({"connector": "jira"}, "2026-12-09T12:00:00.000+0000"), "2026-12-09T12:00:00Z"
        )
        self.assertIsNone(upstream_effective_at({"connector": "confluence"}, "7"))
        self.assertIsNone(upstream_effective_at({"connector": "jira"}, "not-a-time"))
        self.assertIsNone(upstream_effective_at(sn, None))

    def _cli(self, *argv: str, expect: int = 0) -> Any:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = run(["--root", str(self.root), *argv])
        self.assertEqual(rc, expect, err.getvalue())
        return json.loads(out.getvalue()) if expect == 0 else err.getvalue()

    def test_cli_stages_into_profile_outbox_and_requires_profile(self) -> None:
        self._ticket("2026-12-09T09:00:00.000+0000")
        res = self._cli("export", "evidence-batch", "--profile", "alpha", "--consumer", CONSUMER)
        self.assertEqual(Path(res["batch_dir"]), self.profile.outbox_dir / "evidence-batch")
        self.assertTrue((self.profile.outbox_dir / "evidence-batch" / "batch.json").is_file())
        self.assertEqual(
            self._cli("changes", "list", "--profile", "alpha", "--consumer", CONSUMER, "--json")[0]["seq"], 1
        )
        err = self._cli(
            "export",
            "evidence-batch",
            "--bucket",
            str(self.bucket.root),
            "--consumer",
            CONSUMER,
            "--out",
            str(self.root / "x"),
            expect=1,
        )
        self.assertIn("requires --profile", err)
        err = self._cli(
            "export",
            "evidence-batch",
            "--profile",
            "alpha",
            "--consumer",
            CONSUMER,
            "--out",
            str(self.root / "elsewhere"),
            expect=1,
        )
        self.assertIn("outbox_dir", err)
        # Staging through the CLI never acknowledges.
        self.assertEqual(
            self._cli("changes", "ack", "--profile", "alpha", "--consumer", CONSUMER, "--seq", "1")["acked_seq"], 1
        )
        idle = self._cli("export", "evidence-batch", "--profile", "alpha", "--consumer", CONSUMER)
        self.assertFalse(idle["staged"])


if __name__ == "__main__":
    unittest.main()
