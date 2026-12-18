"""Tests for the read-only ServiceNow Table API connector (synthetic fixtures only)."""

from __future__ import annotations

import json
import tempfile
import unittest
import urllib.parse
from pathlib import Path

from fake_servicenow import BASE, FakeServiceNow, make_incident, make_kb, sid

from collector.bucket import CollectorBucket, validate_receipt
from collector.connectors.servicenow import (
    ServiceNowClient,
    ServiceNowError,
    record_to_markdown,
    validate_encoded_query,
)
from collector.cursors import CursorStore
from collector.export import export_cohort_inbox, export_librarian_drop


def _client(fake: FakeServiceNow, sleeps: list[float] | None = None) -> ServiceNowClient:
    return ServiceNowClient(
        base_url=BASE,
        user="svc-reader",
        password="synthetic-password",
        opener=fake,
        sleeper=(sleeps.append if sleeps is not None else (lambda _s: None)),
    )


class ServiceNowScanTests(unittest.TestCase):
    def test_allow_tables_refuses_disallowed_and_empty_allowlists(self) -> None:
        fake = FakeServiceNow({"incident": [make_incident(1, "2026-03-01 10:00:00")]})
        client = _client(fake)
        with self.assertRaisesRegex(ServiceNowError, "not in allowed ServiceNow tables"):
            client.scan("incident", allow_tables=["kb_knowledge"])
        with self.assertRaisesRegex(ServiceNowError, "does not allow any ServiceNow tables"):
            client.scan("incident", allow_tables=[])
        with self.assertRaisesRegex(ServiceNowError, "Unsupported ServiceNow table"):
            client.scan("sys_user", allow_tables=["sys_user"])
        with self.assertRaisesRegex(ServiceNowError, "Invalid sys_id"):
            client.get_record("incident", "../x", allow_tables=["incident"])
        self.assertEqual(fake.requests, [], "no request may be sent for a refused table")

    def test_requests_are_get_only_raw_values_and_keyset_ordered(self) -> None:
        fake = FakeServiceNow({"incident": [make_incident(i, f"2026-03-01 10:00:0{i}") for i in range(1, 4)]})
        _client(fake).scan("incident", allow_tables=["incident"], page_size=10)
        self.assertTrue(fake.requests)
        for req in fake.requests:
            self.assertEqual(req.get_method(), "GET")
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(req.full_url).query)
            self.assertEqual(qs["sysparm_display_value"], ["false"])
            self.assertNotIn("sysparm_offset", qs)
            self.assertTrue(qs["sysparm_query"][0].endswith("ORDERBYsys_updated_on^ORDERBYsys_id"))

    def test_tied_timestamps_wider_than_a_page_are_all_collected_without_offsets(self) -> None:
        rows = [make_incident(i, "2026-03-01 10:00:00") for i in range(1, 26)]
        rows += [make_incident(100 + i, f"2026-03-01 10:00:{i:02d}") for i in range(1, 6)]
        fake = FakeServiceNow({"incident": rows})
        result = _client(fake).scan("incident", allow_tables=["incident"], page_size=10)
        got = [r["sys_id"] for r in result["rows"]]
        self.assertEqual(len(got), 30)
        self.assertEqual(len(set(got)), 30)
        stamp = {r["sys_id"]: r["sys_updated_on"] for r in rows}
        self.assertEqual(got, sorted(got, key=lambda s: (stamp[s], s)))
        self.assertTrue(result["envelope"]["complete"])
        self.assertTrue(all("sysparm_offset" not in r.full_url for r in fake.requests))
        self.assertTrue(any("sys_id>" in q for q in fake.queries), "tie-break page must use a sys_id keyset")

    def test_429_backs_off_and_halves_page_size_to_the_floor(self) -> None:
        rows = [make_incident(i, f"2026-03-01 10:{i // 60:02d}:{i % 60:02d}") for i in range(1, 31)]
        fake = FakeServiceNow({"incident": rows})
        fake.fail_with = lambda n: 429 if n <= 3 else None
        sleeps: list[float] = []
        result = _client(fake, sleeps).scan("incident", allow_tables=["incident"], page_size=80)
        self.assertEqual(len(result["rows"]), 30)
        self.assertEqual(fake.limits[0], 10, "page size halves 80 -> 40 -> 20 -> 10 and stays at the floor")
        self.assertEqual(result["envelope"]["rate_limited"], 3)
        self.assertEqual(result["envelope"]["final_page_size"], 10)
        self.assertEqual(sleeps, [1.0, 1.0, 1.0])

    def test_persistent_429_and_other_http_errors_fail_without_leaking_credentials(self) -> None:
        fake = FakeServiceNow({"incident": [make_incident(1, "2026-03-01 10:00:00")]})
        fake.fail_with = lambda n: 429
        with self.assertRaisesRegex(ServiceNowError, "rate limit persisted"):
            _client(fake).scan("incident", allow_tables=["incident"])
        fake = FakeServiceNow({"incident": []})
        fake.fail_with = lambda n: 401
        with self.assertRaises(ServiceNowError) as ctx:
            _client(fake).scan("incident", allow_tables=["incident"])
        self.assertNotIn("synthetic-password", str(ctx.exception))
        self.assertEqual(ctx.exception.status, 401)

    def test_acl_row_drop_is_detected_from_total_count(self) -> None:
        rows = [make_incident(i, f"2026-03-01 10:00:0{i}") for i in range(1, 5)]
        fake = FakeServiceNow({"incident": rows})
        fake.total_override = 5  # the instance reports 5 matching rows; the account can read only 4
        env = _client(fake).scan("incident", allow_tables=["incident"])["envelope"]
        self.assertFalse(env["complete"])
        self.assertIn("acl_row_drop_suspected", env["reason"])
        self.assertEqual((env["expected_count"], env["visible_count"]), (5, 4))

    def test_missing_total_count_cannot_prove_completeness(self) -> None:
        fake = FakeServiceNow({"incident": [make_incident(1, "2026-03-01 10:00:00")]})
        fake.omit_total = True
        env = _client(fake).scan("incident", allow_tables=["incident"])["envelope"]
        self.assertFalse(env["complete"])
        self.assertIn("total_count_unavailable", env["reason"])

    def test_kb_defaults_to_published_and_drafts_are_opt_in(self) -> None:
        rows = [
            make_kb(1, "2026-03-01 10:00:01"),
            make_kb(2, "2026-03-01 10:00:02", state="draft"),
        ]
        fake = FakeServiceNow({"kb_knowledge": rows})
        client = _client(fake)
        got = client.scan("kb_knowledge", allow_tables=["kb_knowledge"])["rows"]
        self.assertEqual([r["sys_id"] for r in got], [sid(1)])
        self.assertTrue(all("workflow_state=published" in q for q in fake.queries))
        with_drafts = client.scan("kb_knowledge", allow_tables=["kb_knowledge"], include_drafts=True)["rows"]
        self.assertEqual(len(with_drafts), 2)
        with self.assertRaisesRegex(ServiceNowError, "not visible"):
            client.get_record("kb_knowledge", sid(2), allow_tables=["kb_knowledge"])

    def test_non_utc_or_missing_timestamps_are_refused(self) -> None:
        fake = FakeServiceNow({"incident": [make_incident(1, "03/01/2026 10:00 AM")]})
        with self.assertRaisesRegex(ServiceNowError, "non-UTC sys_updated_on"):
            _client(fake).scan("incident", allow_tables=["incident"])

    def test_encoded_query_guard(self) -> None:
        self.assertEqual(validate_encoded_query("priority=1^state!=7"), "priority=1^state!=7")
        for bad in ("a=1^NQb=2", "a=1^ORb=2", "a=1^ORDERBYname", "a=1^^b=2", "a=1^EQ", "a=\x001", "x" * 2001):
            with self.assertRaises(ServiceNowError, msg=bad):
                validate_encoded_query(bad)


class ServiceNowCollectTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.bucket = CollectorBucket(self.root / "bucket")

    def test_incident_receipt_provenance_and_renditions(self) -> None:
        fake = FakeServiceNow({"incident": [make_incident(1, "2026-03-01 10:00:00", mod=4)]})
        stored = _client(fake).collect_table_report(self.bucket, "incident", allow_tables=["incident"]).stored
        self.assertEqual(len(stored), 1)
        receipt = validate_receipt(stored[0].receipt)
        origin = receipt["origin"]
        self.assertEqual(origin["connector"], "servicenow")
        self.assertEqual(origin["instance"], BASE)
        self.assertEqual(origin["upstream_id"], f"incident/{sid(1)}")
        self.assertEqual(origin["upstream_version"], "4@2026-03-01T10:00:00Z")
        self.assertEqual(receipt["scan_completeness"], "complete")
        self.assertEqual([r["role"] for r in receipt["renditions"]], ["structured-record"])
        record = json.loads(self.bucket.read_blob(receipt["renditions"][0]).decode())
        self.assertEqual(record["table"], "incident")
        self.assertEqual(record["fields"]["short_description"], "Synthetic incident 1")
        self.assertEqual(receipt["metadata"]["visibility"]["acl_check"], "x-total-count")
        self.assertEqual(self.bucket.verify()["receipts_verified"], 1)

    def test_recollecting_unchanged_records_is_idempotent_and_updates_create_new_receipts(self) -> None:
        rows = [make_incident(1, "2026-03-01 10:00:00"), make_incident(2, "2026-03-01 10:00:01")]
        fake = FakeServiceNow({"incident": rows})
        client = _client(fake)
        first = client.collect_table_report(self.bucket, "incident", allow_tables=["incident"]).stored
        self.assertEqual([s.created for s in first], [True, True])
        again = client.collect_table_report(self.bucket, "incident", allow_tables=["incident"]).stored
        self.assertEqual([s.created for s in again], [False, False])
        self.assertEqual([s.receipt["receipt_id"] for s in again], [s.receipt["receipt_id"] for s in first])

        fake.tables["incident"][0] = make_incident(1, "2026-03-02 09:00:00", mod=2, state="6")
        third = client.collect_table_report(self.bucket, "incident", allow_tables=["incident"]).stored
        created = {s.receipt["origin"]["upstream_id"]: s.created for s in third}
        self.assertEqual(created, {f"incident/{sid(1)}": True, f"incident/{sid(2)}": False})

    def test_partial_visibility_marks_receipts_partial_and_never_advances_the_cursor(self) -> None:
        fake = FakeServiceNow({"incident": [make_incident(1, "2026-03-01 10:00:00")]})
        fake.total_override = 2
        store = CursorStore(self.bucket)
        stored = _client(fake).collect_table_report(
            self.bucket, "incident", allow_tables=["incident"], incremental=True, cursor_store=store, profile="p"
        ).stored
        self.assertEqual(stored[0].receipt["scan_completeness"], "partial")
        self.assertIn("acl_row_drop_suspected", stored[0].receipt["metadata"]["errors"][0])
        cursor = next(iter(store.load().values()))
        self.assertEqual((cursor.status, cursor.watermark_updated_at), ("partial", None))

        fake.total_override = None
        healed = _client(fake).collect_table_report(self.bucket, "incident", allow_tables=["incident"]).stored
        self.assertEqual(healed[0].receipt["scan_completeness"], "complete")
        self.assertTrue(healed[0].created)

    def test_incremental_collection_resumes_from_the_watermark_with_overlap(self) -> None:
        rows = [make_incident(i, f"2026-03-01 10:00:0{i}") for i in range(1, 4)]
        fake = FakeServiceNow({"incident": rows})
        client = _client(fake)
        store = CursorStore(self.bucket)
        kwargs = {"allow_tables": ["incident"], "incremental": True, "cursor_store": store, "profile": "p"}
        client.collect_table_report(self.bucket, "incident", **kwargs)
        cursor = next(iter(store.load().values()))
        self.assertEqual(cursor.watermark_updated_at, "2026-03-01T10:00:03Z")

        fake.tables["incident"].append(make_incident(9, "2026-03-01 11:00:00"))
        fake.queries.clear()
        stored = client.collect_table_report(self.bucket, "incident", **kwargs).stored
        self.assertIn("sys_updated_on>=2026-03-01 09:55:03", fake.queries[0], "watermark minus the 300 s overlap")
        self.assertEqual(sorted(s.created for s in stored), [False, False, False, True][-len(stored) :])
        self.assertEqual(sum(1 for s in stored if s.created), 1)

    def test_bounded_incremental_runs_drain_a_tie_wider_than_the_limit(self) -> None:
        rows = [make_incident(i, "2026-03-01 10:00:00") for i in range(1, 8)]
        fake = FakeServiceNow({"incident": rows})
        client = _client(fake)
        store = CursorStore(self.bucket)
        seen: set[str] = set()
        for _ in range(10):
            stored = client.collect_table_report(
                self.bucket,
                "incident",
                allow_tables=["incident"],
                incremental=True,
                cursor_store=store,
                profile="p",
                limit=3,
                page_size=10,
            ).stored
            seen.update(s.receipt["origin"]["upstream_id"] for s in stored)
            if len(seen) == 7:
                break
        self.assertEqual(len(seen), 7, "every tied record is eventually collected")

    def test_bounded_scan_without_total_count_is_partial_and_holds_the_cursor(self) -> None:
        rows = [make_incident(i, f"2026-03-01 10:00:0{i}") for i in range(1, 6)]
        fake = FakeServiceNow({"incident": rows})
        fake.omit_total = True
        store = CursorStore(self.bucket)
        stored = _client(fake).collect_table_report(
            self.bucket,
            "incident",
            allow_tables=["incident"],
            incremental=True,
            cursor_store=store,
            profile="p",
            limit=2,
        ).stored
        self.assertEqual(len(stored), 2)
        self.assertEqual({s.receipt["scan_completeness"] for s in stored}, {"partial"})
        self.assertIsNone(next(iter(store.load().values())).watermark_updated_at)

    def test_direct_reads_apply_the_profile_query_scope(self) -> None:
        low = make_incident(1, "2026-03-01 10:00:00", priority="1")
        high = make_incident(2, "2026-03-01 10:00:01", priority="3")
        fake = FakeServiceNow({"incident": [low, high]})
        client = _client(fake)
        self.assertEqual(client.get_record("incident", sid(1), query="priority<=2")["sys_id"], sid(1))
        with self.assertRaisesRegex(ServiceNowError, "not visible within the configured incident scope"):
            client.get_record("incident", sid(2), query="priority<=2")
        with self.assertRaisesRegex(ServiceNowError, "not visible"):
            client.collect_table_report(
                self.bucket, "incident", sys_ids=[sid(2)], query="priority<=2", allow_tables=["incident"]
            )
        self.assertEqual(client.get_record("incident", sid(2))["sys_id"], sid(2))

    def test_kb_article_records_version_and_clean_markdown(self) -> None:
        fake = FakeServiceNow({"kb_knowledge": [make_kb(1, "2026-03-01 10:00:00", version="2.1")]})
        stored = _client(fake).collect_table_report(self.bucket, "kb_knowledge", allow_tables=["kb_knowledge"]).stored
        receipt = stored[0].receipt
        self.assertEqual(receipt["metadata"]["kb_version"], "2.1")
        self.assertEqual(receipt["metadata"]["workflow_state"], "published")
        roles = {r["role"]: r for r in receipt["renditions"]}
        self.assertEqual(set(roles), {"markdown", "structured-record"})
        markdown = self.bucket.read_blob(roles["markdown"]).decode()
        self.assertIn("# Synthetic article 1", markdown)
        self.assertIn("Knowledge version: 2.1", markdown)
        self.assertIn("Restart the synthetic service 1.", markdown)
        self.assertIn("- One", markdown)
        self.assertNotIn("<p>", markdown)

    def test_kb_markdown_is_staged_for_the_librarian_but_incident_json_is_not(self) -> None:
        fake = FakeServiceNow(
            {
                "kb_knowledge": [make_kb(1, "2026-03-01 10:00:00")],
                "incident": [make_incident(2, "2026-03-01 10:00:01")],
            }
        )
        client = _client(fake)
        client.collect_table_report(self.bucket, "kb_knowledge", allow_tables=["kb_knowledge", "incident"])
        client.collect_table_report(self.bucket, "incident", allow_tables=["kb_knowledge", "incident"])
        drop = self.root / "drop"
        result = export_librarian_drop(self.bucket, drop)
        self.assertEqual(result["exported_submissions"], 1)
        staged = [p.name for p in drop.iterdir() if p.name.endswith(".md")]
        self.assertEqual(len(staged), 1)
        inbox = self.root / "inbox"
        export_cohort_inbox(self.bucket, inbox)
        names = [p.name for p in inbox.rglob("*") if p.is_file()]
        self.assertTrue(any(n.endswith(".md") for n in names))
        self.assertFalse(any(n.endswith(".json") for n in names), names)

    def test_collect_by_sys_id_uses_direct_get_and_honors_the_allowlist(self) -> None:
        fake = FakeServiceNow({"incident": [make_incident(1, "2026-03-01 10:00:00")]})
        client = _client(fake)
        report = client.collect_table_report(self.bucket, "incident", sys_ids=[sid(1)], allow_tables=["incident"])
        stored = report.stored
        self.assertEqual(len(stored), 1)
        with self.assertRaisesRegex(ServiceNowError, "not in allowed"):
            client.collect_table_report(self.bucket, "incident", sys_ids=[sid(1)], allow_tables=["kb_knowledge"])

    def test_client_has_no_write_methods_and_requires_credentials(self) -> None:
        with self.assertRaisesRegex(ServiceNowError, "credentials"):
            ServiceNowClient(base_url=BASE)
        public = {n for n in dir(ServiceNowClient) if not n.startswith("_")}
        self.assertFalse(public & {"post", "put", "patch", "delete", "create", "update", "upload"})

    def test_markdown_handles_incident_without_description(self) -> None:
        row = make_incident(1, "2026-03-01 10:00:00", description="")
        self.assertIn("_(no description)_", record_to_markdown("incident", row, instance=BASE))


if __name__ == "__main__":
    unittest.main()
