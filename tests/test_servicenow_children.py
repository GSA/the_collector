"""ServiceNow part 2: child records, problem/change_request, CMDB topology (synthetic fixtures only)."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from typing import Any

from fake_servicenow import (
    BASE,
    FakeServiceNow,
    make_approval,
    make_attachment_row,
    make_change,
    make_ci,
    make_incident,
    make_journal,
    make_problem,
    make_rel,
    sid,
)

from collector.bucket import CollectorBucket, validate_receipt
from collector.connectors.servicenow import ServiceNowClient, ServiceNowError
from collector.cursors import CursorStore
from collector.export import export_cohort_inbox, export_librarian_drop
from collector.handling import HandlingFloor

CHILDREN = ("sys_journal_field", "sysapproval_approver", "sys_attachment")
ALLOW = ("incident", "problem", "change_request", "cmdb_ci", "cmdb_rel_ci", *CHILDREN)
T0, T1 = "2026-03-01 09:00:00", "2026-03-01 09:30:00"
PDF = b"%PDF-1.4 synthetic attachment bytes"


def _client(fake: FakeServiceNow) -> ServiceNowClient:
    return ServiceNowClient(base_url=BASE, bearer_token="synthetic-token", opener=fake, sleeper=lambda _s: None)


class ChildFixture(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.bucket = CollectorBucket(self.root / "bucket")
        self.inc = make_incident(1, "2026-03-01 10:00:00")
        self.fake = FakeServiceNow(
            {
                "incident": [self.inc],
                "sys_journal_field": [
                    make_journal(10, self.inc, "incident", "comments", "Synthetic customer comment", T0),
                    make_journal(11, self.inc, "incident", "work_notes", "Synthetic internal note", T1),
                ],
                "sysapproval_approver": [],
                "sys_attachment": [],
            }
        )
        self.client = _client(self.fake)

    def collect(self, table: str = "incident", **kw: Any) -> list[Any]:
        kw.setdefault("allow_tables", ALLOW)
        kw.setdefault("child_tables", CHILDREN)
        return self.client.collect_table_report(self.bucket, table, floor=HandlingFloor("internal"), **kw).stored

    def children(self, stored: Any) -> dict[str, Any]:
        rend = next(r for r in stored.receipt["renditions"] if r["role"] == "structured-record")
        return json.loads(self.bucket.read_blob(rend))["children"]


class ChildRecordTests(ChildFixture):
    def test_empty_children_are_complete_and_distinct_from_denied(self) -> None:
        self.fake.tables["sys_journal_field"].clear()
        (stored,) = self.collect()
        self.assertEqual(stored.receipt["scan_completeness"], "complete")
        kids = self.children(stored)
        self.assertEqual(kids["journals"], [])
        self.assertEqual(kids["status"]["sys_journal_field"], {"status": "complete"})

    def test_journals_and_approvals_are_captured_in_the_structured_record(self) -> None:
        self.fake.tables["sysapproval_approver"].append(make_approval(20, self.inc, "requested", "2026-03-01 09:40:00"))
        (stored,) = self.collect()
        kids = self.children(stored)
        self.assertEqual([j["element"] for j in kids["journals"]], ["comments", "work_notes"])
        self.assertEqual(kids["journals"][1]["value"], "Synthetic internal note")
        self.assertEqual(kids["approvals"][0]["state"], "requested")
        self.assertEqual(stored.receipt["scan_completeness"], "complete")
        validate_receipt(stored.receipt)

    def test_denied_work_notes_make_the_receipt_partial_and_hold_the_cursor(self) -> None:
        self.fake.denied.add("sys_journal_field")
        store = CursorStore(self.bucket)
        (stored,) = self.collect(incremental=True, cursor_store=store)
        self.assertEqual(stored.receipt["scan_completeness"], "partial")
        self.assertEqual(self.children(stored)["status"]["sys_journal_field"]["status"], "denied")
        self.assertTrue(stored.receipt["metadata"]["errors"])
        held = store.get_cursor("servicenow", self._scope_key(), profile="default")
        self.assertTrue(held is None or held.watermark_updated_at is None)
        # Access returns: the next run replaces the partial receipt with a complete one.
        self.fake.denied.clear()
        (again,) = self.collect(incremental=True, cursor_store=store)
        self.assertEqual(again.receipt["scan_completeness"], "complete")
        self.assertTrue(again.created)
        cursor = store.get_cursor("servicenow", self._scope_key(), profile="default")
        self.assertEqual(cursor.watermark_updated_at, "2026-03-01T10:00:00Z")

    def _scope_key(self) -> str:
        return self.client.cursor_scope_key("incident", child_tables=CHILDREN)

    def test_silently_hidden_journal_rows_are_incomplete(self) -> None:
        self.fake.hidden.add(sid(11))
        self.fake.count_hidden = True
        (stored,) = self.collect()
        self.assertEqual(stored.receipt["scan_completeness"], "partial")
        status = self.children(stored)["status"]["sys_journal_field"]
        self.assertEqual(status["status"], "incomplete")
        self.assertIn("acl_row_drop_suspected", status["reason"])

    def test_journal_only_update_records_a_material_comment_change(self) -> None:
        (first,) = self.collect()
        self.fake.tables["sys_journal_field"].append(
            make_journal(12, self.inc, "incident", "comments", "Synthetic follow-up", "2026-03-01 10:05:00")
        )
        (second,) = self.collect()  # the parent row is untouched; only a journal entry was added
        self.assertTrue(second.created)
        self.assertEqual(first.receipt["origin"]["upstream_version"], second.receipt["origin"]["upstream_version"])
        self.assertEqual(second.diff["classification"], "material")
        self.assertEqual(second.diff["added_comments_count"], 1)
        self.assertIn("comments", second.diff["changed_fields"])
        (third,) = self.collect()
        self.assertFalse(third.created, "unchanged children are a preflight hit")

    def test_attachment_bytes_are_downloaded_and_verified(self) -> None:
        row = make_attachment_row(30, self.inc, "incident", "synthetic.pdf", PDF)
        self.fake.tables["sys_attachment"].append(row)
        self.fake.files[sid(30)] = PDF
        (stored,) = self.collect()
        (att,) = stored.receipt["attachments"]
        self.assertEqual((att["attachment_id"], att["byte_length"]), (sid(30), len(PDF)))
        self.assertEqual(self.bucket.read_blob(att), PDF)
        meta = self.children(stored)["attachments"][0]
        self.assertEqual(meta["sha256"], att["sha256"])
        self.assertEqual(stored.receipt["scan_completeness"], "complete")

    def test_attachment_only_update_is_material_without_a_parent_change(self) -> None:
        (first,) = self.collect()
        self.fake.tables["sys_attachment"].append(make_attachment_row(31, self.inc, "incident", "synthetic.pdf", PDF))
        self.fake.files[sid(31)] = PDF
        (second,) = self.collect()
        self.assertTrue(second.created)
        self.assertEqual(second.diff["classification"], "material")
        self.assertEqual(second.diff["attachments_delta"]["added"], [sid(31)])
        self.assertEqual(first.receipt["origin"]["upstream_version"], second.receipt["origin"]["upstream_version"])

    def test_attachment_integrity_failures_make_the_receipt_partial(self) -> None:
        self.fake.tables["sys_attachment"].append(make_attachment_row(32, self.inc, "incident", "bad.pdf", PDF))
        self.fake.files[sid(32)] = PDF + b"tampered"  # wrong length and digest
        (stored,) = self.collect()
        self.assertEqual(stored.receipt["scan_completeness"], "partial")
        self.assertEqual(stored.receipt["attachments"], [])
        self.assertIn("integrity", " ".join(stored.receipt["metadata"]["errors"]))
        self.assertEqual(self.children(stored)["status"]["sys_attachment"]["status"], "incomplete")

    def test_attachment_download_denied_is_partial(self) -> None:
        self.fake.tables["sys_attachment"].append(make_attachment_row(33, self.inc, "incident", "x.pdf", PDF))
        (stored,) = self.collect()  # no bytes served: the file endpoint answers 403
        self.assertEqual(stored.receipt["scan_completeness"], "partial")

    def test_incremental_run_discovers_a_parent_whose_only_change_is_a_child(self) -> None:
        store = CursorStore(self.bucket)
        self.collect(incremental=True, cursor_store=store)
        self.fake.tables["sys_attachment"].append(
            make_attachment_row(34, self.inc, "incident", "late.pdf", PDF, updated="2026-03-02 08:00:00")
        )
        self.fake.files[sid(34)] = PDF
        (stored,) = self.collect(incremental=True, cursor_store=store)
        self.assertTrue(stored.created)
        self.assertEqual([a["attachment_id"] for a in stored.receipt["attachments"]], [sid(34)])
        self.assertTrue(all(r.get_method() == "GET" for r in self.fake.requests))

    def test_unverifiable_attachment_metadata_is_incomplete(self) -> None:
        for n, mask in ((35, {"hash": ""}), (36, {"size_bytes": ""}), (37, {"hash": "not-a-sha256"})):
            with self.subTest(mask=mask):
                self.fake.tables["sys_attachment"][:] = [
                    make_attachment_row(n, self.inc, "incident", "masked.pdf", PDF, **mask)
                ]
                self.fake.files[sid(n)] = PDF
                (stored,) = self.collect(sys_ids=[sid(1)])
                self.assertEqual(stored.receipt["scan_completeness"], "partial")
                self.assertEqual(stored.receipt["attachments"], [])
                self.assertIn("integrity metadata unavailable", " ".join(stored.receipt["metadata"]["errors"]))

    def test_throttled_parent_lookup_never_drops_tickets_with_child_changes(self) -> None:
        incidents = [make_incident(100 + i, "2026-03-01 08:00:00") for i in range(1, 31)]
        self.fake.tables["incident"] = [self.inc, *incidents]
        store = CursorStore(self.bucket)
        self.collect(incremental=True, cursor_store=store, page_size=10)
        for i, parent in enumerate(incidents):
            row = make_attachment_row(200 + i, parent, "incident", f"f{i}.pdf", PDF, updated="2026-03-02 08:00:00")
            self.fake.tables["sys_attachment"].append(row)
            self.fake.files[row["sys_id"]] = PDF
        self.fake.tables["incident"].append(make_incident(999, "2026-03-03 00:00:00"))  # newer parent moves the cursor
        throttled = {"on": False, "calls": 0}

        def fail(n: int) -> int | None:
            query = self.fake.queries[-1] if self.fake.queries else ""
            throttled["calls"] += 1
            hit = "sys_idIN" in query and throttled["calls"] % 5 == 0
            throttled["hits"] = throttled.get("hits", 0) + int(hit)
            return 429 if hit else None

        self.fake.fail_with = fail
        stored = self.collect(incremental=True, cursor_store=store, page_size=10)
        self.assertGreater(throttled.get("hits", 0), 0, "the lookup must actually be throttled")
        got = {s.receipt["origin"]["upstream_id"] for s in stored if s.receipt["attachments"]}
        self.assertEqual(got, {f"incident/{p['sys_id']}" for p in incidents})

    def test_children_are_opt_in_and_only_for_ticket_tables(self) -> None:
        before = len(self.fake.requests)
        (stored,) = self.collect(child_tables=())
        self.assertNotIn("children", json.loads(self.bucket.read_blob(stored.receipt["renditions"][0])))
        self.assertEqual({urlpath(r) for r in self.fake.requests[before:]}, {"/api/now/table/incident"})
        with self.assertRaisesRegex(ServiceNowError, "child table"):
            self.collect(child_tables=("incident",))
        with self.assertRaisesRegex(ServiceNowError, "not in allowed"):
            self.collect(allow_tables=("incident",))
        with self.assertRaisesRegex(ServiceNowError, "Unsupported ServiceNow table"):
            self.client.scan("sys_journal_field", allow_tables=ALLOW)


def urlpath(req: Any) -> str:
    from urllib.parse import urlparse

    return urlparse(req.full_url).path


class ItsmMaterialityTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.bucket = CollectorBucket(Path(self._tmp.name) / "bucket")

    def run_table(self, table: str, make: Any) -> None:
        fake = FakeServiceNow({table: [make(1, "2026-03-01 10:00:00")]})
        client = _client(fake)
        (first,) = client.collect_table_report(
            self.bucket, table, allow_tables=[table], floor=HandlingFloor("internal")
        ).stored
        self.assertEqual(first.receipt["origin"]["upstream_id"], f"{table}/{sid(1)}")
        self.assertEqual(first.diff["classification"], "initial")
        fake.tables[table][0].update(sys_updated_on="2026-03-01 11:00:00", sys_mod_count="2")
        (noise,) = client.collect_table_report(
            self.bucket, table, allow_tables=[table], floor=HandlingFloor("internal")
        ).stored
        self.assertEqual(noise.diff["classification"], "trivial", noise.diff)
        fake.tables[table][0].update(sys_updated_on="2026-03-01 12:00:00", sys_mod_count="3", priority="1")
        (real,) = client.collect_table_report(
            self.bucket, table, allow_tables=[table], floor=HandlingFloor("internal")
        ).stored
        self.assertEqual(real.diff["classification"], "material")
        self.assertIn("priority", real.diff["changed_fields"])

    def test_problem_separates_operational_noise_from_substantive_edits(self) -> None:
        self.run_table("problem", make_problem)

    def test_change_request_separates_operational_noise_from_substantive_edits(self) -> None:
        self.run_table("change_request", make_change)

    def test_knowledge_body_edits_stay_material(self) -> None:
        from fake_servicenow import make_kb

        fake = FakeServiceNow({"kb_knowledge": [make_kb(1, "2026-03-01 10:00:00")]})
        client = _client(fake)
        client.collect_table_report(
            self.bucket, "kb_knowledge", allow_tables=["kb_knowledge"], floor=HandlingFloor("internal")
        )
        fake.tables["kb_knowledge"][0].update(
            sys_updated_on="2026-03-01 11:00:00", sys_mod_count="1", text="<p>Rewritten synthetic steps.</p>"
        )
        (stored,) = client.collect_table_report(
            self.bucket, "kb_knowledge", allow_tables=["kb_knowledge"], floor=HandlingFloor("internal")
        ).stored
        self.assertEqual(stored.diff["classification"], "material")


class CmdbTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.bucket = CollectorBucket(self.root / "bucket")
        self.srv = make_ci(1, "cmdb_ci_server", "2026-03-01 10:00:00", last_discovered="2026-03-01 06:00:00")
        self.app = make_ci(2, "cmdb_ci_appl", "2026-03-01 10:00:01")
        self.other = make_ci(3, "cmdb_ci_printer", "2026-03-01 10:00:02")
        self.fake = FakeServiceNow(
            {
                "cmdb_ci": [self.srv, self.app, self.other],
                "cmdb_rel_ci": [
                    make_rel(50, self.app, self.srv, "2026-03-01 10:00:03"),
                    make_rel(51, self.app, self.other, "2026-03-01 10:00:04"),
                ],
            }
        )
        self.client = _client(self.fake)

    def collect(self, table: str, **kw: Any) -> list[Any]:
        kw.setdefault("allow_tables", ("cmdb_ci", "cmdb_rel_ci"))
        kw.setdefault("cmdb_classes", ("cmdb_ci_server", "cmdb_ci_appl"))
        return self.client.collect_table_report(self.bucket, table, floor=HandlingFloor("internal"), **kw).stored

    def test_only_allowlisted_classes_are_collected_with_inheritance_metadata(self) -> None:
        stored = self.collect("cmdb_ci")
        classes = sorted(s.receipt["metadata"]["sys_class_name"] for s in stored)
        self.assertEqual(classes, ["cmdb_ci_appl", "cmdb_ci_server"])
        rec = json.loads(self.bucket.read_blob(stored[0].receipt["renditions"][0]))
        self.assertEqual(rec["fields"]["sys_class_name"], "cmdb_ci_server")
        self.assertEqual(rec["table"], "cmdb_ci")
        self.assertIn("sys_class_nameINcmdb_ci_server,cmdb_ci_appl", self.fake.queries[0])

    def test_relationship_edges_need_both_endpoints_in_the_allowlisted_classes(self) -> None:
        stored = self.collect("cmdb_rel_ci")
        self.assertEqual([s.receipt["origin"]["upstream_id"] for s in stored], [f"cmdb_rel_ci/{sid(50)}"])
        fields = json.loads(self.bucket.read_blob(stored[0].receipt["renditions"][0]))["fields"]
        self.assertEqual((fields["parent"], fields["child"]), (self.app["sys_id"], self.srv["sys_id"]))

    def test_cmdb_requires_an_explicit_class_allowlist_and_sends_nothing_otherwise(self) -> None:
        for table in ("cmdb_ci", "cmdb_rel_ci"):
            with self.assertRaisesRegex(ServiceNowError, "class"):
                self.collect(table, cmdb_classes=())
        with self.assertRaisesRegex(ServiceNowError, "Invalid CMDB class"):
            self.collect("cmdb_ci", cmdb_classes=("cmdb_ci_server^ORsys_id!=",))
        self.assertEqual(self.fake.requests, [])

    def test_discovery_timestamps_are_operational_noise_but_status_is_material(self) -> None:
        self.collect("cmdb_ci")
        self.srv.update(last_discovered="2026-03-02 06:00:00", sys_updated_on="2026-03-02 06:00:01", sys_mod_count="2")
        changed = {s.receipt["origin"]["upstream_id"]: s for s in self.collect("cmdb_ci")}
        self.assertEqual(changed[f"cmdb_ci/{sid(1)}"].diff["classification"], "trivial")
        self.srv.update(operational_status="6", sys_updated_on="2026-03-03 06:00:01", sys_mod_count="3")
        changed = {s.receipt["origin"]["upstream_id"]: s for s in self.collect("cmdb_ci")}
        self.assertEqual(changed[f"cmdb_ci/{sid(1)}"].diff["classification"], "material")

    def test_missing_records_are_reported_unobserved_and_never_deleted(self) -> None:
        first = self.client.collect_table_report(
            self.bucket, "cmdb_ci", allow_tables=("cmdb_ci",), cmdb_classes=("cmdb_ci_server", "cmdb_ci_appl")
        )
        self.assertEqual(first.unobserved, [])
        feed = self.bucket.root / "index" / "changes.jsonl"
        events = feed.read_bytes()
        self.fake.tables["cmdb_ci"].remove(self.app)  # gone from scope: retired, renamed class, or ACL change
        second = self.client.collect_table_report(
            self.bucket, "cmdb_ci", allow_tables=("cmdb_ci",), cmdb_classes=("cmdb_ci_server", "cmdb_ci_appl")
        )
        self.assertEqual([u["upstream_id"] for u in second.unobserved], [f"cmdb_ci/{sid(2)}"])
        self.assertEqual(len(self.bucket.iter_receipts(connector="servicenow")), 2, "receipts are never removed")
        self.assertEqual(feed.read_bytes(), events, "no change event is written for an unobserved record")
        # A bounded run cannot prove absence: it neither adds nor clears reports, and the record stays unobserved.
        third = self.client.collect_table_report(
            self.bucket, "cmdb_ci", allow_tables=("cmdb_ci",), cmdb_classes=("cmdb_ci_server", "cmdb_ci_appl"), limit=1
        )
        self.assertEqual([u["upstream_id"] for u in third.unobserved], [f"cmdb_ci/{sid(2)}"])
        self.fake.tables["cmdb_ci"].append(self.app)  # it reappears: the report clears
        fourth = self.client.collect_table_report(
            self.bucket, "cmdb_ci", allow_tables=("cmdb_ci",), cmdb_classes=("cmdb_ci_server", "cmdb_ci_appl")
        )
        self.assertEqual(fourth.unobserved, [])

    def test_cmdb_json_stages_in_evidence_batches_never_in_prose_exports(self) -> None:
        from collector.evidence_batch import export_evidence_batch
        from collector.instance import validate_profiles_payload

        self.collect("cmdb_ci")
        self.collect("cmdb_rel_ci")
        inc = make_incident(7, "2026-03-01 10:00:00")
        fake = FakeServiceNow(
            {
                "incident": [inc],
                "sys_journal_field": [make_journal(70, inc, "incident", "comments", "Synthetic note", T0)],
                "sysapproval_approver": [],
                "sys_attachment": [make_attachment_row(71, inc, "incident", "runbook.pdf", PDF)],
            }
        )
        fake.files[sid(71)] = PDF
        _client(fake).collect_table_report(
            self.bucket, "incident", allow_tables=ALLOW, child_tables=CHILDREN, floor=HandlingFloor("internal")
        )
        drop = export_librarian_drop(self.bucket, self.root / "drop")
        inbox_summary = export_cohort_inbox(self.bucket, self.root / "inbox")
        staged = sorted(p.name for p in (self.root / "drop").iterdir() if p.is_file())
        self.assertEqual([n for n in staged if n.endswith((".json",)) and not n.endswith(".submission.json")], [])
        self.assertTrue(any(n.endswith(".pdf") for n in staged), staged)
        self.assertEqual(drop["exported_submissions"], 1, "only the PDF attachment is a document format")
        self.assertGreaterEqual(drop["skipped_items"], 3)
        tree = [p.name for p in (self.root / "inbox").rglob("*") if p.is_file()]
        self.assertFalse(any("cmdb" in n or n.endswith(".record.json") for n in tree), tree)
        self.assertEqual(inbox_summary["skipped_unresolved_references"], 0)

        payload = {
            "schema": "collector.profiles/v1",
            "profiles": {
                "alpha": {
                    "audience": "synthetic-audience",
                    "handling": {"source_scope": "internal", "cui": False, "markings": []},
                    "bucket": str(self.bucket.root),
                    "state_dir": str(self.root / "state"),
                    "outbox_dir": str(self.root / "outbox"),
                }
            },
        }
        profile = validate_profiles_payload(payload, instance_root=self.root).profiles["alpha"]
        result = export_evidence_batch(
            self.bucket,
            profile.outbox_dir / "b",
            profile=profile,
            consumer="synthetic-librarian",
            connector="servicenow",
        )
        self.assertTrue(result["staged"])
        manifest = json.loads((profile.outbox_dir / "b" / "batch.json").read_text(encoding="utf-8"))
        upstream = sorted(e["origin"]["upstream_id"] for e in manifest["events"])
        expected = [f"cmdb_ci/{sid(1)}", f"cmdb_ci/{sid(2)}", f"cmdb_rel_ci/{sid(50)}", f"incident/{sid(7)}"]
        self.assertEqual(upstream, sorted(expected))
