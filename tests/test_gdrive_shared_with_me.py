"""Meet transcripts and Gemini notes that allowlisted organizers share with the caller (synthetic data only)."""

from __future__ import annotations

import json
import unittest
from typing import Any

from fake_drive import DOC, SHORTCUT, meta
from test_gdrive_changes import ChangesBase
from test_gdrive_collect import HANDLING

from collector.connectors.gdrive_collect import collect_gdrive
from collector.cursors import CursorStore
from collector.instance import ConfigError, validate_profiles_payload
from collector.meet_scope import OrganizerError, SharedWithMeSelector, meeting_role

HOST = "organizer.host@example.test"
OTHER = "someone.else@example.test"
DOCX = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"


def selector(*pairs: tuple[str, str]) -> SharedWithMeSelector:
    return SharedWithMeSelector.from_entries([{"id": i, "email": e} for i, e in pairs])


def shared(file_id: str, name: str, owner: str = HOST, **kw: Any) -> dict[str, Any]:
    fields: dict[str, Any] = {
        "mimeType": DOC,
        "ownedByMe": False,
        "version": "2",
        "sharedWithMeTime": "2026-01-02T03:04:05Z",
        "owners": [{"displayName": "Synthetic Person", "emailAddress": owner}],
    }
    fields.update(kw)
    return meta(file_id, name, **fields)


class SharedBase(ChangesBase):
    def setUp(self) -> None:
        super().setUp()
        self.sel = selector(("org-a", HOST))

    def put_shared(self, file_id: str, name: str, owner: str = HOST, **kw: Any) -> None:
        self.api.put(shared(file_id, name, owner, **kw))
        self.api.exports[(file_id, DOCX)] = f"docx-{file_id}".encode()
        self.api.exports[(file_id, "text/plain")] = f"text {file_id}".encode()

    def seed(self) -> None:
        self.put_shared("tr-1", "2026/01/02 09:00 EST - Transcript")
        self.put_shared("gn-1", "2026/01/02 09:00 EST - Notes by Gemini")
        self.put_shared("stranger-1", "2026/01/02 09:00 EST - Transcript", owner=OTHER)
        self.put_shared("plain-1", "Budget draft")
        self.put_shared("direct-1", "x - Transcript", sharedWithMeTime=None)  # reachable through a folder, not shared
        self.api.put(shared("sheet-2", "Notes by Gemini - Transcript", mimeType="application/vnd.google-apps.sheet"))

    def collected_ids(self) -> set[str]:
        return {r["origin"]["upstream_id"] for r in self.bucket.iter_receipts(connector="gdrive", latest_only=True)}

    def poll_shared(self, **kw: Any) -> dict[str, Any]:
        return self.poll(roots=[], allowed_roots=[], shared_with_me=self.sel, **kw)


class ClassifyTests(unittest.TestCase):
    def test_only_allowlisted_single_owner_meet_docs_are_selected(self) -> None:
        sel = selector(("org-a", HOST))
        good = shared("a", "2026/01/02 09:00 EST - Transcript")
        self.assertEqual((sel.classify(good).organizer, sel.classify(good).role), ("org-a", "transcript"))  # type: ignore[union-attr]
        notes = shared("b", "2026/01/02 09:00 EST - Notes by Gemini", owner=HOST.upper())
        self.assertEqual(sel.classify(notes).role, "gemini-notes")  # type: ignore[union-attr]
        for bad in (
            shared("c", "Transcript of nothing"),
            shared("d", "x - Transcript", owner=OTHER),
            shared("e", "x - Transcript", trashed=True),
            shared("f", "x - Transcript", sharedWithMeTime=None),
            shared("g", "x - Transcript", mimeType="application/pdf"),
            shared("h", "x - Transcript", owners=[]),
            shared("i", "x - Transcript", owners=[{"emailAddress": HOST}, {"emailAddress": OTHER}]),
        ):
            self.assertIsNone(sel.classify(bad), bad["id"])
        self.assertIsNone(SharedWithMeSelector(()).classify(good))
        self.assertEqual(meeting_role("a - NOTES BY GEMINI"), "gemini-notes")

    def test_bad_entries_are_rejected_without_echoing_the_value(self) -> None:
        for raw in (
            [{"id": "A B", "email": HOST}],
            [{"id": "ok", "email": "not an email"}],
            [{"id": "ok", "email": "a'b@example.test"}],
            [{"id": "ok", "email": HOST, "extra": 1}],
            [{"id": "ok", "email": HOST}, {"id": "ok", "email": OTHER}],
            [{"id": "a", "email": HOST}, {"id": "b", "email": HOST.upper()}],
            "x",
        ):
            with self.assertRaises(OrganizerError) as ctx:
                SharedWithMeSelector.from_entries(raw)
            self.assertNotIn("example.test", str(ctx.exception))


class SharedCollectTests(SharedBase):
    def test_full_listing_collects_only_allowlisted_meet_files_with_organizer_id(self) -> None:
        self.seed()
        report = collect_gdrive(
            self.bucket, self.client, roots=[], allowed_roots=[], floor=HANDLING, shared_with_me=self.sel
        )
        self.assertEqual(self.collected_ids(), {"tr-1", "gn-1"})
        self.assertEqual(report["shared_with_me"], {"selected": 2})
        self.assertEqual(report["scan_completeness"], "complete")
        meta_tr = self.receipt("tr-1")["metadata"]
        self.assertEqual((meta_tr["organizer"], meta_tr["meeting_role"]), ("org-a", "transcript"))
        self.assertEqual(self.receipt("gn-1")["metadata"]["meeting_role"], "gemini-notes")
        self.assertNotIn(HOST, json.dumps(self.receipt("tr-1")))

    def test_without_a_selector_shared_with_me_is_never_collected(self) -> None:
        self.seed()
        report = self.poll()
        self.assertEqual(len(report["created_receipts"]), 3)  # the folder tree only
        self.assertNotIn("tr-1", self.collected_ids())
        self.assertNotIn("shared_with_me", report)


class SharedChangesTests(SharedBase):
    def test_first_poll_lists_then_later_polls_follow_the_feed(self) -> None:
        self.seed()
        first = self.poll_shared()
        self.assertEqual(first["changes"]["feeds"][0]["mode"], "full")
        self.assertEqual(self.collected_ids(), {"tr-1", "gn-1"})
        self.put_shared("tr-2", "2026/01/03 09:00 EST - Transcript")
        self.put_shared("tr-3", "2026/01/03 09:00 EST - Transcript", owner=OTHER)
        self.put_shared("plain-2", "Another doc")
        mark = len(self.api.calls)
        later = self.poll_shared()
        self.assertEqual(later["changes"]["feeds"][0]["mode"], "incremental")
        self.assertEqual(self.new_calls(mark)[0], "/changes")
        self.assertEqual(self.collected_ids(), {"tr-1", "gn-1", "tr-2"})
        self.assertEqual(later["shared_with_me"], {"selected": 1})
        self.assertEqual(later["changes"]["out_of_scope"], 2)

    def test_idle_poll_is_one_changes_call(self) -> None:
        self.seed()
        self.poll_shared()
        mark = len(self.api.calls)
        report = self.poll_shared()
        self.assertEqual(self.new_calls(mark), ["/changes"])
        self.assertEqual(report["changes"]["api_calls"], 1)
        self.assertEqual(report["created_receipts"], [])

    def test_edit_of_a_collected_file_adds_a_revision_and_an_unchanged_replay_adds_none(self) -> None:
        self.seed()
        self.poll_shared()
        self.api.put(shared("tr-1", "2026/01/02 09:00 EST - Transcript", version="3"))
        self.api.exports[("tr-1", DOCX)] = b"docx-revised"
        report = self.poll_shared()
        self.assertEqual(len(report["created_receipts"]), 1)
        again = self.poll_shared(full_rescan=True)
        self.assertEqual(again["created_receipts"], [])

    def test_adding_an_organizer_relists_and_finds_earlier_meetings(self) -> None:
        self.seed()
        self.poll_shared()
        self.put_shared("tr-9", "2026/01/01 09:00 EST - Transcript", owner=OTHER)
        self.sel = selector(("org-a", HOST), ("org-b", OTHER))
        report = self.poll_shared()
        feed = report["changes"]["feeds"][0]
        self.assertEqual((feed["mode"], feed["reason"]), ("full", "organizers-changed"))
        self.assertIn("tr-9", self.collected_ids())
        self.assertEqual(self.receipt("tr-9")["metadata"]["organizer"], "org-b")

    def test_failed_listing_keeps_the_cursor_unsaved(self) -> None:
        self.seed()
        self.api.fail_list_after = 0
        report = self.poll_shared()
        self.assertEqual(report["scan_completeness"], "partial")
        self.assertFalse(report["changes"]["feeds"][0]["cursor_saved"])
        self.assertEqual(CursorStore(self.bucket).load(), {})

    def test_folder_roots_and_shared_with_me_coexist(self) -> None:
        self.seed()
        report = self.poll(shared_with_me=self.sel)
        self.assertEqual(len(report["changes"]["feeds"]), 1)
        self.assertEqual(
            self.collected_ids() & {"tr-1", "gn-1", "file-1", "doc-1"}, {"tr-1", "gn-1", "file-1", "doc-1"}
        )
        self.assertNotIn("stranger-1", self.collected_ids())

    def test_meet_file_inside_an_approved_root_still_carries_the_organizer(self) -> None:
        self.put_shared("tr-in", "2026/01/02 09:00 EST - Transcript", parents=["proj-f"])
        self.poll(shared_with_me=self.sel)
        found = self.receipt("tr-in")["metadata"]
        self.assertEqual((found["organizer"], found["meeting_role"]), ("org-a", "transcript"))

    def test_revised_meet_file_inside_an_approved_root_keeps_its_folder_provenance(self) -> None:
        self.poll(shared_with_me=self.sel)
        self.put_shared("tr-in", "2026/01/02 09:00 EST - Transcript", parents=["sub-f"])
        self.poll(shared_with_me=self.sel)
        found = self.receipt("tr-in")["metadata"]
        self.assertEqual((found["collect_root"], found["path"]), ("proj-f", "Projects/Alpha Plans"))
        self.assertEqual((found["organizer"], found["meeting_role"]), ("org-a", "transcript"))

    def test_recordings_and_shortcuts_are_never_collected(self) -> None:
        self.put_shared("rec-1", "2026/01/02 09:00 EST - Recording", mimeType="video/mp4", size="9")
        self.put_shared("rec-2", "2026/01/02 09:00 EST - Notes by Gemini", mimeType="video/mp4", size="9")
        self.put_shared("gn-1", "2026/01/02 09:00 EST - Notes by Gemini")
        self.api.put(
            meta(
                "sc-gn",
                "2026/01/02 09:00 EST - Notes by Gemini",
                mimeType=SHORTCUT,
                parents=["proj-f"],
                shortcutDetails={"targetId": "gn-1", "targetMimeType": DOC},
            )
        )
        report = self.poll(shared_with_me=self.sel)
        self.assertEqual(self.collected_ids(), {"file-1", "doc-1", "sheet-1", "gn-1"})
        self.assertIn("sc-gn", {s["file_id"] for s in report["skipped"]})
        self.assertEqual(self.receipt("gn-1")["metadata"]["organizer"], "org-a")


class ProfileTests(unittest.TestCase):
    def parse(self, gdrive: dict[str, Any]) -> Any:
        payload = {
            "schema": "collector.profiles/v1",
            "profiles": {
                "p": {
                    "audience": "a",
                    "handling": {"source_scope": "internal", "cui": False, "markings": []},
                    "gdrive": gdrive,
                }
            },
        }
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            return validate_profiles_payload(payload, instance_root=tmp, enforce_private=False).profiles["p"]

    def test_organizers_parse_and_show_ids_only(self) -> None:
        prof = self.parse({"shared_with_me": {"organizers": [{"id": "org-a", "email": HOST}]}})
        self.assertEqual(prof.gdrive_shared_with_me.ids, ("org-a",))
        shown = json.dumps(prof.to_dict())
        self.assertIn("org-a", shown)
        self.assertNotIn("example.test", shown)

    def test_default_is_no_shared_with_me_collection(self) -> None:
        self.assertFalse(self.parse({}).gdrive_shared_with_me)

    def test_invalid_section_fails_closed_without_echoing_emails(self) -> None:
        for bad in (
            {"organizers": [{"id": "x", "email": "nope"}]},
            {"organizers": "all"},
            {"everyone": True},
        ):
            with self.assertRaises(ConfigError) as ctx:
                self.parse({"shared_with_me": bad})
            self.assertNotIn("example.test", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
