"""Google Chat connector: read-only client, conversation grouping, versions, incremental collection, CLI."""

from __future__ import annotations

import contextlib
import io
import json
import os
import tempfile
import unittest
import urllib.parse
from pathlib import Path
from typing import Any
from unittest.mock import patch

from fake_chat import DM, SPACE, TOKEN, FakeChat, drive_attachment, message, upload

from collector.bucket import CollectorBucket
from collector.cli import run as cli_run
from collector.config import ConfigError
from collector.connectors.gchat import (
    GchatError,
    GchatRestClient,
    collect_gchat,
    conversation_for,
    fetch_conversation_markdown,
)
from collector.cursors import CursorStore
from collector.diff import classify_receipt_diff
from collector.export import export_librarian_drop
from collector.handling import HandlingFloor
from collector.instance import assert_gchat_space_allowed
from collector.versions import VersionError, build_gchat_version

OTHER = "spaces/AAAAEXAMPLE9"
FLOOR = HandlingFloor("internal", False, ())


def _msg(mid: str, created: str, text: str = "hello", **kw: Any) -> dict[str, Any]:
    return {"name": f"{SPACE}/messages/{mid}", "createTime": created, "text": text, **kw}


class VersionTests(unittest.TestCase):
    def test_version_is_deterministic_and_advances_on_reply_edit_or_delete(self) -> None:
        base = [_msg("m1", "2026-01-05T10:00:00Z"), _msg("m2", "2026-01-05T10:05:00.123456789Z", "second")]
        version = build_gchat_version(base)
        self.assertEqual(build_gchat_version(list(reversed(base))), version)
        self.assertRegex(version, r"^count:2\|latest:2026-01-05T10:05:00\.123456789Z\|sha256:[0-9a-f]{64}$")
        reply = [*base, _msg("m3", "2026-01-05T11:00:00Z", "reply")]
        edit = [base[0], {**base[1], "text": "edited", "lastUpdateTime": "2026-01-05T12:00:00Z"}]
        gone = [base[0], {**base[1], "deleteTime": "2026-01-05T12:00:00Z"}]
        versions = {build_gchat_version(m) for m in (base, reply, edit, gone)}
        self.assertEqual(len(versions), 4)
        self.assertTrue(build_gchat_version(edit).split("|")[1].endswith("2026-01-05T12:00:00Z"))

    def test_version_requires_messages(self) -> None:
        with self.assertRaises(VersionError):
            build_gchat_version([])


class ClientTests(unittest.TestCase):
    def setUp(self) -> None:
        self.api = FakeChat()
        self.api.add(SPACE)
        self.sleeps: list[float] = []
        self.client = GchatRestClient(
            token_provider=lambda: TOKEN,
            api_base="https://chat.example.test/v1",
            opener=self.api.opener,
            retries=3,
            sleeper=self.sleeps.append,
        )

    def test_transient_statuses_are_retried_with_backoff_then_succeed(self) -> None:
        self.api.failures = [429, 503]
        self.assertEqual(self.client.get_space(SPACE)["name"], SPACE)
        self.assertEqual(self.sleeps, [1.0, 2.0])

    def test_permanent_errors_are_not_retried(self) -> None:
        self.api.failures = [403]
        with self.assertRaises(GchatError) as ctx:
            self.client.get_space(SPACE)
        self.assertEqual(ctx.exception.status, 403)
        self.assertEqual(self.sleeps, [])

    def test_list_spaces_pages_and_filters_by_type(self) -> None:
        self.api.add(DM, kind="DIRECT_MESSAGE", threading="UNTHREADED_MESSAGES")
        self.api.add(OTHER)
        self.assertEqual([s["name"] for s in self.client.list_spaces()], [SPACE, DM, OTHER])
        only_dm = self.client.list_spaces(space_type="DIRECT_MESSAGE")
        self.assertEqual([s["name"] for s in only_dm], [DM])

    def test_invalid_resource_names_are_refused_before_any_request(self) -> None:
        for bad in ("spaces/", "users/1", "spaces/a/messages/b", "../spaces/x"):
            with self.assertRaises(GchatError):
                self.client.get_space(bad)
        self.assertEqual(self.api.calls, [])

    def test_space_events_unavailable_is_reported_as_none(self) -> None:
        for status in (404, 403):
            self.api.space_events_status = status
            self.assertIsNone(self.client.list_space_event_messages(SPACE, start_time="2026-01-01T00:00:00Z"))


class GroupingTests(unittest.TestCase):
    def test_threaded_spaces_group_by_thread_and_unthreaded_by_utc_day(self) -> None:
        threaded = {"name": SPACE, "spaceThreadingState": "THREADED_MESSAGES"}
        msg = message(SPACE, "m1", "2026-01-05T23:59:59Z", "x", thread="T1")
        conv = conversation_for(msg, threaded)
        self.assertEqual((conv.kind, conv.upstream_id), ("thread", f"{SPACE}/threads/T1"))

        unthreaded = {"name": DM, "spaceThreadingState": "UNTHREADED_MESSAGES"}
        late = message(DM, "m1", "2026-01-05T23:59:59Z", "x", thread="T9")
        early = message(DM, "m2", "2026-01-06T00:00:00Z", "y")
        self.assertEqual(conversation_for(late, unthreaded).upstream_id, f"{DM}/days/2026-01-05")
        self.assertEqual(conversation_for(early, unthreaded).upstream_id, f"{DM}/days/2026-01-06")
        offset = message(DM, "m3", "2026-01-05T22:00:00-04:00", "z")  # 02:00 UTC next day
        self.assertEqual(conversation_for(offset, unthreaded).upstream_id, f"{DM}/days/2026-01-06")


class CollectBase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.bucket = CollectorBucket(self.root / "bucket")
        self.bucket.initialize()
        self.store = CursorStore(self.bucket)
        self.api = FakeChat()
        self.api.add(SPACE)
        self.api.members[SPACE] = [
            {"member": {"name": "users/100001", "displayName": "User One"}, "role": "ROLE_MEMBER"},
            {"member": {"name": "users/100002", "displayName": "User Two"}, "role": "ROLE_MANAGER"},
        ]
        self.client = GchatRestClient(
            token_provider=lambda: TOKEN,
            api_base="https://chat.example.test/v1",
            opener=self.api.opener,
            retries=1,
            sleeper=lambda _s: None,
        )

    def collect(self, spaces: list[str] | None = None, **kw: Any) -> Any:
        params: dict[str, Any] = {"spaces": spaces or [SPACE], "floor": FLOOR, "limit": 50, "cursor_store": self.store}
        params.update(kw)
        return collect_gchat(self.client, self.bucket, **params)

    def receipts(self) -> list[dict[str, Any]]:
        return list(self.bucket.iter_receipts(connector="gchat"))

    def artifact(self, receipt: dict[str, Any]) -> dict[str, Any]:
        return json.loads(self.bucket.read_blob(receipt["artifact"]))

    def markdown(self, receipt: dict[str, Any]) -> str:
        rend = next(r for r in receipt["renditions"] if r["role"] == "markdown")
        return self.bucket.read_blob(rend).decode("utf-8")


class CollectTests(CollectBase):
    def test_threads_become_receipts_with_json_artifact_and_markdown_transcript(self) -> None:
        self.api.post(message(SPACE, "m1", "2026-01-05T10:00:00Z", "Kickoff notes", thread="T1"))
        self.api.post(message(SPACE, "m2", "2026-01-05T10:05:00Z", "Agreed", thread="T1", sender="users/100002"))
        self.api.post(message(SPACE, "m3", "2026-01-05T11:00:00Z", "Other topic", thread="T2"))
        stored = self.collect()
        self.assertEqual(
            sorted(r.receipt["origin"]["upstream_id"] for r in stored), [f"{SPACE}/threads/T1", f"{SPACE}/threads/T2"]
        )
        receipt = next(r.receipt for r in stored if r.receipt["origin"]["upstream_id"].endswith("T1"))
        self.assertEqual(receipt["origin"]["connector"], "gchat")
        self.assertEqual(receipt["artifact"]["mime"], "application/json")
        self.assertEqual([r["role"] for r in receipt["renditions"]], ["markdown"])
        self.assertRegex(receipt["origin"]["upstream_version"], r"^count:2\|latest:")
        art = self.artifact(receipt)
        self.assertEqual(art["space"]["spaceThreadingState"], "THREADED_MESSAGES")
        self.assertEqual(art["members"]["users/100002"], {"displayName": "User Two", "role": "ROLE_MANAGER"})
        self.assertEqual([m["text"] for m in art["messages"]], ["Kickoff notes", "Agreed"])
        md = self.markdown(receipt)
        self.assertIn("- Space: spaces/AAAAEXAMPLE1", md)
        self.assertIn("- Message Count: 2", md)
        self.assertLess(md.index("Kickoff notes"), md.index("Agreed"))
        self.assertIn("User Two (users/100002)", md)

    def test_unthreaded_space_produces_one_transcript_per_utc_day(self) -> None:
        self.api.add(DM, kind="DIRECT_MESSAGE", threading="UNTHREADED_MESSAGES")
        self.api.post(message(DM, "a", "2026-01-05T09:00:00Z", "morning"))
        self.api.post(message(DM, "b", "2026-01-05T17:00:00Z", "afternoon"))
        self.api.post(message(DM, "c", "2026-01-06T08:00:00Z", "next day"))
        stored = self.collect([DM])
        self.assertEqual(
            sorted(r.receipt["origin"]["upstream_id"] for r in stored),
            [f"{DM}/days/2026-01-05", f"{DM}/days/2026-01-06"],
        )
        day_one = next(r.receipt for r in stored if r.receipt["origin"]["upstream_id"].endswith("01-05"))
        self.assertIn("2026-01-05 (UTC day)", self.markdown(day_one))
        self.assertEqual(day_one["metadata"]["message_count"], 2)

    def test_recollecting_unchanged_conversations_writes_nothing_new(self) -> None:
        self.api.post(message(SPACE, "m1", "2026-01-05T10:00:00Z", "one", thread="T1"))
        first = self.collect()
        before = {p.name for p in self.bucket.receipts_dir.glob("*.json")}
        second = self.collect()
        self.assertTrue(all(r.created for r in first))
        self.assertEqual({p.name for p in self.bucket.receipts_dir.glob("*.json")}, before)
        self.assertEqual([r.receipt["receipt_id"] for r in second], [r.receipt["receipt_id"] for r in first])
        self.assertFalse(any(r.created for r in second))
        full = self.collect(full_rescan=True)
        self.assertFalse(any(r.created for r in full))

    def test_reply_fetches_the_whole_thread_and_emits_a_material_diff(self) -> None:
        for i, t in enumerate(("10:00:00", "10:05:00", "10:10:00"), start=1):
            self.api.post(message(SPACE, f"m{i}", f"2026-01-05T{t}Z", f"msg {i}", thread="T1"))
        (first,) = self.collect()
        self.api.post(message(SPACE, "m4", "2026-01-06T09:00:00Z", "late reply", thread="T1"))
        self.api.calls.clear()
        (second,) = self.collect()
        self.assertTrue(second.created)
        self.assertEqual(second.receipt["metadata"]["message_count"], 4)
        self.assertEqual([m["text"] for m in self.artifact(second.receipt)["messages"]][-1], "late reply")
        decoded = [urllib.parse.unquote_plus(u) for _m, u in self.api.calls if "/messages?" in u]
        thread_calls = [u for u in decoded if f'thread.name = "{SPACE}/threads/T1"' in u]
        self.assertTrue(thread_calls and "orderBy=createTime ASC" in thread_calls[0])
        diff = classify_receipt_diff(first.receipt, second.receipt, bucket=self.bucket)
        self.assertEqual(diff["classification"], "material")

    def test_edits_on_old_threads_are_caught_through_space_events(self) -> None:
        self.api.post(message(SPACE, "m1", "2026-01-05T10:00:00Z", "original", thread="T1"))
        (first,) = self.collect()
        edited = message(
            SPACE, "m1", "2026-01-05T10:00:00Z", "corrected", thread="T1", lastUpdateTime="2026-01-07T08:00:00Z"
        )
        self.api.messages[SPACE][0] = edited
        self.api.events[SPACE] = [
            {
                "eventType": "google.workspace.chat.message.v1.updated",
                "messageUpdatedEventData": {"message": {"name": edited["name"]}},
            }
        ]
        (second,) = self.collect()
        self.assertTrue(second.created)
        self.assertIn("corrected", self.markdown(second.receipt))
        self.assertEqual(
            classify_receipt_diff(first.receipt, second.receipt, bucket=self.bucket)["classification"], "material"
        )
        self.assertTrue(any(p.endswith("/spaceEvents") for p in self.api.paths()))

    def test_space_events_404_falls_back_silently_to_message_listing(self) -> None:
        self.api.post(message(SPACE, "m1", "2026-01-05T10:00:00Z", "one", thread="T1"))
        self.collect()
        self.api.space_events_status = 404
        self.api.post(message(SPACE, "m2", "2026-01-06T10:00:00Z", "two", thread="T1"))
        (second,) = self.collect()
        self.assertTrue(second.created)
        self.assertEqual(second.receipt["scan_completeness"], "complete")
        self.assertEqual(second.receipt["metadata"]["message_count"], 2)

    def test_uploaded_attachment_bytes_are_downloaded_once_and_drive_files_stay_references(self) -> None:
        self.api.media["media/res-1"] = b"synthetic attachment body"
        self.api.post(
            message(
                SPACE,
                "m1",
                "2026-01-05T10:00:00Z",
                "see files",
                thread="T1",
                attachment=[upload("notes.txt", "media/res-1"), drive_attachment("1SyntheticDriveFile")],
            )
        )
        (first,) = self.collect()
        receipt = first.receipt
        self.assertEqual([(a["filename"], a["mime"]) for a in receipt["attachments"]], [("notes.txt", "text/plain")])
        self.assertEqual(self.bucket.read_blob(receipt["attachments"][0]), b"synthetic attachment body")
        self.assertEqual(
            receipt["metadata"]["related_ids"],
            [{"system": "gdrive", "id": "1SyntheticDriveFile", "relationship": "references"}],
        )
        md = self.markdown(receipt)
        self.assertIn("notes.txt", md)
        self.assertIn("https://drive.google.com/file/d/1SyntheticDriveFile/view", md)
        self.assertNotIn("volatile", json.dumps(self.artifact(receipt)))
        media_calls = [u for _m, u in self.api.calls if "/media/" in u]
        self.assertEqual(len(media_calls), 1)
        self.assertTrue(media_calls[0].endswith("/v1/media/media/res-1?alt=media"))
        self.assertFalse(any("drive" in u and "googleapis" in u for _m, u in self.api.calls))

        # A new reply re-renders the thread but reuses the retained bytes instead of downloading again.
        self.api.post(message(SPACE, "m2", "2026-01-05T11:00:00Z", "thanks", thread="T1"))
        (second,) = self.collect()
        self.assertTrue(second.created)
        self.assertEqual(len(second.receipt["attachments"]), 1)
        self.assertEqual(len([1 for _m, u in self.api.calls if "/media/" in u]), 1)

    def test_no_attachments_skips_downloads_and_flags_the_receipt(self) -> None:
        self.api.media["media/res-1"] = b"x"
        self.api.post(
            message(SPACE, "m1", "2026-01-05T10:00:00Z", "f", thread="T1", attachment=[upload("a.txt", "media/res-1")])
        )
        (stored,) = self.collect(include_attachments=False)
        self.assertEqual(stored.receipt["attachments"], [])
        self.assertTrue(stored.receipt["metadata"]["attachments_skipped"])
        self.assertFalse(any("/media/" in u for _m, u in self.api.calls))

    def test_failed_attachment_download_makes_the_receipt_partial_and_holds_the_watermark(self) -> None:
        self.api.post(
            message(
                SPACE, "m1", "2026-01-05T10:00:00Z", "f", thread="T1", attachment=[upload("a.txt", "media/missing")]
            )
        )
        (stored,) = self.collect()
        self.assertEqual(stored.receipt["scan_completeness"], "partial")
        cursor = next(iter(self.store.load().values()))
        self.assertEqual(cursor.status, "partial")
        self.assertIsNone(cursor.watermark_updated_at)

    def test_incremental_run_lists_only_messages_after_the_watermark_minus_overlap(self) -> None:
        self.api.post(message(SPACE, "m1", "2026-01-05T10:00:00Z", "one", thread="T1"))
        self.collect()
        cursor = next(iter(self.store.load().values()))
        self.assertEqual(cursor.watermark_updated_at, "2026-01-05T10:00:00Z")
        self.api.calls.clear()
        self.collect(overlap_seconds=60)
        urls = [urllib.parse.unquote_plus(u) for _m, u in self.api.calls if "/messages?" in u]
        self.assertIn('createTime > "2026-01-05T09:59:00Z"', urls[0])

    def test_bounded_runs_page_past_retained_overlap_and_make_progress(self) -> None:
        self.api.post(message(SPACE, "m1", "2026-01-05T10:00:00Z", "one", thread="T1"))
        self.api.post(message(SPACE, "m2", "2026-01-05T10:01:00Z", "two", thread="T2"))
        self.api.post(message(SPACE, "m3", "2026-01-05T10:02:00Z", "three", thread="T3"))
        seen: set[str] = set()
        for _ in range(4):  # the default five-minute overlap covers every message
            seen.update(r.receipt["origin"]["upstream_id"] for r in self.collect(limit=1))
        self.assertEqual(seen, {f"{SPACE}/threads/T{i}" for i in (1, 2, 3)})

    def test_oversized_conversations_are_partial_and_never_reused_as_complete(self) -> None:
        for i in range(1, 5):
            self.api.post(message(SPACE, f"m{i}", f"2026-01-05T10:0{i}:00Z", f"msg {i}", thread="T1"))
        (stored,) = self.collect(max_conversation_messages=3)
        self.assertEqual(stored.receipt["scan_completeness"], "partial")
        self.assertEqual(stored.receipt["metadata"]["message_count"], 3)
        self.assertIn("more than 3 messages", stored.receipt["metadata"]["errors"][0])
        cursor = next(iter(self.store.load().values()))
        self.assertEqual(cursor.status, "partial")
        (again,) = self.collect(max_conversation_messages=3)
        self.assertEqual(again.receipt["scan_completeness"], "partial")
        (whole,) = self.collect()
        self.assertEqual(whole.receipt["scan_completeness"], "complete")
        self.assertEqual(whole.receipt["metadata"]["message_count"], 4)

    def test_space_event_backlog_beyond_one_page_is_fully_read(self) -> None:
        for i in range(1, 6):
            self.api.post(message(SPACE, f"m{i}", f"2026-01-05T10:0{i}:00Z", f"msg {i}", thread=f"T{i}"))
        self.collect()
        self.api.events[SPACE] = []
        for i in range(1, 6):
            name = f"{SPACE}/messages/m{i}"
            self.api.messages[SPACE][i - 1] = {
                **self.api.messages[SPACE][i - 1],
                "text": f"edited {i}",
                "lastUpdateTime": "2026-01-07T08:00:00Z",
            }
            self.api.events[SPACE].append(
                {
                    "eventType": "google.workspace.chat.message.v1.updated",
                    "messageUpdatedEventData": {"message": {"name": name}},
                }
            )
        stored = self.collect()
        self.assertEqual(sorted(s.receipt["metadata"]["message_count"] for s in stored), [1] * 5)
        self.assertEqual(sum(s.created for s in stored), 5)

    def test_explicit_since_window_does_not_move_the_watermark(self) -> None:
        self.api.post(message(SPACE, "m1", "2026-01-05T10:00:00Z", "old", thread="T1"))
        self.api.post(message(SPACE, "m2", "2026-02-05T10:00:00Z", "new", thread="T2"))
        stored = self.collect(since="2026-02-01T00:00:00Z")
        self.assertEqual([r.receipt["origin"]["upstream_id"] for r in stored], [f"{SPACE}/threads/T2"])
        self.assertEqual(self.store.load(), {})

    def test_scope_key_and_cursor_are_per_space(self) -> None:
        self.api.add(OTHER, threading="UNTHREADED_MESSAGES")
        self.api.post(message(SPACE, "m1", "2026-01-05T10:00:00Z", "a", thread="T1"))
        self.api.post(message(OTHER, "m2", "2026-01-05T10:00:00Z", "b"))
        self.collect([SPACE, OTHER])
        keys = sorted(c.scope_key for c in self.store.load().values())
        self.assertEqual(len(keys), 2)
        self.assertTrue(all("instance:https://chat.googleapis.com" in k for k in keys))
        self.assertTrue(any(f"space:{SPACE}" in k for k in keys) and any(f"space:{OTHER}" in k for k in keys))

    def test_profile_allowlist_fails_closed(self) -> None:
        self.api.post(message(SPACE, "m1", "2026-01-05T10:00:00Z", "a", thread="T1"))
        with self.assertRaisesRegex(GchatError, "not in gchat.allow_spaces"):
            self.collect([SPACE], allow_spaces=[OTHER])
        with self.assertRaisesRegex(GchatError, "does not allow any Google Chat spaces"):
            self.collect([SPACE], allow_spaces=[])
        with self.assertRaisesRegex(GchatError, "Invalid Google Chat space"):
            self.collect(["spaces/../x"], allow_spaces=None)
        self.assertEqual(self.api.calls, [])
        self.assertEqual(len(self.collect([SPACE], allow_spaces=[SPACE])), 1)
        with self.assertRaises(ConfigError):
            assert_gchat_space_allowed(OTHER, [SPACE])

    def test_get_renders_a_thread_or_recent_messages_and_enforces_the_allowlist(self) -> None:
        self.api.post(message(SPACE, "m1", "2026-01-05T10:00:00Z", "first", thread="T1"))
        self.api.post(message(SPACE, "m2", "2026-01-05T10:05:00Z", "second", thread="T1"))
        self.api.post(message(SPACE, "m3", "2026-01-05T10:10:00Z", "elsewhere", thread="T2"))
        thread_md = fetch_conversation_markdown(self.client, f"{SPACE}/threads/T1", allow_spaces=[SPACE])
        self.assertIn("second", thread_md)
        self.assertNotIn("elsewhere", thread_md)
        recent = fetch_conversation_markdown(self.client, SPACE, allow_spaces=None, limit=2)
        self.assertIn("elsewhere", recent)
        self.assertNotIn("first", recent)
        with self.assertRaises(GchatError):
            fetch_conversation_markdown(self.client, f"{OTHER}/threads/T1", allow_spaces=[SPACE])

    def test_collected_receipts_stage_their_transcript_and_attachments_for_librarian_drop(self) -> None:
        self.api.media["media/res-1"] = b"synthetic attachment body"
        self.api.post(
            message(
                SPACE, "m1", "2026-01-05T10:00:00Z", "doc", thread="T1", attachment=[upload("notes.txt", "media/res-1")]
            )
        )
        self.collect()
        out = self.root / "drop"
        result = export_librarian_drop(self.bucket, out, actor="unit-test", reason="Synthetic test")
        self.assertEqual(result["exported_submissions"], 2)
        staged = sorted(p.name for p in out.glob("*") if not p.name.endswith(".submission.json"))
        self.assertTrue(any(name.endswith(".md") for name in staged))
        self.assertTrue(any(name.endswith("notes.txt") for name in staged))
        self.assertFalse(any(name.endswith(".json") for name in staged))


class CliTests(CollectBase):
    def setUp(self) -> None:
        super().setUp()
        self.api.members[SPACE] = []
        self.api.add(DM, kind="DIRECT_MESSAGE", threading="UNTHREADED_MESSAGES", displayName="")
        self.api.post(message(SPACE, "m1", "2026-01-05T10:00:00Z", "cli thread", thread="T1"))
        self.api.post(message(DM, "d1", "2026-01-05T10:00:00Z", "cli dm"))
        patcher = patch(
            "collector.cli._build_gchat_client",
            lambda: GchatRestClient(token_provider=lambda: TOKEN, opener=self.api.opener, sleeper=lambda _s: None),
        )
        patcher.start()
        self.addCleanup(patcher.stop)
        self.profiles = self._write_profiles()

    def _write_profiles(self) -> Path:
        payload = {
            "schema": "collector.profiles/v1",
            "profiles": {
                "chat": {
                    "audience": "synthetic-team",
                    "bucket": ".local/bucket/chat",
                    "state_dir": ".local/state/chat",
                    "outbox_dir": ".local/outbox/chat",
                    "handling": {"source_scope": "internal", "cui": False, "markings": []},
                    "gchat": {"allow_spaces": [SPACE]},
                    "consumers": {
                        "librarian": {"kind": "librarian-drop", "out_dir": ".local/outbox/chat/librarian-drop"}
                    },
                }
            },
        }
        path = self.root / "profiles.local.json"
        path.write_text(json.dumps(payload), encoding="utf-8")
        os.chmod(path, 0o600)
        return path

    def run_cli(self, argv: list[str]) -> tuple[int, str]:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_run(["--root", str(self.root), "--profiles-config", str(self.profiles), *argv])
        return rc, buf.getvalue()

    def test_spaces_lists_discovery_columns_and_allowed_flag(self) -> None:
        rc, out = self.run_cli(["--profile", "chat", "gchat", "spaces", "--json"])
        rows = {r["name"]: r for r in json.loads(out)}
        self.assertEqual(rc, 0)
        self.assertEqual(rows[SPACE]["allowed"], True)
        self.assertEqual(rows[DM]["allowed"], False)
        self.assertEqual(set(rows[SPACE]), {"name", "displayName", "spaceType", "spaceThreadingState", "allowed"})
        rc, text = self.run_cli(["gchat", "spaces", "--type", "DIRECT_MESSAGE"])
        self.assertEqual(text.strip().split("\t")[:4], [DM, "DIRECT_MESSAGE", "UNTHREADED_MESSAGES", "-"])

    def test_collect_defaults_to_profile_spaces_and_refuses_others(self) -> None:
        rc, out = self.run_cli(["--profile", "chat", "gchat", "collect"])
        self.assertEqual(rc, 0)
        self.assertEqual([r["upstream_id"] for r in json.loads(out)], [f"{SPACE}/threads/T1"])
        rc, _ = self.run_cli(["--profile", "chat", "gchat", "collect", "--space", DM])
        self.assertEqual(rc, 1)
        self.assertFalse(any(DM in u and "/messages" in u for _m, u in self.api.calls))

    def test_collect_without_profile_requires_explicit_spaces(self) -> None:
        bucket = self.root / "free-bucket"
        rc, _ = self.run_cli(["gchat", "collect", "--bucket", str(bucket)])
        self.assertEqual(rc, 1)
        rc, out = self.run_cli(["gchat", "collect", "--bucket", str(bucket), "--space", DM])
        self.assertEqual(rc, 0)
        self.assertEqual([r["upstream_id"] for r in json.loads(out)], [f"{DM}/days/2026-01-05"])

    def test_get_prints_markdown(self) -> None:
        rc, out = self.run_cli(["--profile", "chat", "gchat", "get", f"{SPACE}/threads/T1"])
        self.assertEqual(rc, 0)
        self.assertIn("cli thread", out)
        rc, _ = self.run_cli(["--profile", "chat", "gchat", "get", DM])
        self.assertEqual(rc, 1)

    def test_sync_collects_profile_spaces_and_stages_exports(self) -> None:
        rc, out = self.run_cli(["sync", "--profile", "chat", "--connector", "gchat", "--export"])
        summary = json.loads(out)
        self.assertEqual(rc, 0)
        self.assertEqual([r["upstream_id"] for r in summary["gchat"]], [f"{SPACE}/threads/T1"])
        self.assertEqual(summary["exports"][0]["exported_submissions"], 1)
        rc, out = self.run_cli(["sync", "--profile", "chat", "--connector", "gchat"])
        self.assertEqual([r["created"] for r in json.loads(out)["gchat"]], [False])


if __name__ == "__main__":
    unittest.main()
