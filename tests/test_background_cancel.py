"""后台取消通知的结构、按需读取、实时观察和续发基线。"""

import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import UUID

from helpers import (ReplayHarness, append_rows, isolated_env, make_background_finish,
                     make_background_start, make_reply, make_tool_planner,
                     make_user_input, transcript_logs, write_transcript)
import limits
from storage import files
from storage.records import canceled_task_id
from storage.transcript import TranscriptError, TranscriptReader


def message(step=1):
    task = f"c1/task-{step}"
    return {
        "id": str(UUID(int=step)), "recipient": "c1", "sender": task,
        "priority": "MESSAGE_PRIORITY_LOW", "hideFromUser": True,
        "content": f'Task id "{task}" was canceled with result:\nTool execution was canceled\nLog path: test',
        "sourceMetadata": {
            "conversationId": "c1", "rootConversationId": "c1", "stepIndex": step,
            "contentKind": "CONTENT_KIND_CONVERSATION",
            "tool": {"conversationId": "c1", "stepIndex": step,
                     "toolCall": {"name": "run_command", "args": "private-data"}},
        },
    }


def put_message(home, step=1):
    data = message(step)
    path = transcript_logs(home, "c1")[0].parent.parent / "messages" / (data["id"] + ".json")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data))
    return path


def background():
    return [make_user_input(0, "任务"), make_background_start("c1", 1),
            make_reply(2, "仅进度")]


class CancellationFileTests(unittest.TestCase):
    def test_matching_structured_host_message_only(self):
        original = message()
        self.assertEqual(canceled_task_id(original, "c1", original["id"]), "c1/task-1")
        for key, value in [
            ("id", "different"), ("recipient", "c2"), ("sender", "c1/task-2"),
            ("priority", "MESSAGE_PRIORITY_HIGH"), ("hideFromUser", False),
            ("content", "用户引用 " + original["content"]), ("content", "was canceled"),
            ("content", original["content"].replace("task-1", "task-2")),
            ("content", original["content"].replace("was canceled", "finished")),
            ("sourceMetadata", []), ("sourceMetadata.conversationId", "c2"),
            ("sourceMetadata.rootConversationId", "c2"), ("sourceMetadata.stepIndex", True),
            ("sourceMetadata.contentKind", "other"), ("sourceMetadata.tool", None),
            ("sourceMetadata.tool.conversationId", "c2"), ("sourceMetadata.tool.stepIndex", 2),
            ("sourceMetadata.tool.toolCall.name", "other"),
        ]:
            with self.subTest(key=key):
                data = message()
                parent = data
                *keys, leaf = key.split(".")
                for part in keys:
                    parent = parent[part]
                parent[leaf] = value
                self.assertIsNone(canceled_task_id(data, "c1", original["id"]))

    def test_bounded_read_incremental_cache_and_partial_writes(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            path = put_message(home)
            raw = path.read_bytes()
            path.write_bytes(raw[:70])
            reader = TranscriptReader("c1", root=home)
            pending = {"c1/task-1"}
            with mock.patch.object(files, "read_file", wraps=files.read_file) as read:
                self.assertFalse(reader.background_cancellations(set()))
                read.assert_not_called()
                self.assertFalse(reader.background_cancellations(pending))
                path.write_bytes(raw)
                self.assertFalse(reader.background_cancellations({"c1/task-2"}))
                self.assertEqual(reader.background_cancellations(pending), pending)
                self.assertEqual(read.call_count, 2)
                self.assertNotIn("private-data", repr(reader._messages))
                path.write_bytes(raw.replace(b"task-1", b"task-2"))
                self.assertFalse(reader.background_cancellations(pending))
                path.write_bytes(raw)
                with mock.patch.object(limits, "MAX_MESSAGE_BYTES", len(raw) - 1):
                    self.assertFalse(reader.background_cancellations(pending))
                with mock.patch.object(limits, "MAX_MESSAGE_FILES", 0):
                    self.assertFalse(reader.background_cancellations(pending))
                other = home / "outside"
                path.rename(other)
                path.symlink_to(other)
                self.assertFalse(reader.background_cancellations(pending))

    def test_cold_baseline_rechecks_cancellation_before_write(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_transcript(home, "c1", background())
            reader = TranscriptReader("c1", root=home)
            self.assertEqual(reader.baseline().pending, {"c1/task-1"})
            path = put_message(home)
            baseline = reader.baseline()
            self.assertFalse(baseline.pending)
            reader.verify_unchanged(baseline)
            path.write_text("{}")
            with self.assertRaises(TranscriptError):
                reader.verify_unchanged(baseline)
            self.assertEqual(reader.baseline().pending, {"c1/task-1"})


class BackgroundCancellationTests(unittest.IsolatedAsyncioTestCase):
    async def start(self, h):
        started = await h.app.dispatch("start", {
            "project_id": "p1", "environment_id": "w1", "prompt": "任务",
        }, h.next_req())
        await h.wait_until(lambda: h.obs_waiting, "首轮尚未完成")
        return started["task_id"]

    async def send(self, h):
        result = await h.app.dispatch("send", {
            "conversation_id": "c1", "prompt": "下一轮",
        }, h.next_req())
        self.assertEqual(result["delivery"], "accepted")
        self.assertEqual(h.agentapi_calls(), [["send-message", "--as-user", "c1", "下一轮"]])

    async def test_cancel_without_transcript_change_never_returns_progress_and_allows_send(self):
        for stop in (False, True, None):
            with self.subTest(stop=stop), tempfile.TemporaryDirectory() as td, isolated_env(Path(td)):
                async with ReplayHarness(Path(td), initial_rows=background()) as h:
                    task = await self.start(h)
                    if stop is not None:
                        await h.stop(fully_idle=stop)
                        await h.sync(task)
                    calls = len(h.get_calls)
                    put_message(h.home)
                    h.clock.advance(1)
                    await h.wait_until(lambda: h.app.manager.tasks[task].state == "verifying",
                                       "消息未触发取消复查")
                    self.assertEqual(len(h.get_calls), calls + 1)
                    self.assertIn(h.cid, h.app.manager.slots)
                    await h.advance_retry(task)
                    status = await h.wait_now(task)
                    self.assertEqual((status["state"], status["reason"], status["wait_outcome"]),
                                     ("uncertain", "background_canceled", "uncertain"))
                    self.assertEqual(status["pending_background"], 0)
                    self.assertNotIn("result", status)
                    self.assertNotIn("reply_step", status)
                    self.assertNotIn(h.cid, h.app.manager.slots)
                    self.assertEqual(h.app.manager.reserved_result_bytes(), 0)
                    self.assertEqual((await h.session_status())["activity"], "clear")
                    await self.send(h)
                    self.assertEqual(await h.wait_now(task), status)

    async def test_cold_send_after_restart(self):
        with tempfile.TemporaryDirectory() as td, isolated_env(Path(td)):
            put_message(Path(td))
            async with ReplayHarness(Path(td), initial_rows=background()) as h:
                await self.send(h)

    async def test_delayed_normal_stop_cannot_be_reused_by_later_reply(self):
        for separate in (False, True):
            with self.subTest(separate=separate), tempfile.TemporaryDirectory() as td, isolated_env(Path(td)):
                async with ReplayHarness(Path(td), initial_rows=background()) as h:
                    task = await self.start(h)
                    put_message(h.home)
                    await h.sync(task)
                    await h.stop()
                    if separate:
                        await h.sync(task)
                    append_rows(h.home, h.cid, [make_reply(3, "稍后的回复")])
                    await h.sync(task)
                    self.assertEqual(h.app.manager.tasks[task].state, "verifying")
                    self.assertIn(h.cid, h.app.manager.slots)
                    await h.stop()
                    await h.sync(task)
                    self.assertEqual((await h.status(task))["result"]["text"], "稍后的回复")

    async def test_late_progress_stop_cannot_block_cancel_recheck(self):
        with tempfile.TemporaryDirectory() as td, isolated_env(Path(td)):
            async with ReplayHarness(Path(td), initial_rows=background()) as h:
                task = await self.start(h)
                put_message(h.home)
                await h.sync(task)
                await h.stop(fully_idle=False)
                await h.sync(task)
                self.assertEqual(h.app.manager.tasks[task].state, "verifying")
                await h.advance_retry(task)
                self.assertEqual((await h.status(task))["reason"], "background_canceled")
                self.assertNotIn(h.cid, h.app.manager.slots)

    async def test_cancel_does_not_override_explicit_request_for_input(self):
        with tempfile.TemporaryDirectory() as td, isolated_env(Path(td)):
            async with ReplayHarness(Path(td), initial_rows=background()) as h:
                task = await self.start(h)
                await h.stop(fully_idle=False, reason="NEEDS_INPUT")
                await h.sync(task)
                put_message(h.home)
                await h.sync(task)
                self.assertEqual((await h.wait_now(task))["wait_outcome"], "attention")
                self.assertIn(h.cid, h.app.manager.slots)

    async def test_other_background_and_continuing_model_require_new_reply_and_stop(self):
        rows = background() + [make_background_start("c1", 3), make_reply(4, "仍是进度")]
        with tempfile.TemporaryDirectory() as td, isolated_env(Path(td)):
            async with ReplayHarness(Path(td), initial_rows=rows) as h:
                task = await self.start(h)
                await h.stop()
                await h.sync(task)
                put_message(h.home)
                await h.sync(task)
                record = h.app.manager.tasks[task]
                self.assertEqual((record.state, record.pending_background), ("running", 1))
                self.assertEqual(h.app.manager.slots[h.cid].background, {"c1/task-3"})
                h.run_state = "RUN_STATE_RUNNING"
                append_rows(h.home, h.cid, [make_background_finish(5, h.cid, 3)])
                await h.sync(task)
                self.assertEqual((record.state, record.pending_background), ("running", 0))
                h.run_state = "RUN_STATE_IDLE"
                append_rows(h.home, h.cid, [make_tool_planner(6), make_reply(7, "继续后的解释")])
                await h.sync(task)
                self.assertEqual(record.state, "verifying")
                await h.stop()
                await h.sync(task)
                self.assertEqual((await h.status(task))["result"]["text"], "继续后的解释")

    async def test_changed_message_or_new_activity_prevents_release(self):
        with tempfile.TemporaryDirectory() as td, isolated_env(Path(td)):
            async with ReplayHarness(Path(td), initial_rows=background()) as h:
                task = await self.start(h)
                path = put_message(h.home)
                await h.sync(task)
                record = h.app.manager.tasks[task]
                self.assertEqual(record.state, "verifying")
                path.write_text("{}")
                h.clock.advance(0.25)
                await h.sync(task)
                self.assertEqual((record.state, record.pending_background), ("running", 1))
                put_message(h.home)
                await h.sync(task)
                h.run_state = "RUN_STATE_RUNNING"
                h.clock.advance(0.25)
                await h.sync(task)
                self.assertEqual((record.state, record.pending_background), ("running", 0))
                self.assertIn(h.cid, h.app.manager.slots)
                h.run_state = "RUN_STATE_IDLE"
                append_rows(h.home, h.cid, [make_reply(3, "取消后的解释")])
                await h.stop()
                await h.sync(task)
                self.assertEqual((await h.status(task))["result"]["text"], "取消后的解释")

    async def test_explicit_round_cancel_takes_precedence_and_interjection_cannot_claim_result(self):
        for interject in (False, True):
            with self.subTest(interject=interject), tempfile.TemporaryDirectory() as td, isolated_env(Path(td)):
                async with ReplayHarness(Path(td), initial_rows=background()) as h:
                    task = await self.start(h)
                    put_message(h.home)
                    if interject:
                        append_rows(h.home, h.cid, [make_user_input(3, "人工"), make_reply(4, "人工回复")])
                    await h.stop(reason="NO_TOOL_CALL" if interject else "USER_CANCELED")
                    await h.sync(task)
                    status = await h.status(task)
                    self.assertEqual((status["state"], status["reason"]),
                                     ("uncertain", "ambiguous_input") if interject else
                                     ("canceled", "USER_CANCELED"))
                    self.assertNotIn("result", status)
                    self.assertNotIn(h.cid, h.app.manager.slots)

    async def test_no_pending_no_message_scan(self):
        with tempfile.TemporaryDirectory() as td, isolated_env(Path(td)):
            rows = [make_user_input(0, "任务")]
            async with ReplayHarness(Path(td), initial_rows=rows) as h:
                with mock.patch.object(TranscriptReader, "background_cancellations") as lookup:
                    task = await self.start(h)
                    append_rows(h.home, h.cid, [make_tool_planner(1)])
                    await h.sync(task)
                    lookup.assert_not_called()
