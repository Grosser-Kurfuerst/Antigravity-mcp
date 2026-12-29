import asyncio
import secrets
import tempfile
import time
import unittest
from pathlib import Path

from helpers import (ReplayHarness, append_rows, isolated_env, make_reply,
                     make_tool_planner, make_user_input, simple_history,
                     write_long_rounds, write_project_config, write_transcript)

import sidecar
from hook import Stop
from observation.observer import StopInbox
from runtime import tasks
from storage.transcript import Baseline, ClearWitness, FileWitness, TranscriptCursor
from upstream import conversations


def req(number: int) -> str:
    return f"{number:032x}"


def cfg(pid="p1"):
    return {"id": pid, "name": "项目"}


class SnapshotOrderTests(unittest.IsolatedAsyncioTestCase):
    async def test_out_of_order_two_rounds_keep_independent_results_and_models(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_project_config(home, "p1.json", cfg())
            write_transcript(home, "c1", simple_history("c1"))

            async def fake_get(cid):
                return conversations.Conversation(cid, "p1", None, "RUN_STATE_IDLE", ())

            async def fake_send(cid, prompt, *, model):
                return conversations.WriteReceipt("accepted", cid, None, True)

            with isolated_env(home):
                app = sidecar.Sidecar(
                    instance_id="a" * 32, get_conversation=fake_get,
                    send_message=fake_send)

                async def stop_at(cid, fully_idle=True, reason="NO_TOOL_CALL"):
                    inbox = app.inboxes[cid]
                    while time.monotonic_ns() <= inbox.started_ns:
                        await asyncio.sleep(0.001)
                    now = time.monotonic_ns()
                    return app.receive_stop(Stop(
                        cid, "", fully_idle, reason, now, secrets.token_hex(16)))

                first = await app.dispatch("send", {
                    "conversation_id": "c1", "prompt": "第一轮",
                    "model": "neon-high",
                }, req(1))
                rows1 = [make_user_input(2, "第一轮")]
                rows1 += [make_tool_planner(step, "gemini-4-neon-high") for step in range(3, 12)]
                rows1.append(make_reply(12, "第一轮结果", model="gemini-4-neon-high"))
                append_rows(home, "c1", rows1)
                self.assertTrue(await stop_at("c1"))
                waited1 = await app.dispatch("wait", {
                    "task_id": first["task_id"], "timeout_seconds": 2}, req(2))
                self.assertEqual(waited1["state"], "completed")
                self.assertEqual(waited1["reply_step"], 12)
                self.assertEqual(waited1["result"]["text"], "第一轮结果")
                self.assertEqual(waited1["actual_model"], "gemini-4-neon-high")
                self.assertEqual(waited1["requested_model"], "gemini-4-neon-high")
                self.assertNotIn("c1", app.manager.slots)

                second = await app.dispatch("send", {
                    "conversation_id": "c1", "prompt": "第二轮",
                    "model": "neon-xhigh",
                }, req(3))
                rows2 = [make_user_input(13, "第二轮")]
                rows2 += [make_tool_planner(step, "gemini-4-neon-xhigh") for step in range(14, 18)]
                rows2.append(make_reply(18, "第二轮结果", model="gemini-4-neon-xhigh"))
                append_rows(home, "c1", rows2)
                self.assertTrue(await stop_at("c1"))
                waited2 = await app.dispatch("wait", {
                    "task_id": second["task_id"], "timeout_seconds": 2}, req(4))
                self.assertEqual(waited2["state"], "completed")
                self.assertEqual(waited2["reply_step"], 18)
                self.assertEqual(waited2["result"]["text"], "第二轮结果")
                self.assertEqual(waited2["actual_model"], "gemini-4-neon-xhigh")
                self.assertNotIn("c1", app.manager.slots)

                # 先取第二轮，再取第一轮：正文与模型各自独立。
                status2 = await app.dispatch("status", {"task_id": second["task_id"]}, req(5))
                status1 = await app.dispatch("status", {"task_id": first["task_id"]}, req(6))
                self.assertEqual(status2["result"]["text"], "第二轮结果")
                self.assertEqual(status2["actual_model"], "gemini-4-neon-xhigh")
                self.assertEqual(status2["input_step"], 13)
                self.assertEqual(status2["reply_step"], 18)
                self.assertEqual(status1["result"]["text"], "第一轮结果")
                self.assertEqual(status1["actual_model"], "gemini-4-neon-high")
                self.assertEqual(status1["input_step"], 2)
                self.assertEqual(status1["reply_step"], 12)
                snapshot1 = status1

                # 晚到的新轮次、人工插话与文件改写不改旧任务快照。
                append_rows(home, "c1", [
                    make_user_input(19, "人工插话"),
                    make_reply(20, "人工回复", model="gemini-4-neon-high"),
                ])
                await asyncio.sleep(0.05)
                again = await app.dispatch("status", {"task_id": first["task_id"]}, req(7))
                self.assertEqual(again, snapshot1)
                self.assertEqual(again["result"]["text"], "第一轮结果")
                self.assertEqual(again["actual_model"], "gemini-4-neon-high")


class ReleaseWakeTests(unittest.IsolatedAsyncioTestCase):
    async def test_release_slot_wakes_waiters_belonging_to_removed_slot(self):
        manager = tasks.TaskManager("a" * 32, inboxes={})
        task_id = "a" * 32 + "." + req(1)
        baseline = Baseline.empty("c1")
        record = manager.create_task(
            task_id, "send", req(1), "p1", None, None, "x")
        record.conversation_id = "c1"
        inbox = StopInbox("c1", started_ns=0)
        manager.bind_slot("c1", task_id, started_ns=0,
                          baseline=baseline, inbox=inbox)
        event = asyncio.Event()
        handle = manager.attach_waiter(record, event)
        self.assertFalse(event.is_set())
        manager.release_slot("c1", task_id, activity="clear")
        self.assertTrue(event.is_set())
        self.assertNotIn("c1", manager.slots)
        self.assertEqual(manager.session_activity["c1"], "clear")
        self.assertNotIn("c1", manager.session_clear_witness)
        manager.detach_waiter(handle, event)

        # 收紧 ClearWitness：裸游标或任意对象不得保存或补造归属。
        for number, invalid in enumerate((
                TranscriptCursor("c1"), object(),
                ClearWitness("c2", "p1", None, TranscriptCursor("c1"))), 2):
            next_id = manager.task_id(req(number))
            next_record = manager.create_task(
                next_id, "send", req(number), "p1", None, None, "x")
            next_record.conversation_id = "c1"
            manager.bind_slot(
                "c1", next_id, started_ns=0, baseline=Baseline.empty("c1"),
                inbox=StopInbox("c1", started_ns=0), activity="busy")
            manager.release_slot(
                "c1", next_id, activity="clear", clear_witness=invalid)
            self.assertNotIn("c1", manager.session_clear_witness)
            self.assertEqual(manager.session_activity["c1"], "clear")

        clear = ClearWitness(
            "c1", "p1", None, TranscriptCursor("c1"), full_witnesses=())
        final_id = manager.task_id(req(8))
        final_record = manager.create_task(
            final_id, "send", req(8), "p1", None, None, "x")
        final_record.conversation_id = "c1"
        manager.bind_slot(
            "c1", final_id, started_ns=0, baseline=Baseline.empty("c1"),
            inbox=StopInbox("c1", started_ns=0), activity="busy")
        manager.release_slot(
            "c1", final_id, activity="clear", clear_witness=clear)
        self.assertIs(manager.session_clear_witness["c1"], clear)


class ManagerReceiptOwnershipTests(unittest.IsolatedAsyncioTestCase):
    def _send_record(self, manager, number=1, cid="c1"):
        task_id = manager.task_id(req(number))
        record = manager.create_task(
            task_id, "send", req(number), "p1", "w1", None, "x")
        record.conversation_id = cid
        record.delivery = "accepted"
        record.state = "accepted"
        baseline = Baseline.empty(cid)
        record.baseline = baseline
        inbox = StopInbox(cid, started_ns=0)
        slot = manager.bind_slot(
            cid, task_id, started_ns=0, baseline=baseline, inbox=inbox)
        return record, slot

    def test_failed_bind_and_old_reservation_cannot_disturb_next_send(self):
        original = StopInbox("c1", started_ns=0)
        inboxes = {"c1": original}
        manager = tasks.TaskManager("a" * 32, inboxes=inboxes)
        old = manager.reserve("c1", req(1))
        with self.assertRaises(tasks.TaskError) as error:
            manager.register_send_task(
                manager.task_id(req(1)), req(1), conversation_id="c1",
                project_id="p1", environment_id="w1", run_state="RUN_STATE_IDLE",
                model=None, prompt="x", baseline=Baseline.empty("c1"),
                inbox=StopInbox("c1", started_ns=0), started_ns=0, reservation=old)
        self.assertEqual(error.exception.code, "busy")
        self.assertIs(inboxes["c1"], original)
        self.assertFalse(manager.tasks)
        self.assertFalse(manager.slots)
        self.assertEqual(manager.reserved_result_bytes(), 0)
        self.assertTrue(manager.reservation_valid(old))
        manager.release_reservation(old)
        del inboxes["c1"]
        current = manager.reserve("c1", req(2))
        manager.release_reservation(old)
        self.assertTrue(manager.reservation_valid(current))
        record, slot = manager.register_send_task(
            manager.task_id(req(2)), req(2), conversation_id="c1",
            project_id="p1", environment_id="w1", run_state="RUN_STATE_IDLE",
            model=None, prompt="y", baseline=Baseline.empty("c1"),
            inbox=StopInbox("c1", started_ns=0), started_ns=0, reservation=current)
        manager.release_slot("c1", manager.task_id(req(1)))
        self.assertIs(manager.slots["c1"], slot)
        self.assertIs(inboxes["c1"], slot.inbox)
        self.assertGreater(manager.reserved_result_bytes(), 0)
        self.assertTrue(manager.rollback_send_not_sent(record, slot, conversation_id="c1"))
        self.assertFalse(inboxes)
        self.assertEqual(manager.reserved_result_bytes(), 0)

    def test_known_time_must_precede_every_creation_in_same_project(self):
        manager = tasks.TaskManager("a" * 32, inboxes={})
        window = manager.open_create_window("t1", "p1")
        manager.mark_known("c1", window.opened_ns)
        self.assertTrue(manager.creation_blocks_send("c1", "p1"))
        self.assertFalse(manager.creation_blocks_send("c1", "p2"))
        manager.open_create_window("t2", "p1")
        self.assertTrue(manager.creation_blocks_send("c1", "p1"))
        manager.mark_known("c1", window.opened_ns - 1)
        manager.mark_known("c1", window.opened_ns + 1)
        self.assertFalse(manager.creation_blocks_send("c1", "p1"))
        self.assertTrue(manager.creation_blocks_send("other", "p1"))
        manager.close_create_window("t1")
        self.assertTrue(manager.creation_blocks_send("other", "p1"))
        manager.close_create_window("t2")
        self.assertFalse(manager.creation_blocks_send("other", "p1"))

    def test_frozen_result_charged_once_while_other_slot_reserves_capacity(self):
        manager = tasks.TaskManager("a" * 32, inboxes={},
                                    limits=tasks.Limits(max_result_bytes=6, max_total_result_bytes=12))
        first, slot = self._send_record(manager)
        other, _ = self._send_record(manager, 2, "c2")
        self.assertEqual(manager.reserved_result_bytes(), 12)
        self.assertTrue(manager.result_budget_ok(first.task_id, 6))
        self.assertFalse(manager.result_budget_ok("third", 1))
        self.assertTrue(manager.commit_observation(first, slot, tasks.ObservationCommit(
            state="completed", reason="NO_TOOL_CALL", activity="busy",
            result_text="你ok", reply_step=2, slot_version=slot.version)))
        self.assertEqual(manager.result_bytes_used, 5)
        self.assertEqual(manager.reserved_result_bytes(), 6)
        self.assertTrue(manager.commit_observation(first, slot, tasks.ObservationCommit(
            state="completed", reason="NO_TOOL_CALL", activity="clear",
            result_text="迟到", reply_step=4, slot_version=slot.version, release=True)))
        self.assertEqual((first.result_text, first.reply_step), ("你ok", 2))
        self.assertEqual(manager.result_bytes_used, 5)
        self.assertEqual(manager.reserved_result_bytes(), 6)
        self.assertEqual(manager.active_task_count(), 1)
        self.assertTrue(manager.result_budget_ok(other.task_id, 6))
        self.assertFalse(manager.result_budget_ok("third", 2))
        manager.release_slot("c2", other.task_id)
        self.assertEqual(manager.reserved_result_bytes(), 0)
        self.assertEqual(manager.result_bytes_used, 5)

    async def test_send_receipt_late_after_terminal_or_internal_error_is_ignored(self):
        manager = tasks.TaskManager("a" * 32, inboxes={})
        record, slot = self._send_record(manager)
        record.reply_step = 3
        record.result_text = "已完成快照"
        record.state = "completed"
        record.reason = "NO_TOOL_CALL"
        before = tasks.snapshot(record, offset=0, limit=4096)
        version = slot.version
        ignored = manager.apply_send_receipt(
            record, slot, conversation_id="c1", receipt_kind="rejected",
            receipt_conversation_id="c1", receipt_reason="model_rejected",
            target_verified=True)
        self.assertEqual(ignored, before)
        self.assertEqual(slot.version, version)
        self.assertFalse(manager.rollback_send_not_sent(
            record, slot, conversation_id="c1"))
        self.assertIn(record.task_id, manager.tasks)
        self.assertEqual(slot.version, version)

        record.state = "uncertain"
        record.reason = "internal_error"
        record.reply_step = None
        record.result_text = None
        frozen = tasks.snapshot(record)
        conflict = manager.apply_send_receipt(
            record, slot, conversation_id="c1", receipt_kind="unknown",
            receipt_conversation_id="other", receipt_reason="target_mismatch",
            target_verified=False)
        self.assertEqual(conflict, frozen)
        self.assertEqual(slot.version, version)

    async def test_receipt_and_commit_do_not_touch_replaced_slot_or_old_terminal(self):
        manager = tasks.TaskManager("a" * 32, inboxes={})
        old_record, old_slot = self._send_record(manager, 1, "c1")
        manager.release_slot("c1", old_record.task_id, activity="clear")
        new_record, new_slot = self._send_record(manager, 2, "c1")
        old_before = tasks.snapshot(old_record)
        new_before = tasks.snapshot(new_record)
        new_version = new_slot.version
        # 旧任务回执与旧观察提交都不得写入已替换的新占位或新任务。
        ignored = manager.apply_send_receipt(
            old_record, old_slot, conversation_id="c1",
            receipt_kind="unknown", receipt_conversation_id="c1",
            receipt_reason="timeout", target_verified=True)
        self.assertEqual(ignored, old_before)
        commit = tasks.ObservationCommit(
            state="uncertain", reason="target_mismatch", activity="unknown",
            delivery=tasks.KEEP, input_step=None, observed_models=(),
            actual_model=None)
        self.assertFalse(manager.commit_observation(old_record, old_slot, commit))
        self.assertIs(manager.slots["c1"], new_slot)
        self.assertEqual(new_slot.activity, "busy")
        self.assertEqual(new_slot.version, new_version)
        self.assertEqual(tasks.snapshot(new_record), new_before)
        self.assertEqual(tasks.snapshot(old_record), old_before)
        stale_commit = tasks.ObservationCommit(
            state="uncertain", reason="target_mismatch", activity="unknown",
            delivery=tasks.KEEP, input_step=None, observed_models=(),
            actual_model=None, slot_version=new_version - 1)
        self.assertFalse(manager.commit_observation(
            new_record, new_slot, stale_commit))
        self.assertEqual(tasks.snapshot(new_record), new_before)
        self.assertEqual(new_slot.version, new_version)
        self.assertEqual(new_slot.activity, "busy")

        # 旧终态任务的观察提交保留原快照，不被迟到目标冲突改写。
        terminal_record, terminal_slot = self._send_record(manager, 3, "c3")
        terminal_record.state = "completed"
        terminal_record.reason = "NO_TOOL_CALL"
        terminal_record.input_step = 0
        terminal_record.reply_step = 1
        terminal_record.result_text = "旧终态正文"
        terminal_before = tasks.snapshot(
            terminal_record, offset=0, limit=4096)
        self.assertTrue(manager.commit_observation(
            terminal_record, terminal_slot, commit))
        self.assertEqual(
            tasks.snapshot(terminal_record, offset=0, limit=4096),
            terminal_before)

    async def test_active_send_receipt_conflict_clears_claim_and_raises_version(self):
        manager = tasks.TaskManager("a" * 32, inboxes={})
        record, slot = self._send_record(manager)
        record.input_step = 0
        record.actual_model = "m"
        record.observed_models = ["m"]
        waiter = asyncio.Event()
        manager.attach_waiter(record, waiter)
        version = slot.version
        result = manager.apply_send_receipt(
            record, slot, conversation_id="c1", receipt_kind="unknown",
            receipt_conversation_id="c1", receipt_reason="target_mismatch",
            target_verified=False)
        self.assertEqual((result["state"], result["reason"]),
                         ("uncertain", "target_mismatch"))
        self.assertEqual(result["delivery"], "unknown")
        self.assertNotIn("input_step", result)
        self.assertNotIn("reply_step", result)
        self.assertIsNone(result["actual_model"])
        self.assertEqual(result["observed_models"], [])
        self.assertTrue(waiter.is_set())
        self.assertGreater(slot.version, version)
        self.assertIn("c1", manager.slots)

    async def test_binding_and_unbound_start_methods_reject_stale_identity(self):
        manager = tasks.TaskManager("a" * 32, inboxes={})
        record = manager.create_task(
            manager.task_id(req(1)), "start", req(1), "p1", "w1", None, "x")
        manager.remove_task(record.task_id)
        ignored = manager.settle_unbound_start(
            record, receipt_kind="unknown", reason="timeout")
        self.assertEqual((ignored["state"], ignored.get("delivery")),
                         ("dispatching", None))
        inbox = StopInbox("c1", started_ns=0)
        with self.assertRaises(tasks.TaskError) as ctx:
            manager.bind_start_conversation(
                record, "c1", baseline=Baseline.empty("c1"), inbox=inbox,
                started_ns=0)
        self.assertEqual(ctx.exception.code, "task_unavailable")
        self.assertNotIn("c1", manager.slots)
        # 有效任务可正常绑定，目标冲突冻结；迟到回执不再改写。
        started = manager.create_task(
            manager.task_id(req(2)), "start", req(2), "p1", "w1", None, "x")
        slot = manager.bind_start_conversation(
            started, "c2", baseline=Baseline.empty("c2"),
            inbox=StopInbox("c2", started_ns=0), started_ns=0)
        self.assertFalse(manager.verify_start_target(
            started, slot, project_id="p2", environment_id="w1",
            run_state="RUN_STATE_IDLE"))
        self.assertEqual((started.state, started.reason),
                         ("uncertain", "target_mismatch"))
        self.assertEqual(started.project_id, "p2")
        stale_snapshot = tasks.snapshot(started)
        late = manager.settle_start_receipt(
            started, slot, target_verified=True, receipt_kind="accepted",
            receipt_reason=None)
        self.assertEqual(late, stale_snapshot)

    async def test_start_discard_register_invalid_reservation_and_not_sent_rollback(self):
        manager = tasks.TaskManager("a" * 32, inboxes={})
        record = manager.create_task(
            manager.task_id(req(1)), "start", req(1), "p1", "w1", None, "x")
        self.assertTrue(manager.discard_unbound_start(record))
        self.assertNotIn(record.task_id, manager.tasks)
        self.assertFalse(manager.discard_unbound_start(record))

        inbox = StopInbox("c1", started_ns=0)
        invalid = tasks.Reservation("c1", req(2), 99)
        with self.assertRaises(tasks.TaskError) as ctx:
            manager.register_send_task(
                manager.task_id(req(2)), req(2), conversation_id="c1",
                project_id="p1", environment_id="w1",
                run_state="RUN_STATE_IDLE", model=None, prompt="x",
                baseline=Baseline.empty("c1"), inbox=inbox, started_ns=0,
                reservation=invalid)
        self.assertEqual(ctx.exception.code, "busy")
        self.assertEqual(manager.tasks, {})
        self.assertEqual(manager.slots, {})

        reservation = manager.reserve("c1", req(3))
        sent, slot = manager.register_send_task(
            manager.task_id(req(3)), req(3), conversation_id="c1",
            project_id="p1", environment_id="w1",
            run_state="RUN_STATE_IDLE", model=None, prompt="x",
            baseline=Baseline.empty("c1"), inbox=inbox, started_ns=0,
            reservation=reservation)
        self.assertEqual((sent.conversation_id, sent.state), ("c1", "dispatching"))
        self.assertIs(manager.slots["c1"], slot)
        self.assertEqual(manager.reservations, {})
        self.assertTrue(manager.rollback_send_not_sent(
            sent, slot, conversation_id="c1"))
        self.assertNotIn(sent.task_id, manager.tasks)
        self.assertNotIn("c1", manager.slots)


class BaselineRetentionTests(unittest.IsolatedAsyncioTestCase):
    @staticmethod
    def _long_baseline(cid="c1", count=128):
        witnesses = tuple(
            FileWitness("transcript_full.jsonl", 1, 2, 100 + index, 10,
                        f"digest-{index}", ((index, f"step-{index}"),))
            for index in range(count))
        return Baseline(
            cid, count - 1, "transcript.jsonl", 1, 2, 1000, "main-digest",
            frozenset(), 0, count - 1, "gemini-4-neon-high",
            full_witnesses=witnesses)

    async def test_terminal_and_release_drop_baseline_and_keep_clear_witness(self):
        manager = tasks.TaskManager("a" * 32, inboxes={})
        baseline = self._long_baseline()
        task_id = manager.task_id(req(1))
        record = manager.create_task(
            task_id, "send", req(1), "p1", None, None, "x")
        record.conversation_id = "c1"
        record.state = "accepted"
        record.delivery = "accepted"
        inbox = StopInbox("c1", started_ns=0)
        slot = manager.bind_slot(
            "c1", task_id, started_ns=0, baseline=baseline, inbox=inbox,
            activity="busy")
        record.baseline = baseline
        clear = ClearWitness(
            conversation_id="c1", project_id="p1", environment_id=None,
            cursor=TranscriptCursor("c1", last_step=255),
            full_witnesses=baseline.full_witnesses[:2],
            ending="NO_TOOL_CALL")
        text = "长文结果" * 3000
        commit = tasks.ObservationCommit(
            state="completed", reason="NO_TOOL_CALL", activity="clear",
            reply_step=255, result_text=text, background=frozenset(),
            last_notice_step=255, run_state="RUN_STATE_IDLE", stale=False,
            release=True, clear_witness=clear, slot_version=slot.version)
        self.assertTrue(manager.commit_observation(record, slot, commit))
        self.assertIsNone(record.baseline)
        self.assertIsNone(slot.baseline)
        self.assertNotIn("c1", manager.slots)
        preserved = manager.session_clear_witness["c1"]
        self.assertIsInstance(preserved, ClearWitness)
        self.assertEqual(preserved.full_witnesses, baseline.full_witnesses[:2])
        self.assertIn("c1", manager.session_activity)
        page = tasks.snapshot(record, offset=4096, limit=256)
        self.assertEqual(page["result"]["text"], text[4096:4096 + 256])
        self.assertTrue(page["result"]["truncated"])

        # 重复多轮后，终态任务不保留任何历史全文见证。
        for number in range(2, 6):
            record_n = self._make_task_with_baseline(manager, number)
            slot_n = manager.slots["c1"]
            clear_n = ClearWitness(
                conversation_id="c1", project_id="p1", environment_id=None,
                cursor=TranscriptCursor("c1", last_step=256 + number),
                full_witnesses=(), ending="NO_TOOL_CALL")
            manager.commit_observation(record_n, slot_n, tasks.ObservationCommit(
                state="completed", reason="NO_TOOL_CALL", activity="clear",
                reply_step=257 + number, result_text="完成",
                background=frozenset(), last_notice_step=257 + number,
                run_state="RUN_STATE_IDLE", stale=False, release=True,
                clear_witness=clear_n, slot_version=slot_n.version))
        held = [record for record in manager.tasks.values() if record.baseline]
        self.assertEqual(held, [])

    @staticmethod
    def _make_task_with_baseline(manager, number):
        baseline = BaselineRetentionTests._long_baseline()
        task_id = manager.task_id(req(number))
        record = manager.create_task(
            task_id, "send", req(number), "p1", None, None, "x")
        record.conversation_id = "c1"
        record.state = "accepted"
        record.delivery = "accepted"
        slot = manager.bind_slot(
            "c1", task_id, started_ns=0, baseline=baseline,
            inbox=StopInbox("c1", started_ns=0), activity="busy")
        record.baseline = baseline
        return record

    async def test_long_history_send_releases_baseline_across_multiple_dispatches(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home):
                async with ReplayHarness(home) as h:
                    _, _, _, _ = write_long_rounds(home, 32)
                    first = await h.app.dispatch("send", {
                        "conversation_id": "c1", "prompt": "第一轮续发",
                    }, h.next_req())
                    first_id = first["task_id"]
                    self.assertIsNone(h.app.manager.tasks[first_id].baseline)
                    rows = [make_user_input(64, "第一轮续发"),
                            make_reply(65, "第一轮结果")]
                    append_rows(home, "c1", rows)
                    await h.sync(first_id)
                    await h.stop(fully_idle=True)
                    await h.sync(first_id)
                    done = await h.status(first_id)
                    self.assertEqual((done["state"], done["reply_step"]),
                                     ("completed", 65))
                    self.assertIn("c1", h.app.manager.session_clear_witness)

                    second = await h.app.dispatch("send", {
                        "conversation_id": "c1", "prompt": "第二轮续发",
                    }, h.next_req())
                    second_id = second["task_id"]
                    self.assertIsNone(h.app.manager.tasks[second_id].baseline)
                    rows = [make_user_input(66, "第二轮续发"),
                            make_reply(67, "第二轮结果")]
                    append_rows(home, "c1", rows)
                    await h.sync(second_id)
                    await h.stop(fully_idle=True)
                    await h.sync(second_id)
                    done = await h.status(second_id)
                    self.assertEqual((done["state"], done["reply_step"]),
                                     ("completed", 67))
                    self.assertTrue(all(
                        record.baseline is None
                        or not record.baseline.full_witnesses
                        for record in h.app.manager.tasks.values()))


if __name__ == "__main__":
    unittest.main()
