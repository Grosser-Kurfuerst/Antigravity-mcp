import asyncio
import json
import secrets
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from helpers import (isolated_env, simple_history, write_project_config,
                     write_transcript)

import conversations
import ipc
import observation
import sidecar
from hook import Stop


def req(number: int) -> str:
    return f"{number:032x}"


def cfg(pid="p1", env="w1"):
    return {"id": pid, "name": "项目", "environments": {
        "environments": [{"id": env, "name": env}]}}


def input_row(step, text):
    return {"step_index": step, "source": "USER_EXPLICIT", "type": "USER_INPUT",
            "status": "DONE", "content": f"<USER_REQUEST>\n{text}\n</USER_REQUEST>"}


def reply_row(step, text, model="gemini-4-neon-high"):
    return {"step_index": step, "source": "MODEL", "type": "PLANNER_RESPONSE",
            "status": "DONE", "model": model, "content": text}


def append_main(home, cid, rows):
    logs = home / ".gemini" / "antigravity" / "brain" / cid / ".system_generated" / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    with open(logs / "transcript.jsonl", "a", encoding="utf-8") as stream:
        for row in rows:
            stream.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")


def append_full(home, cid, rows):
    logs = home / ".gemini" / "antigravity" / "brain" / cid / ".system_generated" / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    with open(logs / "transcript_full.jsonl", "a", encoding="utf-8") as stream:
        for row in rows:
            stream.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")


class WaitTests(unittest.IsolatedAsyncioTestCase):
    def make_app(self, home, *, clock=None, send_calls=None):
        async def fake_get(cid):
            return conversations.Conversation(cid, "p1", "w1", "RUN_STATE_IDLE", ())

        async def fake_send(cid, prompt, *, model):
            if send_calls is not None:
                send_calls.append((cid, prompt, model))
            return conversations.WriteReceipt("accepted", cid, None, True)

        return sidecar.Sidecar(
            instance_id="a" * 32, get_conversation=fake_get,
            send_message=fake_send, clock=clock)

    async def inject_stop(self, app, cid, reason="NO_TOOL_CALL", fully_idle=True):
        inbox = app.inboxes[cid]
        while time.monotonic_ns() <= inbox.started_ns:
            await asyncio.sleep(0.001)
        await asyncio.sleep(0.002)
        self.assertTrue(app.receive_stop(Stop(
            cid, "", fully_idle, reason, time.monotonic_ns(),
            secrets.token_hex(16))))

    async def test_two_waiters_cancel_one_other_continues_timeout_then_rewait(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_project_config(home, "p1.json", cfg())
            write_transcript(home, "c1", simple_history("c1"))
            now = [1000.0]
            send_calls = []
            with mock.patch.object(observation, "BACKOFF", (0.01,) * 5):
                with isolated_env(home):
                    app = self.make_app(home, clock=lambda: now[0],
                                        send_calls=send_calls)
                    sent = await app.dispatch("send", {
                        "conversation_id": "c1", "prompt": "等待任务"}, req(1))
                    task_id = sent["task_id"]
                    self.assertEqual(sent["state"], "accepted")
                    slot = app.manager.slots["c1"]

                    w1 = asyncio.create_task(app.dispatch("wait", {
                        "task_id": task_id, "timeout_seconds": 30}, req(2)))
                    w2 = asyncio.create_task(app.dispatch("wait", {
                        "task_id": task_id, "timeout_seconds": 2}, req(3)))
                    deadline = time.monotonic() + 2
                    while len(slot.waiters) < 2 and time.monotonic() < deadline:
                        await asyncio.sleep(0.005)
                    self.assertEqual(len(slot.waiters), 2)

                    # 等待期间查询另一会话不影响当前任务。
                    other = await app.dispatch("status", {
                        "conversation_id": "c2"}, req(4))
                    self.assertEqual(other["conversation_id"], "c2")
                    self.assertIsNone(other["active_task_id"])

                    w1.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await w1
                    deadline = time.monotonic() + 2
                    while len(slot.waiters) != 1 and time.monotonic() < deadline:
                        await asyncio.sleep(0.005)
                    self.assertEqual(len(slot.waiters), 1)
                    self.assertIs(slot, app.manager.slots["c1"])
                    self.assertFalse(slot.observe.done())

                    # 单次超时不写入任务状态，也不增加发送次数。
                    now[0] = 1002.5
                    timed = await asyncio.wait_for(w2, 2)
                    self.assertEqual(timed["wait_outcome"], "timeout")
                    self.assertEqual(timed["state"], "accepted")
                    self.assertNotIn("result", timed)
                    self.assertEqual(slot.waiters, set())
                    current = await app.dispatch("status", {"task_id": task_id}, req(5))
                    self.assertEqual(current["state"], "accepted")
                    self.assertNotIn("result", current)
                    self.assertEqual(len(send_calls), 1)

                    # 证据到达后再次等待可以完成，旧超时没有取消观察任务。
                    append_main(home, "c1", [
                        input_row(2, "等待任务"), reply_row(3, "等待完成")])
                    append_full(home, "c1", [
                        input_row(2, "等待任务"), reply_row(3, "等待完成")])
                    await self.inject_stop(app, "c1")
                    waited = await app.dispatch("wait", {
                        "task_id": task_id, "timeout_seconds": 2}, req(6))
                    self.assertEqual(waited["wait_outcome"], "finished")
                    self.assertEqual(waited["state"], "completed")
                    self.assertEqual(waited["result"]["text"], "等待完成")
                    self.assertEqual(len(send_calls), 1)
                    self.assertNotIn("c1", app.manager.slots)

    async def test_connection_disconnect_only_removes_that_waiter(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_project_config(home, "p1.json", cfg())
            write_transcript(home, "c1", simple_history("c1"))
            sock_path = home / "control-test.sock"
            send_calls = []
            with mock.patch.object(observation, "BACKOFF", (0.01,) * 5):
                with isolated_env(home):
                    app = self.make_app(home, send_calls=send_calls)
                    sent = await app.dispatch("send", {
                        "conversation_id": "c1", "prompt": "断线等待"}, req(1))
                    task_id = sent["task_id"]
                    slot = app.manager.slots["c1"]

                    async def handler(reader, writer):
                        await app.handle_control(reader, writer)

                    server = await asyncio.start_unix_server(handler, path=str(sock_path))
                    try:
                        reader, writer = await asyncio.open_unix_connection(str(sock_path))
                        await ipc.read_frame(reader, ipc.CONTROL_LIMIT)
                        await ipc.write_frame(writer, {
                            "version": 1, "instance_id": "a" * 32,
                            "request_id": req(2), "op": "wait",
                            "args": {"task_id": task_id, "timeout_seconds": 30},
                        }, ipc.CONTROL_LIMIT)
                        deadline = time.monotonic() + 2
                        while len(slot.waiters) != 1 and time.monotonic() < deadline:
                            await asyncio.sleep(0.005)
                        self.assertEqual(len(slot.waiters), 1)
                        writer.close()
                        await writer.wait_closed()
                        deadline = time.monotonic() + 2
                        while slot.waiters and time.monotonic() < deadline:
                            await asyncio.sleep(0.005)
                        self.assertEqual(slot.waiters, set())
                        self.assertIs(slot, app.manager.slots["c1"])
                        self.assertFalse(slot.observe.done())
                        current = await app.dispatch("status", {"task_id": task_id}, req(3))
                        self.assertEqual(current["state"], "accepted")
                        self.assertEqual(len(send_calls), 1)

                        # 随后另一等待者可以完成。
                        waiter = asyncio.create_task(app.dispatch("wait", {
                            "task_id": task_id, "timeout_seconds": 5}, req(4)))
                        append_main(home, "c1", [
                            input_row(2, "断线等待"), reply_row(3, "仍可完成")])
                        append_full(home, "c1", [
                            input_row(2, "断线等待"), reply_row(3, "仍可完成")])
                        await self.inject_stop(app, "c1")
                        waited = await asyncio.wait_for(waiter, 2)
                        self.assertEqual(waited["state"], "completed")
                        self.assertEqual(waited["result"]["text"], "仍可完成")
                    finally:
                        server.close()
                        await server.wait_closed()

    async def test_long_non_bmp_result_pagination_and_wait_page_equality(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_project_config(home, "p1.json", cfg())
            write_transcript(home, "c1", simple_history("c1"))
            with isolated_env(home):
                app = self.make_app(home)
                sent = await app.dispatch("send", {
                    "conversation_id": "c1", "prompt": "长结果"}, req(1))
                task_id = sent["task_id"]
                text = "𠮷a" * 4149 + "𠮷"
                self.assertEqual(len(text), 8299)
                input_step = input_row(2, "长结果")
                truncated = reply_row(3, text[:12] + "…" + text[-12:])
                truncated["truncated_fields"] = ["content"]
                full_reply = reply_row(3, text)
                append_main(home, "c1", [input_step, truncated])
                append_full(home, "c1", [input_step, full_reply])
                await self.inject_stop(app, "c1")
                waited = await app.dispatch("wait", {
                    "task_id": task_id, "timeout_seconds": 2}, req(2))
                self.assertEqual(waited["wait_outcome"], "finished")
                self.assertEqual(waited["state"], "completed")
                first = waited["result"]
                self.assertEqual(len(first["text"]), 4096)
                self.assertTrue(first["truncated"])
                self.assertEqual(first["next_offset"], 4096)

                status_default = await app.dispatch("status", {
                    "task_id": task_id}, req(3))
                self.assertEqual(status_default["result"], first)
                self.assertNotIn("wait_outcome", status_default)

                second_page = await app.dispatch("status", {
                    "task_id": task_id, "offset": 4096, "limit": 4096}, req(4))
                second = second_page["result"]
                self.assertEqual(len(second["text"]), 4096)
                self.assertTrue(second["truncated"])
                self.assertEqual(second["next_offset"], 8192)

                third_page = await app.dispatch("status", {
                    "task_id": task_id, "offset": 8192, "limit": 4096}, req(5))
                third = third_page["result"]
                self.assertEqual(len(third["text"]), 107)
                self.assertFalse(third["truncated"])
                self.assertIsNone(third["next_offset"])
                self.assertEqual(first["text"] + second["text"] + third["text"], text)
                self.assertEqual(third_page["reply_step"], 3)

                empty = await app.dispatch("status", {
                    "task_id": task_id, "offset": 8299, "limit": 4096}, req(6))
                self.assertEqual(empty["result"], {
                    "text": "", "truncated": False, "next_offset": None})
                with self.assertRaises(sidecar.SidecarError) as ctx:
                    await app.dispatch("status", {
                        "task_id": task_id, "offset": 8300, "limit": 4096}, req(7))
                self.assertEqual(ctx.exception.code, "invalid_offset")
                with self.assertRaises(sidecar.SidecarError) as ctx:
                    await app.dispatch("status", {
                        "task_id": task_id, "offset": -1, "limit": 4096}, req(8))
                self.assertEqual(ctx.exception.code, "invalid_request")

                # 已完成后 --timeout 0 立即 finished 且返回同一首页。
                immediate = await app.dispatch("wait", {
                    "task_id": task_id, "timeout_seconds": 0}, req(9))
                self.assertEqual(immediate["wait_outcome"], "finished")
                self.assertEqual(immediate["result"], first)

    async def test_parallel_sessions_keep_independent_waits_and_results(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_project_config(home, "p1.json", cfg())
            write_transcript(home, "c1", simple_history("c1"))
            write_transcript(home, "c2", simple_history("c2"))
            send_calls = []
            with mock.patch.object(observation, "BACKOFF", (0.01,) * 5):
                with isolated_env(home):
                    app = self.make_app(home, send_calls=send_calls)
                    sent1 = await app.dispatch("send", {
                        "conversation_id": "c1", "prompt": "甲"}, req(1))
                    sent2 = await app.dispatch("send", {
                        "conversation_id": "c2", "prompt": "乙"}, req(2))
                    append_main(home, "c1", [
                        input_row(2, "甲"), reply_row(3, "结果甲")])
                    append_full(home, "c1", [
                        input_row(2, "甲"), reply_row(3, "结果甲")])
                    append_main(home, "c2", [
                        input_row(2, "乙"), reply_row(3, "结果乙")])
                    append_full(home, "c2", [
                        input_row(2, "乙"), reply_row(3, "结果乙")])
                    await self.inject_stop(app, "c1")
                    await self.inject_stop(app, "c2")
                    first, second = await asyncio.gather(
                        app.dispatch("wait", {
                            "task_id": sent1["task_id"], "timeout_seconds": 2}, req(3)),
                        app.dispatch("wait", {
                            "task_id": sent2["task_id"], "timeout_seconds": 2}, req(4)),
                    )
                    self.assertEqual(first["result"]["text"], "结果甲")
                    self.assertEqual(second["result"]["text"], "结果乙")
                    self.assertNotIn("c1", app.manager.slots)
                    self.assertNotIn("c2", app.manager.slots)
                    self.assertEqual(len(send_calls), 2)


    async def test_receipt_reject_and_not_sent_wake_inflight_waiters(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_project_config(home, "p1.json", cfg())
            for index, kind in enumerate(("rejected", "not_sent"), start=1):
                with self.subTest(kind=kind):
                    cid = f"c{index}"
                    write_transcript(home, cid, simple_history(cid))
                    entered = asyncio.Event()
                    gate = asyncio.Event()

                    async def fake_get(conversation_id):
                        return conversations.Conversation(
                            conversation_id, "p1", "w1", "RUN_STATE_IDLE", ())

                    async def fake_send(conversation_id, prompt, *, model):
                        entered.set()
                        await gate.wait()
                        if kind == "rejected":
                            return conversations.WriteReceipt(
                                "rejected", conversation_id, "model_rejected", True)
                        return conversations.WriteReceipt(
                            "not_sent", conversation_id, "upstream_unavailable", True)

                    instance_id = f"{index:032x}"
                    task_id = instance_id + "." + req(1)
                    app = sidecar.Sidecar(
                        instance_id=instance_id, get_conversation=fake_get,
                        send_message=fake_send)
                    with mock.patch.object(observation, "WAIT_POLL", 5.0):
                        with isolated_env(home):
                            send_task = asyncio.create_task(app.dispatch("send", {
                                "conversation_id": cid, "prompt": "回执拒绝"}, req(1)))
                            await asyncio.wait_for(entered.wait(), 2)
                            wait_task = asyncio.create_task(app.dispatch("wait", {
                                "task_id": task_id, "timeout_seconds": 30}, req(2)))
                            deadline = time.monotonic() + 2
                            while (not app.manager.slots[cid].waiters
                                   and time.monotonic() < deadline):
                                await asyncio.sleep(0.005)
                            self.assertTrue(app.manager.slots[cid].waiters)
                            gate.set()
                            if kind == "rejected":
                                data = await send_task
                                self.assertEqual(data["delivery"], "rejected")
                                self.assertEqual(data["state"], "failed")
                                waited = await asyncio.wait_for(wait_task, 1.0)
                                self.assertEqual(waited["wait_outcome"], "finished")
                                self.assertEqual((waited["state"], waited["reason"]),
                                                 ("failed", "model_rejected"))
                                self.assertEqual(waited["delivery"], "rejected")
                                self.assertNotIn("result", waited)
                                self.assertNotIn(cid, app.manager.slots)
                            else:
                                with self.assertRaises(sidecar.SidecarError) as ctx:
                                    await send_task
                                self.assertEqual(ctx.exception.code, "upstream_unavailable")
                                with self.assertRaises(sidecar.SidecarError) as wctx:
                                    await asyncio.wait_for(wait_task, 1.0)
                                self.assertEqual(wctx.exception.code, "task_unavailable")
                                self.assertNotIn(task_id, app.manager.tasks)
                                self.assertNotIn(cid, app.manager.slots)

    async def test_start_unknown_and_rejected_wake_inflight_waiters(self):
        cases = [
            ("unknown_no_id", conversations.WriteReceipt(
                "unknown", None, "timeout", False),
             "uncertain", "unknown", "timeout",
             "uncertain", "timeout"),
            ("rejected_no_id", conversations.WriteReceipt(
                "rejected", None, "model_rejected", False),
             "failed", "rejected", "model_rejected",
             "finished", "model_rejected"),
        ]
        for label, receipt, state0, delivery0, reason0, outcome, reason1 in cases:
            with self.subTest(case=label):
                with tempfile.TemporaryDirectory() as td:
                    home = Path(td)
                    write_project_config(home, "p1.json", cfg())
                    entered = asyncio.Event()
                    gate = asyncio.Event()

                    async def fake_get(conversation_id):
                        return conversations.Conversation(
                            conversation_id, "p1", "w1", "RUN_STATE_IDLE", ())

                    async def fake_create(project_id, prompt, *, environment_id,
                                          title, model):
                        entered.set()
                        await gate.wait()
                        return receipt

                    task_id = "a" * 32 + "." + req(1)
                    app = sidecar.Sidecar(
                        instance_id="a" * 32, get_conversation=fake_get,
                        create_conversation=fake_create)
                    with mock.patch.object(observation, "WAIT_POLL", 5.0):
                        with isolated_env(home):
                            start_task = asyncio.create_task(app.dispatch("start", {
                                "project_id": "p1", "environment_id": "w1",
                                "prompt": "创建拒绝"}, req(1)))
                            await asyncio.wait_for(entered.wait(), 2)
                            wait_task = asyncio.create_task(app.dispatch("wait", {
                                "task_id": task_id, "timeout_seconds": 30}, req(2)))
                            deadline = time.monotonic() + 2
                            while (task_id not in app.manager._orphan_waiters
                                   and time.monotonic() < deadline):
                                await asyncio.sleep(0.005)
                            self.assertIn(task_id, app.manager._orphan_waiters)
                            gate.set()
                            data = await start_task
                            self.assertEqual(data["state"], state0)
                            self.assertEqual(data["delivery"], delivery0)
                            self.assertEqual(data["reason"], reason0)
                            self.assertNotIn("conversation_id", data)
                            waited = await asyncio.wait_for(wait_task, 1.0)
                            self.assertEqual(waited["wait_outcome"], outcome)
                            self.assertEqual(waited["state"], state0)
                            self.assertEqual(waited["delivery"], delivery0)
                            if outcome == "finished":
                                self.assertEqual(waited["reason"], reason1)
                            else:
                                self.assertEqual(waited["reason"], reason0)

    async def test_start_initial_rejected_and_binding_conflict_wake_inflight_waiters(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_project_config(home, "p1.json", cfg())
            entered = asyncio.Event()
            gate = asyncio.Event()

            async def fake_get(conversation_id):
                return conversations.Conversation(
                    conversation_id, "p1", "w1", "RUN_STATE_IDLE", ())

            async def fake_create(project_id, prompt, *, environment_id, title, model):
                entered.set()
                await gate.wait()
                return conversations.WriteReceipt(
                    "initial_rejected", "c9", "first_input_rejected", True,
                    conversations.Conversation(
                        "c9", "p1", "w1", "RUN_STATE_IDLE", ()))

            app = sidecar.Sidecar(
                instance_id="a" * 32, get_conversation=fake_get,
                create_conversation=fake_create)
            task_id = "a" * 32 + "." + req(1)
            with mock.patch.object(observation, "WAIT_POLL", 5.0):
                with isolated_env(home):
                    start_task = asyncio.create_task(app.dispatch("start", {
                        "project_id": "p1", "environment_id": "w1",
                        "prompt": "首条拒绝"}, req(1)))
                    await asyncio.wait_for(entered.wait(), 2)
                    wait_task = asyncio.create_task(app.dispatch("wait", {
                        "task_id": task_id, "timeout_seconds": 30}, req(2)))
                    deadline = time.monotonic() + 2
                    while (task_id not in app.manager._orphan_waiters
                           and time.monotonic() < deadline):
                        await asyncio.sleep(0.005)
                    self.assertIn(task_id, app.manager._orphan_waiters)
                    gate.set()
                    data = await start_task
                    self.assertEqual(data["delivery"], "created_only")
                    self.assertEqual((data["state"], data["reason"]),
                                     ("failed", "first_input_rejected"))
                    waited = await asyncio.wait_for(wait_task, 1.0)
                    self.assertEqual(waited["wait_outcome"], "finished")
                    self.assertEqual(waited["delivery"], "created_only")
                    self.assertEqual((waited["state"], waited["reason"]),
                                     ("failed", "first_input_rejected"))
                    self.assertNotIn("result", waited)

            # 绑定冲突：已有会话占位时，第二个任务进入 uncertain/binding_conflict，等待者应及时唤醒。
            home2_dir = tempfile.TemporaryDirectory()
            self.addCleanup(home2_dir.cleanup)
            home2 = Path(home2_dir.name)
            write_project_config(home2, "p1.json", cfg())
            calls = [0]
            binding_entered = asyncio.Event()
            binding_gate = asyncio.Event()

            async def conflict_create(project_id, prompt, *, environment_id,
                                      title, model):
                calls[0] += 1
                if calls[0] == 1:
                    return conversations.WriteReceipt(
                        "created", "c1", None, True,
                        conversations.Conversation(
                            "c1", "p1", "w1", "RUN_STATE_IDLE", ()))
                binding_entered.set()
                await binding_gate.wait()
                return conversations.WriteReceipt(
                    "created", "c1", None, True,
                    conversations.Conversation(
                        "c1", "p1", "w1", "RUN_STATE_IDLE", ()))

            app2 = sidecar.Sidecar(
                instance_id="b" * 32, get_conversation=fake_get,
                create_conversation=conflict_create)
            with mock.patch.object(observation, "WAIT_POLL", 5.0):
                with isolated_env(home2):
                    first = await app2.dispatch("start", {
                        "project_id": "p1", "environment_id": "w1",
                        "prompt": "占用"}, req(10))
                    self.assertIn("c1", app2.manager.slots)
                    self.assertEqual(app2.manager.slots["c1"].task_id,
                                     first["task_id"])
                    second_id = "b" * 32 + "." + req(11)
                    second = asyncio.create_task(app2.dispatch("start", {
                        "project_id": "p1", "environment_id": "w1",
                        "prompt": "冲突"}, req(11)))
                    await asyncio.wait_for(binding_entered.wait(), 2)
                    second_wait = asyncio.create_task(app2.dispatch("wait", {
                        "task_id": second_id, "timeout_seconds": 30}, req(12)))
                    deadline = time.monotonic() + 2
                    while (second_id not in app2.manager._orphan_waiters
                           and time.monotonic() < deadline):
                        await asyncio.sleep(0.005)
                    self.assertIn(second_id, app2.manager._orphan_waiters)
                    binding_gate.set()
                    with self.assertRaises(sidecar.SidecarError) as ctx:
                        await second
                    self.assertEqual(ctx.exception.code, "binding_conflict")
                    data = await app2.dispatch("status", {
                        "task_id": second_id}, req(13))
                    self.assertEqual(data["delivery"], "created_only")
                    self.assertEqual((data["state"], data["reason"]),
                                     ("uncertain", "binding_conflict"))
                    waited = await asyncio.wait_for(second_wait, 1.0)
                    self.assertEqual(waited["wait_outcome"], "uncertain")
                    self.assertEqual(waited["delivery"], "created_only")
                    self.assertEqual((waited["state"], waited["reason"]),
                                     ("uncertain", "binding_conflict"))
                    self.assertEqual(app2.manager.slots["c1"].task_id,
                                     first["task_id"])


if __name__ == "__main__":
    unittest.main()
