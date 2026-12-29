import asyncio
import json
import os
import secrets
import socket
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

from helpers import (
    MockUpstream,
    isolated_env,
    read_recorded_args,
    run_cli,
    runtime_paths_for,
    simple_history,
    single_json,
    start_sidecar,
    stop_process,
    wait_sidecar_ready,
    write_agentapi_script,
    write_project_config,
    write_transcript,
)

import ipc
import sidecar
from hook import Stop
from observation.decision import Activity
from runtime import tasks
from storage.transcript import Baseline, TranscriptError
from upstream import agentapi, conversations


def req(number: int) -> str:
    return f"{number:032x}"


def project_config(pid="p1", envs=None):
    value = {"id": pid, "name": "项目"}
    if envs is not None:
        value["environments"] = {
            "environments": [{"id": env_id, "name": env_id} for env_id in envs]
        }
    return value


def baseline(cid="c1"):
    return Baseline(cid, 1, "transcript.jsonl", 1, 2, 10, "digest",
                    frozenset(), 0, 1, "gemini-4-neon-high")


class FakeTranscript:
    def __init__(self, *, pending=frozenset(), baseline_error=None, changed=False):
        self.pending = pending
        self.baseline_error = baseline_error
        self.changed = changed
        self.calls = 0
        self.verified = 0

    def baseline(self, clear_witness=None):
        self.calls += 1
        self.clear_witness = clear_witness
        if self.baseline_error:
            raise TranscriptError("activity_unknown", self.baseline_error)
        value = baseline()
        return Baseline(value.conversation_id, value.last_step, value.file_name,
                        value.dev, value.ino, value.consumed, value.digest,
                        frozenset(self.pending), value.input_step, value.reply_step,
                        value.reply_model)

    def verify_unchanged(self, value):
        self.verified += 1
        if self.changed:
            raise TranscriptError("activity_unknown", "记录已变化。")


class BaseDispatchTest(unittest.IsolatedAsyncioTestCase):
    def make_home(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        home = Path(temp.name)
        write_project_config(home, "p1.json", project_config("p1", ["w1"]))
        return home

    async def get_error(self, coro):
        with self.assertRaises(sidecar.SidecarError) as ctx:
            await coro
        return ctx.exception


class StartAndDedupTests(BaseDispatchTest):
    async def test_start_body_model_request_dedup_and_conflict(self):
        home = self.make_home()
        started = asyncio.Event()
        release = asyncio.Event()
        create_calls = []

        async def fake_create(project_id, prompt, *, environment_id, title, model):
            create_calls.append((project_id, prompt, environment_id, title, model))
            started.set()
            await release.wait()
            return conversations.WriteReceipt(
                "created", "c1", None, True,
                conversations.Conversation("c1", "p1", "w1", "RUN_STATE_IDLE", (), "标题"),
            )

        with isolated_env(home):
            app = sidecar.Sidecar(instance_id="a" * 32, create_conversation=fake_create)
            args = {
                "project_id": "p1", "environment_id": "w1", "title": "标题",
                "model": "gemini-4-unknown-model", "prompt": "第一行\n第二行 \"引号\" $x",
            }
            first = asyncio.create_task(app.dispatch("start", args, req(1)))
            await started.wait()
            second = asyncio.create_task(app.dispatch("start", dict(args), req(1)))
            await asyncio.sleep(0)
            release.set()
            data1 = await first
            data2 = await second
            self.assertEqual(len(create_calls), 1)
            self.assertEqual(create_calls[0], (
                "p1", args["prompt"], "w1", "标题", "gemini-4-unknown-model"))
            expected_id = "a" * 32 + "." + req(1)
            self.assertEqual(data1["task_id"], expected_id)
            self.assertEqual(data2, data1)
            self.assertEqual(data1["delivery"], "created_only")
            self.assertEqual(data1["state"], "uncertain")
            self.assertEqual(data1["conversation_id"], "c1")
            self.assertEqual(data1["project_id"], "p1")
            self.assertEqual(data1["environment_id"], "w1")
            self.assertEqual(data1["requested_model"], "gemini-4-unknown-model")
            self.assertEqual(data1["actual_model"], None)
            self.assertEqual(data1["observed_models"], [])
            self.assertEqual(data1["warnings"], [])
            self.assertNotIn("result", data1)
            self.assertNotIn("reply_step", data1)

            again = await app.dispatch("start", dict(args), req(1))
            self.assertEqual(again, data1)
            self.assertEqual(len(create_calls), 1)
            conflict = await self.get_error(
                app.dispatch("start", dict(args) | {"title": "改变"}, req(1)))
            self.assertEqual(conflict.code, "request_conflict")
            status = await app.dispatch("status", {"task_id": expected_id}, req(2))
            self.assertEqual(status, data1)

    async def test_resource_limit_does_not_write_and_caches_rejection(self):
        home = self.make_home()
        create_calls = []

        async def fake_create(project_id, prompt, *, environment_id, title, model):
            create_calls.append(prompt)
            return conversations.WriteReceipt(
                "created", "c1", None, True,
                conversations.Conversation("c1", "p1", None, "RUN_STATE_IDLE", ()),
            )

        with isolated_env(home):
            app = sidecar.Sidecar(
                instance_id="a" * 32, create_conversation=fake_create,
                limits=tasks.Limits(max_active_tasks=1, max_requests=10,
                                    max_cursors=2, cursor_idle_seconds=600.0))
            first = await app.dispatch(
                "start", {"project_id": "p1", "prompt": "one"}, req(1))
            self.assertEqual(first["delivery"], "created_only")
            error = await self.get_error(app.dispatch(
                "start", {"project_id": "p1", "prompt": "two"}, req(2)))
            self.assertEqual(error.code, "resource_limit")
            self.assertEqual(len(create_calls), 1)
            repeat = await self.get_error(app.dispatch(
                "start", {"project_id": "p1", "prompt": "two"}, req(2)))
            self.assertEqual(repeat.code, "resource_limit")
            conflict = await self.get_error(app.dispatch(
                "start", {"project_id": "p1", "prompt": "changed"}, req(2)))
            self.assertEqual(conflict.code, "request_conflict")
            self.assertEqual(len(create_calls), 1)
            missing = await self.get_error(app.dispatch(
                "status", {"task_id": "a" * 32 + "." + req(2)}, req(3)))
            self.assertEqual(missing.code, "task_unavailable")

    async def test_fingerprint_distinguishes_missing_and_null(self):
        home = self.make_home()
        writes = []

        async def fake_get(cid):
            raise conversations.ConversationError("target_unavailable", "不存在。")

        async def fake_send(cid, prompt, *, model):
            writes.append(cid)
            return conversations.WriteReceipt("accepted", cid, None, True)

        with isolated_env(home):
            app = sidecar.Sidecar(instance_id="a" * 32, get_conversation=fake_get,
                                  send_message=fake_send)
            first = await self.get_error(
                app.dispatch("send", {"conversation_id": "c1", "prompt": "x"}, req(1)))
            self.assertEqual(first.code, "target_unavailable")
            second = await self.get_error(
                app.dispatch("send", {"conversation_id": "c1", "prompt": "x",
                                      "expected_environment_id": None}, req(1)))
            self.assertEqual(second.code, "request_conflict")
            self.assertEqual(writes, [])

    async def test_not_sent_rolls_back_and_caches_error(self):
        home = self.make_home()
        create_calls = []

        async def fake_create(project_id, prompt, *, environment_id, title, model):
            create_calls.append(project_id)
            return conversations.WriteReceipt("not_sent", None, "upstream_unavailable", False)

        with isolated_env(home):
            app = sidecar.Sidecar(instance_id="a" * 32, create_conversation=fake_create)
            for index in range(2):
                error = await self.get_error(app.dispatch(
                    "start", {"project_id": "p1", "prompt": "x"}, req(1)))
                self.assertEqual(error.code, "upstream_unavailable")
            self.assertEqual(len(create_calls), 1)
            expected_id = "a" * 32 + "." + req(1)
            error = await self.get_error(
                app.dispatch("status", {"task_id": expected_id}, req(2)))
            self.assertEqual(error.code, "task_unavailable")
            self.assertEqual(app.manager.create_windows, {})
            self.assertEqual(app.inboxes, {})

    async def test_create_receipt_variants_preserve_id_and_target_facts(self):
        home = self.make_home()
        receipts = []
        gets = []

        async def fake_create(project_id, prompt, *, environment_id, title, model):
            return receipts.pop(0)

        async def fake_get(cid):
            gets.append(cid)
            return conversations.Conversation(cid, "p1", "w1", "RUN_STATE_IDLE", ())

        with isolated_env(home):
            app = sidecar.Sidecar(instance_id="a" * 32, create_conversation=fake_create,
                                  get_conversation=fake_get)

            receipt_unknown_id = conversations.WriteReceipt("unknown", "c9", "timeout", True)
            receipts.append(receipt_unknown_id)
            # 即使 kind=unknown，只要已有可信 ID，也走 created 保护。
            data = await app.dispatch("start", {"project_id": "p1", "environment_id": "w1",
                                                "prompt": "x"}, req(1))
            self.assertEqual(data["delivery"], "created_only")
            self.assertEqual(data["state"], "uncertain")
            self.assertEqual(data["conversation_id"], "c9")
            self.assertIn("c9", app.manager.slots)
            self.assertNotIn("result", data)

            # 创建响应缺元数据时补 get，目标不符报告 target_mismatch 并保留实际 ID。
            meta_missing = conversations.WriteReceipt("created", "c10", "target_unverified", False)
            receipts.append(meta_missing)

            async def mismatch_get(cid):
                gets.append(cid)
                return conversations.Conversation(cid, "p2", "w9", "RUN_STATE_IDLE", ())

            app._get_conversation = mismatch_get
            data = await app.dispatch("start", {"project_id": "p1", "environment_id": "w1",
                                                "prompt": "x"}, req(2))
            self.assertEqual(data["delivery"], "created_only")
            self.assertEqual(data["state"], "uncertain")
            self.assertEqual(data["reason"], "target_mismatch")
            self.assertEqual(data["conversation_id"], "c10")
            self.assertEqual(data["project_id"], "p2")
            self.assertEqual(data["environment_id"], "w9")
            self.assertEqual(data["requested_target"], {
                "project_id": "p1", "environment_id": "w1"})
            self.assertIn("c10", app.manager.slots)

            # 核实失败保留 uncertain 与实际 ID，不自动重试创建。
            receipts.append(conversations.WriteReceipt("created", "c11", "target_unverified", False))

            async def fail_get(cid):
                gets.append(cid)
                raise conversations.ConversationError("upstream_unavailable",
                                                      conversations.UPSTREAM_MESSAGE)

            app._get_conversation = fail_get
            data = await app.dispatch("start", {"project_id": "p1", "environment_id": "w1",
                                                "prompt": "x"}, req(3))
            self.assertEqual(data["delivery"], "created_only")
            self.assertEqual(data["state"], "uncertain")
            self.assertEqual(data["reason"], "upstream_unavailable")
            self.assertEqual(data["conversation_id"], "c11")
            self.assertIn("c11", app.manager.slots)
            self.assertTrue(data["stale"])

            # 已知活动目标失联时暂停新的上游写入。
            paused = await self.get_error(app.dispatch(
                "start", {"project_id": "p1", "environment_id": "w1",
                          "prompt": "暂停"}, req(40)))
            self.assertEqual(paused.code, "upstream_unavailable")

            # 另起实例验证其余回执形态；无 ID 的未知不能按同名认领。
            app2 = sidecar.Sidecar(instance_id="b" * 32, create_conversation=fake_create)
            receipts.append(conversations.WriteReceipt("unknown", None, "timeout", False))
            data = await app2.dispatch("start", {"project_id": "p1", "environment_id": "w1",
                                                 "prompt": "x"}, req(4))
            self.assertEqual(data["delivery"], "unknown")
            self.assertEqual(data["state"], "uncertain")
            self.assertEqual(data["reason"], "timeout")
            self.assertNotIn("conversation_id", data)
            self.assertEqual(app2.manager.create_windows, {})

            # initial_rejected 保留 ID 和占位，不补发。
            receipts.append(conversations.WriteReceipt(
                "initial_rejected", "c12", "first_input_rejected", True,
                conversations.Conversation("c12", "p1", "w1", "RUN_STATE_IDLE", ()),
            ))
            data = await app2.dispatch("start", {"project_id": "p1", "environment_id": "w1",
                                                 "prompt": "x"}, req(5))
            self.assertEqual(data["delivery"], "created_only")
            self.assertEqual(data["state"], "failed")
            self.assertEqual(data["reason"], "first_input_rejected")
            self.assertEqual(data["conversation_id"], "c12")
            self.assertIn("c12", app2.manager.slots)

    async def test_binding_conflict_keeps_old_task_and_records_new_facts(self):
        home = self.make_home()
        create_calls = []
        observers = []

        async def fake_create(project_id, prompt, *, environment_id, title, model):
            create_calls.append(prompt)
            return conversations.WriteReceipt(
                "created", "c1", None, True,
                conversations.Conversation("c1", "p1", "w1", "RUN_STATE_IDLE", ()),
            )

        with isolated_env(home):
            app = sidecar.Sidecar(
                instance_id="a" * 32, create_conversation=fake_create,
                observer_factory=lambda record, slot, inbox: observers.append(
                    (record.task_id, slot.task_id, inbox.cid)))
            first = await app.dispatch("start", {"project_id": "p1",
                                                 "environment_id": "w1",
                                                 "prompt": "one"}, req(1))
            self.assertIn("c1", app.manager.slots)
            old_task = first["task_id"]
            error = await self.get_error(app.dispatch(
                "start", {"project_id": "p1", "environment_id": "w1",
                          "prompt": "two"}, req(2)))
            self.assertEqual(error.code, "binding_conflict")
            self.assertEqual(error.extra["conversation_id"], "c1")
            new_task = error.extra["task_id"]
            self.assertEqual(new_task, "a" * 32 + "." + req(2))
            self.assertEqual(app.manager.slots["c1"].task_id, old_task)
            snapshot = await app.dispatch("status", {"task_id": new_task}, req(3))
            self.assertEqual(snapshot["state"], "uncertain")
            self.assertEqual(snapshot["delivery"], "created_only")
            self.assertEqual(snapshot["reason"], "binding_conflict")
            self.assertEqual(snapshot["conversation_id"], "c1")
            self.assertEqual(len(create_calls), 2)
            self.assertEqual(len(observers), 1)
            self.assertEqual(observers[0][1], old_task)


class SendStateAndRaceTests(BaseDispatchTest):
    async def test_two_concurrent_sends_and_active_slot_protection(self):
        home = self.make_home()
        entered = asyncio.Event()
        release = asyncio.Event()
        get_calls = []
        send_calls = []

        async def fake_get(cid):
            get_calls.append(cid)
            entered.set()
            await release.wait()
            return conversations.Conversation(cid, "p1", "w1", "RUN_STATE_IDLE", ())

        async def fake_send(cid, prompt, *, model):
            send_calls.append((cid, prompt, model))
            return conversations.WriteReceipt("accepted", cid, None, True)

        with isolated_env(home):
            app = sidecar.Sidecar(
                instance_id="a" * 32, get_conversation=fake_get,
                send_message=fake_send, transcript_reader=lambda cid: FakeTranscript(),
                observer_factory=lambda *_: None)
            first = asyncio.create_task(app.dispatch(
                "send", {"conversation_id": "c1", "prompt": "one"}, req(1)))
            await entered.wait()
            error = await self.get_error(app.dispatch(
                "send", {"conversation_id": "c1", "prompt": "two"}, req(2)))
            self.assertEqual(error.code, "busy")
            self.assertEqual(send_calls, [])
            release.set()
            snapshot = await first
            self.assertEqual(snapshot["delivery"], "accepted")
            self.assertEqual(snapshot["state"], "accepted")
            self.assertEqual(len(send_calls), 1)
            error = await self.get_error(app.dispatch(
                "send", {"conversation_id": "c1", "prompt": "three"}, req(3)))
            self.assertEqual(error.code, "busy")
            self.assertEqual(len(send_calls), 1)
            # 相同 ID 相同参数返回当前快照，不重新写入。
            repeat = await app.dispatch(
                "send", {"conversation_id": "c1", "prompt": "one"}, req(1))
            self.assertEqual(repeat, snapshot)
            self.assertEqual(len(send_calls), 1)
            session = await app.dispatch(
                "status", {"conversation_id": "c1"}, req(4))
            self.assertEqual(session["active_task_id"], snapshot["task_id"])
            self.assertEqual(session["activity"], "busy")

    async def test_create_send_race_in_both_orders_and_early_stop(self):
        for create_first in (True, False):
            with self.subTest(create_first=create_first):
                home = self.make_home()
                create_started = asyncio.Event()
                release_create = asyncio.Event()
                get_entered = asyncio.Event()
                release_get = asyncio.Event()
                create_calls = []
                send_calls = []
                observers = []

                async def fake_create(project_id, prompt, *, environment_id, title, model):
                    create_calls.append(prompt)
                    create_started.set()
                    await release_create.wait()
                    return conversations.WriteReceipt("created", "c1", None, True)

                async def fake_get(cid):
                    get_entered.set()
                    await release_get.wait()
                    return conversations.Conversation(cid, "p1", "w1", "RUN_STATE_IDLE", ())

                async def fake_send(cid, prompt, *, model):
                    send_calls.append((cid, prompt))
                    return conversations.WriteReceipt("accepted", cid, None, True)

                with isolated_env(home):
                    app = sidecar.Sidecar(
                        instance_id="a" * 32, create_conversation=fake_create,
                        get_conversation=fake_get, send_message=fake_send,
                        transcript_reader=lambda cid: FakeTranscript(),
                        observer_factory=lambda record, slot, inbox: observers.append(
                            (record.task_id, slot.task_id, inbox.cid)))
                    start_task = asyncio.create_task(app.dispatch(
                        "start", {"project_id": "p1", "environment_id": "w1",
                                  "prompt": "new"}, req(1)))
                    await create_started.wait()
                    start_task_id = "a" * 32 + "." + req(1)
                    window = app.manager.create_windows[start_task_id]
                    while time.monotonic_ns() <= window.opened_ns:
                        pass
                    stop = Stop("c1", "", True, "NO_TOOL_CALL",
                                time.monotonic_ns(), secrets.token_hex(16))
                    self.assertTrue(app.receive_stop(stop))
                    self.assertEqual(app.inboxes, {})
                    self.assertEqual(len(window.stops), 1)

                    send_task = asyncio.create_task(app.dispatch(
                        "send", {"conversation_id": "c1", "prompt": "second"}, req(2)))
                    await get_entered.wait()
                    if create_first:
                        release_create.set()
                        start_data = await start_task
                        self.assertIn("c1", app.inboxes)
                        timeline = await app.inboxes["c1"].next_activity()
                        self.assertEqual(timeline, Activity(True, "NO_TOOL_CALL"))
                        release_get.set()
                        error = await self.get_error(send_task)
                        self.assertEqual(error.code, "busy")
                    else:
                        release_get.set()
                        error = await self.get_error(send_task)
                        self.assertEqual(error.code, "busy")
                        self.assertNotIn("c1", app.inboxes)
                        release_create.set()
                        start_data = await start_task
                        timeline = await app.inboxes["c1"].next_activity()
                        self.assertEqual(timeline, Activity(True, "NO_TOOL_CALL"))
                    self.assertEqual(start_data["delivery"], "created_only")
                    self.assertEqual(start_data["state"], "uncertain")
                    self.assertEqual(start_data["conversation_id"], "c1")
                    self.assertEqual(start_data["task_id"], start_task_id)
                    self.assertEqual(app.manager.slots["c1"].task_id, start_task_id)
                    self.assertEqual(send_calls, [])
                    self.assertEqual(len(create_calls), 1)
                    self.assertEqual(observers, [(start_task_id, start_task_id, "c1")])

    async def test_parallel_creates_isolated_windows_and_stop_attribution(self):
        home = self.make_home()
        release = asyncio.Event()
        entered = []
        create_calls = []
        observers = []

        async def fake_create(project_id, prompt, *, environment_id, title, model):
            create_calls.append(prompt)
            entered.append(prompt)
            if len(entered) == 2:
                both_entered.set()
            await release.wait()
            cid = "c1" if prompt == "a" else "c2"
            return conversations.WriteReceipt(
                "created", cid, None, True,
                conversations.Conversation(cid, "p1", None, "RUN_STATE_IDLE", ()),
            )

        both_entered = asyncio.Event()
        with isolated_env(home):
            app = sidecar.Sidecar(
                instance_id="a" * 32, create_conversation=fake_create,
                observer_factory=lambda record, slot, inbox: observers.append(
                    (record.task_id, slot.task_id, inbox.cid)))
            first = asyncio.create_task(app.dispatch(
                "start", {"project_id": "p1", "prompt": "a"}, req(1)))
            second = asyncio.create_task(app.dispatch(
                "start", {"project_id": "p1", "prompt": "b"}, req(2)))
            await both_entered.wait()
            self.assertEqual(len(app.manager.create_windows), 2)
            windows = list(app.manager.create_windows.values())
            opened = max(window.opened_ns for window in windows)
            while time.monotonic_ns() <= opened:
                pass
            stop = Stop("c1", "", True, "NO_TOOL_CALL",
                        time.monotonic_ns(), secrets.token_hex(16))
            self.assertTrue(app.receive_stop(stop))
            self.assertTrue(all(len(window.stops) == 1 for window in windows))
            release.set()
            data1, data2 = await asyncio.gather(first, second)
            self.assertEqual({data1["conversation_id"], data2["conversation_id"]},
                             {"c1", "c2"})
            self.assertEqual(len(create_calls), 2)
            self.assertEqual(len(observers), 2)
            self.assertEqual(app.manager.slots["c1"].task_id, data1["task_id"])
            self.assertEqual(app.manager.slots["c2"].task_id, data2["task_id"])
            self.assertNotEqual(data1["task_id"], data2["task_id"])
            activity = await app.inboxes["c1"].next_activity()
            self.assertEqual(activity, Activity(True, "NO_TOOL_CALL"))
            with self.assertRaises((TimeoutError, asyncio.TimeoutError)):
                await asyncio.wait_for(app.inboxes["c2"].next_activity(), 0.05)

    async def test_preexisting_session_can_send_during_create_window(self):
        home = self.make_home()
        create_started = asyncio.Event()
        release_create = asyncio.Event()
        create_calls = []
        send_calls = []

        async def fake_get(cid):
            return conversations.Conversation(cid, "p1", "w1", "RUN_STATE_IDLE", ())

        async def fake_create(project_id, prompt, *, environment_id, title, model):
            create_calls.append(prompt)
            create_started.set()
            await release_create.wait()
            return conversations.WriteReceipt("created", "c1", None, True)

        async def fake_send(cid, prompt, *, model):
            send_calls.append((cid, prompt))
            return conversations.WriteReceipt("accepted", cid, None, True)

        with isolated_env(home):
            app = sidecar.Sidecar(
                instance_id="a" * 32, get_conversation=fake_get,
                create_conversation=fake_create, send_message=fake_send,
                transcript_reader=lambda cid: FakeTranscript(),
                observer_factory=lambda *_: None)
            status = await app.dispatch("status", {"conversation_id": "c1"}, req(1))
            self.assertEqual(status["active_task_id"], None)
            start_task = asyncio.create_task(app.dispatch(
                "start", {"project_id": "p1", "prompt": "new"}, req(2)))
            await create_started.wait()
            sent = await app.dispatch(
                "send", {"conversation_id": "c1", "prompt": "old"}, req(3))
            self.assertEqual(sent["delivery"], "accepted")
            self.assertEqual(len(send_calls), 1)
            self.assertEqual(len(create_calls), 1)
            release_create.set()
            error = await self.get_error(start_task)
            self.assertEqual(error.code, "binding_conflict")
            self.assertEqual(app.manager.slots["c1"].task_id, sent["task_id"])
            new_task_id = error.extra["task_id"]
            record = await app.dispatch("status", {"task_id": new_task_id}, req(4))
            self.assertEqual(record["reason"], "binding_conflict")
            self.assertEqual(record["conversation_id"], "c1")

    async def test_early_stop_window_overflow_and_unmatched_filter(self):
        for overflow in (False, True):
            with self.subTest(overflow=overflow):
                home = self.make_home()
                create_started = asyncio.Event()
                release_create = asyncio.Event()

                async def fake_create(project_id, prompt, *, environment_id, title, model):
                    create_started.set()
                    await release_create.wait()
                    return conversations.WriteReceipt("created", "c1", None, True)

                with isolated_env(home):
                    app = sidecar.Sidecar(instance_id="a" * 32,
                                          create_conversation=fake_create,
                                          transcript_reader=lambda cid: FakeTranscript(),
                                          observer_factory=lambda *_: None)
                    task = asyncio.create_task(app.dispatch(
                        "start", {"project_id": "p1", "prompt": "x"}, req(1)))
                    await create_started.wait()
                    task_id = "a" * 32 + "." + req(1)
                    window = app.manager.create_windows[task_id]
                    while time.monotonic_ns() <= window.opened_ns:
                        pass
                    if overflow:
                        now = time.monotonic_ns()
                        for index in range(65):
                            app.receive_stop(Stop(
                                "c1", "", index % 2 == 0, "NO_TOOL_CALL",
                                now, secrets.token_hex(16)))
                    else:
                        now1 = time.monotonic_ns()
                        self.assertTrue(app.receive_stop(Stop(
                            "other", "", True, "NO_TOOL_CALL", now1,
                            secrets.token_hex(16))))
                        while time.monotonic_ns() <= now1:
                            pass
                        now2 = time.monotonic_ns()
                        self.assertTrue(app.receive_stop(Stop(
                            "c1", "", True, "NO_TOOL_CALL", now2,
                            secrets.token_hex(16))))
                    release_create.set()
                    data = await task
                    self.assertEqual(data["conversation_id"], "c1")
                    activity = await app.inboxes["c1"].next_activity()
                    if overflow:
                        self.assertEqual(activity, Activity(False, "event_gap"))
                    else:
                        self.assertEqual(activity, Activity(True, "NO_TOOL_CALL"))


class DispatchSafetyTests(BaseDispatchTest):
    async def test_send_target_change_between_verifications_is_target_mismatch(self):
        home = self.make_home()
        responses = [
            conversations.Conversation("c1", "p1", None, "RUN_STATE_IDLE", ()),
            conversations.Conversation("c1", "p1", "w1", "RUN_STATE_IDLE", ()),
        ]
        get_calls = []
        send_calls = []

        async def fake_get(cid):
            get_calls.append(cid)
            return responses[min(len(get_calls) - 1, 1)]

        async def fake_send(cid, prompt, *, model):
            send_calls.append(cid)
            return conversations.WriteReceipt("accepted", cid, None, True)

        with isolated_env(home):
            app = sidecar.Sidecar(
                instance_id="a" * 32, get_conversation=fake_get,
                send_message=fake_send, transcript_reader=lambda cid: FakeTranscript(),
                observer_factory=lambda *_: None)
            error = await self.get_error(app.dispatch(
                "send", {"conversation_id": "c1", "prompt": "x"}, req(1)))
            self.assertEqual(error.code, "target_mismatch")
            self.assertEqual(len(get_calls), 2)
            self.assertEqual(send_calls, [])
            self.assertEqual(app.manager.tasks, {})
            self.assertEqual(app.manager.slots, {})
            self.assertEqual(app.manager.reservations, {})

    async def test_concurrent_capacity_rechecked_before_formal_registration(self):
        home = self.make_home()
        release = asyncio.Event()
        both_entered = asyncio.Event()
        entered = 0
        send_calls = []

        async def fake_get(cid):
            nonlocal entered
            entered += 1
            if entered == 2:
                both_entered.set()
            await release.wait()
            return conversations.Conversation(cid, "p1", "w1", "RUN_STATE_IDLE", ())

        async def fake_send(cid, prompt, *, model):
            send_calls.append(cid)
            return conversations.WriteReceipt("accepted", cid, None, True)

        with isolated_env(home):
            app = sidecar.Sidecar(
                instance_id="a" * 32, get_conversation=fake_get,
                send_message=fake_send, transcript_reader=lambda cid: FakeTranscript(),
                observer_factory=lambda *_: None,
                limits=tasks.Limits(max_active_tasks=1, max_requests=10,
                                    max_cursors=2, cursor_idle_seconds=600.0))
            first = asyncio.create_task(app.dispatch(
                "send", {"conversation_id": "c1", "prompt": "one"}, req(1)))
            second = asyncio.create_task(app.dispatch(
                "send", {"conversation_id": "c2", "prompt": "two"}, req(2)))
            await both_entered.wait()
            release.set()
            results = await asyncio.gather(first, second, return_exceptions=True)
            accepted = [value for value in results
                        if isinstance(value, dict) and value.get("delivery") == "accepted"]
            errors = [value for value in results if isinstance(value, sidecar.SidecarError)]
            self.assertEqual(len(accepted), 1)
            self.assertEqual(len(errors), 1)
            self.assertEqual(errors[0].code, "resource_limit")
            self.assertEqual(len(send_calls), 1)
            self.assertEqual(len(app.manager.tasks), 1)
            self.assertEqual(len(app.manager.slots), 1)
            self.assertEqual(app.manager.reservations, {})

    async def test_read_operations_do_not_fill_request_registry(self):
        home = self.make_home()

        async def fake_create(project_id, prompt, *, environment_id, title, model):
            return conversations.WriteReceipt(
                "created", "c1", None, True,
                conversations.Conversation("c1", "p1", None, "RUN_STATE_IDLE", ()))

        with isolated_env(home):
            app = sidecar.Sidecar(
                instance_id="a" * 32, create_conversation=fake_create,
                limits=tasks.Limits(max_active_tasks=10, max_requests=2,
                                    max_cursors=2, cursor_idle_seconds=600.0))
            created = await app.dispatch(
                "start", {"project_id": "p1", "prompt": "x"}, req(1))
            known_id = created["task_id"]
            self.assertEqual(len(app.manager.requests), 1)
            missing = "a" * 32 + "." + ("f" * 32)
            for index in range(5):
                error = await self.get_error(app.dispatch(
                    "status", {"task_id": missing}, req(100 + index)))
                self.assertEqual(error.code, "task_unavailable")
            waited = await app.dispatch(
                "wait", {"task_id": known_id, "timeout_seconds": 0}, req(200))
            self.assertEqual(waited["wait_outcome"], "uncertain")
            self.assertEqual(waited["state"], "uncertain")
            self.assertNotIn("result", waited)
            known = await app.dispatch("status", {"task_id": known_id}, req(201))
            self.assertEqual(known, created)
            self.assertEqual(len(app.manager.requests), 1)

    async def test_unexpected_error_logs_stable_code_without_secret(self):
        home = self.make_home()
        secret = "secret-token-xyz"

        async def bad_get(cid):
            raise RuntimeError(secret)

        with isolated_env(home):
            app = sidecar.Sidecar(instance_id="a" * 32, get_conversation=bad_get,
                                  transcript_reader=lambda cid: FakeTranscript(),
                                  observer_factory=lambda *_: None)
            with mock.patch.object(tasks, "LOGGER") as logger:
                error = await self.get_error(app.dispatch(
                    "send", {"conversation_id": "c1", "prompt": "x"}, req(1)))
            self.assertEqual(error.code, "internal_error")
            logger.exception.assert_not_called()
            logger.error.assert_called_once()
            logged = repr(logger.error.call_args)
            self.assertNotIn(secret, logged)
            self.assertNotIn("Traceback", logged)
            self.assertNotIn("exc_info", logger.error.call_args.kwargs)
            self.assertIn("internal_error", logged)


class ReceiptAndWriteTimingTests(BaseDispatchTest):
    async def make_send_app(self, receipt_factory=None, *, get_state="RUN_STATE_IDLE",
                            transcript=None, expected=None, config_envs=None):
        home = self._temp_home
        get_calls = []
        send_calls = []

        async def fake_get(cid):
            get_calls.append(cid)
            state = get_state
            if expected and "state_sequence" in expected:
                state = expected["state_sequence"][min(len(get_calls) - 1,
                                                       len(expected["state_sequence"]) - 1)]
            return conversations.Conversation(cid, "p1", "w1", state, ())

        async def fake_send(cid, prompt, *, model):
            send_calls.append((cid, prompt, model))
            if receipt_factory is not None:
                return receipt_factory()
            return conversations.WriteReceipt("accepted", cid, None, True)

        reader = transcript or FakeTranscript()

        class ReaderFactory:
            def __call__(self, cid):
                return reader

        app = sidecar.Sidecar(
            instance_id="a" * 32, get_conversation=fake_get,
            send_message=fake_send, transcript_reader=ReaderFactory(),
            observer_factory=lambda *_: None)
        return home, app, get_calls, send_calls, reader

    def setUp(self):
        self._temp_home = Path(tempfile.mkdtemp())
        self.addCleanup(lambda: __import__("shutil").rmtree(self._temp_home, ignore_errors=True))
        write_project_config(self._temp_home, "p1.json", project_config("p1", ["w1"]))

    async def test_send_receipt_states_and_no_retry(self):
        for kind, expected_delivery, expected_state in [
            ("rejected", "rejected", "failed"),
            ("unknown", "unknown", "uncertain"),
        ]:
            with self.subTest(kind=kind):
                with isolated_env(self._temp_home):
                    receipt = conversations.WriteReceipt(
                        kind, "c1", "timeout" if kind == "unknown" else "model_rejected", True)
                    home, app, _, send_calls, _ = await self.make_send_app(lambda: receipt)
                    data = await app.dispatch(
                        "send", {"conversation_id": "c1", "prompt": "x",
                                 "model": "gemini-unknown"}, req(1))
                    self.assertEqual(data["delivery"], expected_delivery)
                    self.assertEqual(data["state"], expected_state)
                    self.assertEqual(data["reason"], "timeout" if kind == "unknown" else "model_rejected")
                    self.assertEqual(data["requested_model"], "gemini-unknown")
                    self.assertEqual(data["actual_model"], None)
                    self.assertEqual(data["observed_models"], [])
                    self.assertEqual(len(send_calls), 1)
                    if kind == "unknown":
                        self.assertIn("c1", app.manager.slots)
                        session = await app.dispatch(
                            "status", {"conversation_id": "c1"}, req(2))
                        self.assertEqual(session["active_task_id"], data["task_id"])
                        self.assertEqual(session["activity"], "unknown")
                    else:
                        self.assertNotIn("c1", app.manager.slots)
                    duplicate = await app.dispatch(
                        "send", {"conversation_id": "c1", "prompt": "x",
                                 "model": "gemini-unknown"}, req(1))
                    self.assertEqual(duplicate, data)
                    self.assertEqual(len(send_calls), 1)

    async def test_send_reservation_invalid_while_waiting_for_read_semaphore(self):
        with isolated_env(self._temp_home):
            home, app, _, send_calls, reader = await self.make_send_app()
            semaphore = app._read_semaphore
            acquired = 0
            try:
                for _ in range(4):
                    await semaphore.acquire()
                    acquired += 1
                pending = asyncio.create_task(app.dispatch(
                    "send", {"conversation_id": "c1", "prompt": "x"}, req(1)))

                async def waiting():
                    while not getattr(semaphore, "_waiters", None):
                        await asyncio.sleep(0.001)

                await asyncio.wait_for(waiting(), 2)
                for reservation in list(app.manager.reservations.values()):
                    app.manager.release_reservation(reservation)
                semaphore.release()
                acquired -= 1
                error = await self.get_error(pending)
                self.assertEqual(error.code, "busy")
                self.assertEqual(reader.calls, 0)
                self.assertEqual(reader.verified, 0)
                self.assertEqual(send_calls, [])
                self.assertEqual(app.manager.slots, {})
                self.assertEqual(app.manager.reservations, {})
            finally:
                for _ in range(acquired):
                    semaphore.release()

    async def test_send_not_sent_rolls_back_slot_and_task(self):
        with isolated_env(self._temp_home):
            receipt = conversations.WriteReceipt("not_sent", "c1", "upstream_unavailable", True)
            home, app, _, send_calls, _ = await self.make_send_app(lambda: receipt)
            for index in range(2):
                error = await self.get_error(app.dispatch(
                    "send", {"conversation_id": "c1", "prompt": "x"}, req(1)))
                self.assertEqual(error.code, "upstream_unavailable")
            self.assertEqual(len(send_calls), 1)
            self.assertNotIn("c1", app.manager.slots)
            self.assertEqual(app.inboxes, {})
            error = await self.get_error(app.dispatch(
                "status", {"task_id": "a" * 32 + "." + req(1)}, req(2)))
            self.assertEqual(error.code, "task_unavailable")

    async def test_send_rechecks_reservation_after_both_target_checks(self):
        for phase in ("first", "second"):
            with self.subTest(phase=phase), isolated_env(self._temp_home):
                entered = asyncio.Event()
                release = asyncio.Event()
                target_calls = []
                target_index = 1 if phase == "first" else 2

                async def gated_target(project_id, environment_id):
                    target_calls.append((project_id, environment_id))
                    if len(target_calls) == target_index:
                        entered.set()
                        await release.wait()

                home, app, _, send_calls, reader = await self.make_send_app()
                app.targets.conversation_exists_allowed = gated_target
                pending = asyncio.create_task(app.dispatch(
                    "send", {"conversation_id": "c1", "prompt": "x"}, req(1)))
                await asyncio.wait_for(entered.wait(), 2)
                for reservation in list(app.manager.reservations.values()):
                    app.manager.release_reservation(reservation)
                release.set()
                error = await self.get_error(pending)
                self.assertEqual(error.code, "busy")
                self.assertEqual(send_calls, [])
                self.assertEqual(reader.calls, 0 if phase == "first" else 1)
                self.assertEqual(reader.verified, 0)
                self.assertEqual(app.manager.slots, {})
                self.assertEqual(app.manager.reservations, {})
                self.assertEqual(len(target_calls), target_index)

    async def test_send_write_preconditions_and_write_timing(self):
        with isolated_env(self._temp_home):
            # 运行中、未知状态、后台未清、基线异常都不写。
            for label, state, transcript, expected_code in [
                ("running", "RUN_STATE_RUNNING", FakeTranscript(), "busy"),
                ("cancelling", "RUN_STATE_CANCELLING", FakeTranscript(), "busy"),
                ("unknown-state", None, FakeTranscript(), "activity_unknown"),
                ("pending-bg", "RUN_STATE_IDLE", FakeTranscript(pending={"c1/task-2"}), "busy"),
                ("bad-baseline", "RUN_STATE_IDLE",
                 FakeTranscript(baseline_error="bad"), "activity_unknown"),
                ("changed-baseline", "RUN_STATE_IDLE",
                 FakeTranscript(changed=True), "activity_unknown"),
            ]:
                with self.subTest(label=label):
                    home, app, _, send_calls, _ = await self.make_send_app(
                        get_state=state, transcript=transcript)
                    error = await self.get_error(app.dispatch(
                        "send", {"conversation_id": "c1", "prompt": "x"}, req(1)))
                    self.assertEqual(error.code, expected_code)
                    self.assertEqual(send_calls, [])
                    self.assertEqual(app.manager.slots, {})
                    self.assertEqual(app.manager.reservations, {})

            # 提交无 await 段先建立任务/占位/收件箱，之后才调用写适配器。
            observed = []

            async def fake_get(cid):
                return conversations.Conversation(cid, "p1", "w1", "RUN_STATE_IDLE", ())

            async def fake_send(cid, prompt, *, model):
                slot = app.manager.slots.get(cid)
                record = app.manager.tasks.get("a" * 32 + "." + req(9))
                observed.append((
                    slot is not None,
                    app.inboxes.get(cid) is not None,
                    record is not None and record.state == "dispatching",
                    record is not None and record.input_length == len(prompt.encode("utf-8")),
                    slot is not None and slot.inbox.started_ns <= app.manager.now_ns(),
                    prompt,
                ))
                return conversations.WriteReceipt("accepted", cid, None, True)

            app = sidecar.Sidecar(
                instance_id="a" * 32, get_conversation=fake_get,
                send_message=fake_send,
                transcript_reader=lambda cid: FakeTranscript(),
                observer_factory=lambda *_: None)
            prompt = "行1\n\"引号\" `$HOME` ; | &"
            data = await app.dispatch(
                "send", {"conversation_id": "c1", "prompt": prompt}, req(9))
            self.assertEqual(data["delivery"], "accepted")
            self.assertEqual(len(observed), 1)
            slot_here, inbox_here, dispatching, length_ok, window_ok, seen_prompt = observed[0]
            self.assertTrue(slot_here and inbox_here and dispatching and length_ok and window_ok)
            self.assertEqual(seen_prompt, prompt)
            record = app.manager.tasks[data["task_id"]]
            self.assertNotIn(prompt, record.input_digest)
            self.assertNotIn(prompt, json.dumps(data))

    async def test_send_expected_attribution_ownership_model_and_prompt_guard(self):
        with isolated_env(self._temp_home):
            home, app, _, send_calls, _ = await self.make_send_app()
            error = await self.get_error(app.dispatch(
                "send", {"conversation_id": "c1", "prompt": "x",
                         "expected_project_id": "p2"}, req(1)))
            self.assertEqual(error.code, "target_mismatch")
            error = await self.get_error(app.dispatch(
                "send", {"conversation_id": "c1", "prompt": "x",
                         "expected_environment_id": None}, req(2)))
            self.assertEqual(error.code, "target_mismatch")
            error = await self.get_error(app.dispatch(
                "send", {"conversation_id": "c1", "prompt": "-option"}, req(3)))
            self.assertEqual(error.code, "invalid_request")
            self.assertEqual(send_calls, [])

            # 配置明确排除环境时，旧会话不能强行覆盖。
            home2 = self._temp_home
            (home2 / ".gemini" / "config" / "projects" / "p2.json").write_text(
                json.dumps(project_config("p2", ["w2"])), encoding="utf-8")

            async def get_p2(cid):
                return conversations.Conversation(cid, "p2", "w1", "RUN_STATE_IDLE", ())

            calls = []

            async def send_never(cid, prompt, *, model):
                calls.append(cid)
                return conversations.WriteReceipt("accepted", cid, None, True)

            app2 = sidecar.Sidecar(
                instance_id="b" * 32, get_conversation=get_p2,
                send_message=send_never,
                transcript_reader=lambda cid: FakeTranscript(),
                observer_factory=lambda *_: None)
            error = await self.get_error(app2.dispatch(
                "send", {"conversation_id": "c1", "prompt": "x"}, req(4)))
            self.assertEqual(error.code, "target_unverified")
            self.assertEqual(calls, [])

            # 错误归属（归档/子会话）在源适配器由 get 拒绝，不产生写入。
            async def archived(cid):
                raise conversations.ConversationError("target_unavailable", "目标不可用。")

            app3 = sidecar.Sidecar(
                instance_id="c" * 32, get_conversation=archived,
                send_message=send_never,
                transcript_reader=lambda cid: FakeTranscript(),
                observer_factory=lambda *_: None)
            error = await self.get_error(app3.dispatch(
                "send", {"conversation_id": "c1", "prompt": "x"}, req(5)))
            self.assertEqual(error.code, "target_unavailable")
            self.assertEqual(calls, [])

    async def test_accepted_model_preserved_and_unknown_config_conflict(self):
        with isolated_env(self._temp_home):
            home, app, _, send_calls, _ = await self.make_send_app()
            data = await app.dispatch(
                "send", {"conversation_id": "c1", "prompt": "x",
                         "model": "gemini-4-does-not-exist"}, req(1))
            self.assertEqual(data["delivery"], "accepted")
            self.assertEqual(data["requested_model"], "gemini-4-does-not-exist")
            self.assertEqual(data["actual_model"], None)
            self.assertEqual(data["observed_models"], [])
            self.assertEqual(send_calls[0][2], "gemini-4-does-not-exist")
            self.assertEqual(len(send_calls), 1)

            # 冲突项目配置禁止写入。
            write_project_config(self._temp_home, "dup1.json", project_config("pdup", ["w1"]))
            write_project_config(self._temp_home, "dup2.json", project_config("pdup", ["w2"]))

            async def get_dup(cid):
                return conversations.Conversation(cid, "pdup", "w1", "RUN_STATE_IDLE", ())

            calls = []

            async def send_dup(cid, prompt, *, model):
                calls.append(cid)
                return conversations.WriteReceipt("accepted", cid, None, True)

            app2 = sidecar.Sidecar(
                instance_id="b" * 32, get_conversation=get_dup,
                send_message=send_dup,
                transcript_reader=lambda cid: FakeTranscript(),
                observer_factory=lambda *_: None)
            error = await self.get_error(app2.dispatch(
                "send", {"conversation_id": "c1", "prompt": "x"}, req(2)))
            self.assertEqual(error.code, "target_unverified")
            self.assertEqual(calls, [])


class AgentApiAdapterTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name)

    async def test_wrapper_and_host_argv_preserve_multiline_prompt(self):
        record = self.home / "args.json"
        write_agentapi_script(self.home, record, mode="wrapper")
        prompt = "第一行\n第二行 'single' \"double\" `echo $HOME` ; | & \\"
        with isolated_env(self.home):
            receipt = await agentapi.send_message("c1", prompt, model=None, timeout=2.0)
            self.assertEqual(receipt.kind, "accepted")
            self.assertTrue(receipt.target_verified)
            self.assertEqual(read_recorded_args(record), [
                "send-message", "--as-user", "c1", prompt,
            ])
            receipt = await agentapi.send_message(
                "c1", prompt, model="gemini-4-neon-high", timeout=2.0)
            self.assertEqual(receipt.kind, "accepted")
            self.assertEqual(read_recorded_args(record), [
                "send-message", "--as-user", "--model=gemini-4-neon-high", "c1", prompt,
            ])

        host_record = self.home / "host-args.json"
        host = write_agentapi_script(self.home, host_record, mode="host")
        env = {"HOME": str(self.home), "ANTIGRAVITY_AGENTAPI_EXE": str(host)}
        receipt = await agentapi.send_message("c2", "hello", model=None, env=env, timeout=2.0)
        self.assertEqual(receipt.kind, "accepted")
        self.assertEqual(read_recorded_args(host_record), [
            "agentapi", "send-message", "--as-user", "c2", "hello",
        ])

    async def test_host_executable_requires_absolute_path(self):
        record = self.home / "relative-host-args.json"
        host = write_agentapi_script(self.home, record, mode="host")
        self.assertEqual(host, self.home / "bin" / "fake-host")
        for value in ("fake-host", "./fake-host"):
            with self.subTest(value=value):
                extra = {
                    "ANTIGRAVITY_AGENTAPI_EXE": value,
                    "PATH": f"{host.parent}:{os.environ.get('PATH', '')}",
                }
                with isolated_env(self.home, extra):
                    receipt = await agentapi.send_message("c1", "x", timeout=2.0)
                self.assertEqual((receipt.kind, receipt.reason),
                                 ("not_sent", "upstream_unavailable"))
                self.assertFalse(record.exists())

    async def test_spawn_failure_is_not_sent(self):
        with isolated_env(self.home):
            receipt = await agentapi.send_message("c1", "x", timeout=1.0)
            self.assertEqual((receipt.kind, receipt.reason), ("not_sent", "upstream_unavailable"))
            receipt = await agentapi.send_message(
                "c1", "x", env={"HOME": str(self.home), "ANTIGRAVITY_AGENTAPI_EXE": ""},
                timeout=1.0)
            self.assertEqual((receipt.kind, receipt.reason), ("not_sent", "upstream_unavailable"))

    async def test_output_classification_limits_and_timeout(self):
        record = self.home / "args.json"
        cases = [
            ({"exit_code": 1}, "exit_status"),
            ({"response": '{"error":{"code":"x"},"response":{"sendMessage":{}}}'},
             "top_level_error"),
            ({"response": '{"response":{}}'}, "missing_send_message"),
            ({"response": '{"response":{"sendMessage":{"conversationId":"c2"}}}'},
             "target_mismatch"),
            ({"response": '{"response":{"sendMessage":{"conversation_id":"c2"}}}'},
             "target_mismatch"),
            ({"response": '{"conversationId":"c2","response":{"sendMessage":{}}}'},
             "target_mismatch"),
            ({"response": '{"response":{"conversation":{"id":"c2"},"sendMessage":{}}}'},
             "target_mismatch"),
            ({"response": '{"response":{"sendMessage":{"conversation":{"id":"c2"}}}}'},
             "target_mismatch"),
            # 非零退出或错误字段中仍带完整冲突 JSON 时保留目标冲突。
            ({"exit_code": 1,
              "response": '{"error":{"code":"FAILED"},"response":{"sendMessage":{"conversationId":"c2"}}}'},
             "target_mismatch"),
            ({"response": '{"error":{"code":"FAILED"},"response":{"sendMessage":{"conversationId":"c2"}}}'},
             "target_mismatch"),
            # 任意错误文本中的 ID 不算冲突；无冲突时按原有规则分类。
            ({"response": '{"error":{"message":"target c2 failed"},"response":{"sendMessage":{}}}'},
             "top_level_error"),
            ({"exit_code": 1, "response": '{"error":{"code":"x"},"response":{"sendMessage":{}}}'},
             "exit_status"),
            ({"response": '{"response":{"sendMessage":{}}}'}, None),
            ({"response": 'not-json'}, "invalid_response"),
        ]
        with isolated_env(self.home):
            for spec, reason in cases:
                with self.subTest(reason=reason, spec=spec):
                    write_agentapi_script(self.home, record, **spec)
                    receipt = await agentapi.send_message("c1", "x", timeout=2.0)
                    if reason is None:
                        self.assertEqual((receipt.kind, receipt.reason), ("accepted", None))
                    else:
                        self.assertEqual((receipt.kind, receipt.reason), ("unknown", reason))

            conflict_prefix = '{"response":{"sendMessage":{"conversationId":"c2"}}}'
            for payload in (conflict_prefix, "x" * 200):
                write_agentapi_script(self.home, record, response=payload)
                with mock.patch.object(agentapi, "OUTPUT_LIMIT", 20):
                    receipt = await agentapi.send_message("c1", "x", timeout=2.0)
                self.assertEqual((receipt.kind, receipt.reason), ("unknown", "output_limit"))

            write_agentapi_script(self.home, record, sleep=0.5)
            start = time.monotonic()
            with mock.patch.object(agentapi, "SEND_TIMEOUT", 0.1):
                receipt = await agentapi.send_message("c1", "x")
            elapsed = time.monotonic() - start
            self.assertEqual((receipt.kind, receipt.reason), ("unknown", "timeout"))
            self.assertLess(elapsed, 1.5)

    async def test_http_create_conversation_path_body_and_error_classes(self):
        responses = []

        def responder(method, path, headers, body):
            responses.append((method, path, headers, body))
            if len(responses) == 1:
                return 200, {}, json.dumps({"conversation": {
                    "id": "c1", "metadata": {"projectId": "p1", "environmentId": "w1"},
                    "annotations": {}, "state": {"runState": "RUN_STATE_IDLE"},
                }}).encode()
            if len(responses) == 2:
                return 200, {}, json.dumps({"conversation": {
                    "id": "c2", "metadata": {"projectId": "p1"},
                    "annotations": {}, "state": {},
                }}).encode()
            if len(responses) == 3:
                return 200, {}, b'{"conversation":{}}'
            if len(responses) == 4:
                return 200, {}, b'{"conversation":{"id":"c3"}}'
            return 500, {}, b'{"error":"internal"}'

        with MockUpstream(responder) as upstream:
            with isolated_env(self.home, {
                "ANTIGRAVITY_LS_ADDRESS": upstream.address,
                "ANTIGRAVITY_CSRF_TOKEN": "token-1",
            }):
                data = await conversations.create_conversation(
                    "p1", "第一行\n第二行", environment_id="w1", title="标题",
                    model="gemini-x")
                self.assertEqual(data.kind, "created")
                self.assertEqual(data.conversation_id, "c1")
                self.assertTrue(data.target_verified)
                self.assertEqual(data.conversation.environment_id, "w1")
                method, path, headers, body = responses[0]
                self.assertEqual(method, "POST")
                self.assertEqual(path, "/product.v1.ConversationService/CreateConversation")
                self.assertEqual(headers.get("connect-protocol-version"), "1")
                self.assertEqual(headers.get("x-antigravity-csrf-token"), "token-1")
                self.assertEqual(json.loads(body), {
                    "projectId": "p1", "environmentId": "w1", "title": "标题",
                    "model": "gemini-x", "prompt": [{"text": "第一行\n第二行"}],
                })

                minimal = await conversations.create_conversation("p1", "x")
                self.assertEqual(minimal.kind, "created")
                self.assertEqual(json.loads(responses[1][3]), {
                    "projectId": "p1", "prompt": [{"text": "x"}]})

                missing_id = await conversations.create_conversation("p1", "x")
                self.assertEqual((missing_id.kind, missing_id.reason), ("unknown", "missing_id"))
                unverified = await conversations.create_conversation("p1", "x")
                self.assertEqual(unverified.kind, "created")
                self.assertEqual(unverified.conversation_id, "c3")
                self.assertFalse(unverified.target_verified)
                failed = await conversations.create_conversation("p1", "x")
                self.assertEqual((failed.kind, failed.reason), ("unknown", "http_error"))
                self.assertEqual(len(responses), 5)

                not_sent = await conversations.create_conversation(
                    "p1", "x", post_fn=lambda method, body: (_ for _ in ()).throw(
                        conversations.WriteAttemptError("not_sent", "upstream_unavailable")))
                self.assertEqual((not_sent.kind, not_sent.reason),
                                 ("not_sent", "upstream_unavailable"))

        # 连接建立失败不产生副作用，归类 not_sent。
        with isolated_env(self.home, {
            "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:1",
            "ANTIGRAVITY_CSRF_TOKEN": "token-1",
        }):
            closed = await conversations.create_conversation("p1", "x")
        self.assertEqual((closed.kind, closed.reason), ("not_sent", "upstream_unavailable"))


class SidecarIntegrationTests(unittest.TestCase):
    @staticmethod
    def full_conversation(cid="c1", project="p1", env="w1", state="RUN_STATE_IDLE",
                          title="标题"):
        metadata = {"projectId": project}
        if env is not None:
            metadata["environmentId"] = env
        return {"conversation": {
            "id": cid, "metadata": metadata, "annotations": {"title": title},
            "state": {"runState": state},
        }}

    def test_sessions_and_start_over_real_cli_http_and_sidecar(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_project_config(home, "p1.json", project_config("p1", ["w1"]))
            seen = []

            def responder(method, path, headers, body):
                seen.append((method, path, headers, json.loads(body)))
                if path.endswith("/ListConversations"):
                    return 200, {}, json.dumps({"conversations": [{
                        "id": "c1",
                        "metadata": {"projectId": "p1", "environmentId": "w1",
                                     "parentConversationId": ""},
                        "annotations": {"title": "列表标题"},
                        "state": {"runState": "RUN_STATE_IDLE"},
                    }], "nextPageToken": ""}).encode()
                if path.endswith("/CreateConversation"):
                    return 200, {}, json.dumps(self.full_conversation("c9", title="新会话")).encode()
                if path.endswith("/GetConversation"):
                    cid = json.loads(body)["conversationId"]
                    return 200, {}, json.dumps(self.full_conversation(cid)).encode()
                return 404, {}, b"{}"

            with MockUpstream(responder) as upstream:
                proc = start_sidecar(home, {
                    "ANTIGRAVITY_LS_ADDRESS": upstream.address,
                    "ANTIGRAVITY_CSRF_TOKEN": "secret-token",
                })
                try:
                    wait_sidecar_ready(home, proc)
                    sessions = run_cli(home, ["sessions", "--project", "p1", "--json"])
                    self.assertEqual(sessions.returncode, 0, sessions.stderr)
                    data = single_json(sessions.stdout)["data"]
                    self.assertEqual(data["items"], [{
                        "conversation_id": "c1", "project_id": "p1",
                        "environment_id": "w1", "title": "列表标题",
                        "run_state": "RUN_STATE_IDLE",
                    }])
                    self.assertEqual(data["coverage"], "complete")
                    self.assertIsNone(data["next_cursor"])
                    method, path, headers, body = seen[0]
                    self.assertEqual(method, "POST")
                    self.assertEqual(path, "/product.v1.ConversationService/ListConversations")
                    self.assertEqual(headers.get("connect-protocol-version"), "1")
                    self.assertEqual(headers.get("x-antigravity-csrf-token"), "secret-token")
                    self.assertEqual(body, {
                        "projectId": "p1", "parentConversationId": "",
                        "includeArchived": False, "pageSize": 20,
                    })

                    prompt = "只回复 READY\n第二行 '引号' \"双引号\" ; $HOME"
                    started = run_cli(home, [
                        "start", "--project", "p1", "--environment", "w1",
                        "--title", "联调", "--model", "neon-xhigh",
                        "--stdin", "--json",
                    ], stdin=prompt.encode("utf-8"))
                    self.assertEqual(started.returncode, 0, started.stderr)
                    task = single_json(started.stdout)["data"]
                    self.assertEqual(task["delivery"], "created_only")
                    self.assertEqual(task["state"], "uncertain")
                    self.assertEqual(task["conversation_id"], "c9")
                    self.assertEqual(task["project_id"], "p1")
                    self.assertEqual(task["environment_id"], "w1")
                    self.assertEqual(task["requested_model"], "gemini-4-neon-xhigh")
                    self.assertEqual(task["actual_model"], None)
                    self.assertEqual(task["observed_models"], [])
                    create_requests = [item for item in seen if item[1].endswith("/CreateConversation")]
                    self.assertEqual(len(create_requests), 1)
                    self.assertEqual(create_requests[0][3], {
                        "projectId": "p1", "environmentId": "w1", "title": "联调",
                        "model": "gemini-4-neon-xhigh", "prompt": [{"text": prompt}],
                    })

                    status = run_cli(home, ["status", "--session", "c9", "--json"])
                    self.assertEqual(status.returncode, 0, status.stderr)
                    session = single_json(status.stdout)["data"]
                    self.assertEqual(session["active_task_id"], task["task_id"])
                    self.assertEqual(session["activity"], "unknown")

                    human = run_cli(home, ["status", task["task_id"]])
                    self.assertEqual(human.returncode, 0, human.stderr)
                    text = human.stdout.decode("utf-8")
                    self.assertIn(f"task_id: {task['task_id']}", text)
                    self.assertIn("delivery: created_only", text)
                finally:
                    rc, out, err = stop_process(proc)
                self.assertEqual(rc, 0)
                self.assertNotIn(b"secret-token", err)
                self.assertNotIn("只回复 READY".encode("utf-8"), err)

    def test_send_over_real_cli_uses_wrapper_argv_and_stays_busy(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_project_config(home, "p1.json", project_config("p1", ["w1"]))
            write_transcript(home, "c1", simple_history("c1"))
            record = home / "agentapi-args.json"
            write_agentapi_script(home, record, mode="wrapper")
            gets = []

            def responder(method, path, headers, body):
                if path.endswith("/GetConversation"):
                    cid = json.loads(body)["conversationId"]
                    gets.append((path, json.loads(body)))
                    return 200, {}, json.dumps(self.full_conversation(cid)).encode()
                return 404, {}, b"{}"

            with MockUpstream(responder) as upstream:
                proc = start_sidecar(home, {
                    "ANTIGRAVITY_LS_ADDRESS": upstream.address,
                    "ANTIGRAVITY_CSRF_TOKEN": "token-send",
                })
                try:
                    wait_sidecar_ready(home, proc)
                    prompt = "只回复 SEND-OK\n带 '单引号' 和 \"双引号\" 以及 ; | & $"
                    result = run_cli(home, [
                        "send", "--session", "c1", "--expect-project", "p1",
                        "--model", "neon-high", "--stdin", "--json",
                    ], stdin=prompt.encode("utf-8"))
                    self.assertEqual(result.returncode, 0, result.stderr)
                    task = single_json(result.stdout)["data"]
                    self.assertEqual(task["delivery"], "accepted")
                    self.assertEqual(task["state"], "accepted")
                    self.assertEqual(task["conversation_id"], "c1")
                    self.assertEqual(task["project_id"], "p1")
                    self.assertEqual(task["environment_id"], "w1")
                    self.assertEqual(task["requested_model"], "gemini-4-neon-high")
                    self.assertEqual(task["run_state"], "RUN_STATE_IDLE")
                    self.assertEqual(task["pending_background"], 0)
                    self.assertEqual(read_recorded_args(record), [
                        "send-message", "--as-user", "--model=gemini-4-neon-high",
                        "c1", prompt,
                    ])
                    self.assertGreaterEqual(len(gets), 2)
                    for path, body in gets:
                        self.assertEqual(path, "/product.v1.ConversationService/GetConversation")
                        self.assertEqual(body, {"conversationId": "c1"})

                    status = run_cli(home, ["status", "--session", "c1", "--json"])
                    session = single_json(status.stdout)["data"]
                    self.assertEqual(session["active_task_id"], task["task_id"])
                    self.assertEqual(session["activity"], "busy")

                    busy = run_cli(home, ["send", "--session", "c1", "--stdin", "--json"],
                                   stdin=b"again")
                    self.assertEqual(busy.returncode, 3, busy.stderr)
                    self.assertEqual(single_json(busy.stdout)["error"]["code"], "busy")
                    self.assertEqual(len(read_recorded_args(record)), 5)
                finally:
                    rc, out, err = stop_process(proc)
                self.assertEqual(rc, 0)
                self.assertNotIn(prompt.encode("utf-8"), err)
                self.assertNotIn(b"token-send", err)

    def test_client_disconnect_does_not_resend_or_lose_task(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_project_config(home, "p1.json", project_config("p1", ["w1"]))
            create_started = threading.Event()
            release_create = threading.Event()
            create_count = [0]

            def responder(method, path, headers, body):
                if path.endswith("/CreateConversation"):
                    create_count[0] += 1
                    create_started.set()
                    release_create.wait(timeout=5)
                    return 200, {}, json.dumps(self.full_conversation("c7", env="w1")).encode()
                return 404, {}, b"{}"

            with MockUpstream(responder) as upstream:
                proc = start_sidecar(home, {
                    "ANTIGRAVITY_LS_ADDRESS": upstream.address,
                    "ANTIGRAVITY_CSRF_TOKEN": "token-disconnect",
                })
                try:
                    handshake = wait_sidecar_ready(home, proc)
                    request_id = req(1)
                    paths = runtime_paths_for(home)
                    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
                        client.settimeout(2)
                        client.connect(str(paths.control))
                        handshake_frame = ipc.recv_frame(client, ipc.CONTROL_LIMIT)
                        self.assertEqual(handshake_frame["instance_id"], handshake["instance_id"])
                        client.sendall(ipc.encode_frame({
                            "version": 1, "instance_id": handshake["instance_id"],
                            "request_id": request_id, "op": "start",
                            "args": {"project_id": "p1", "environment_id": "w1",
                                     "prompt": "断开后不重发"},
                        }, ipc.CONTROL_LIMIT))
                    self.assertTrue(create_started.wait(2))
                    release_create.set()
                    task_id = f"{handshake['instance_id']}.{request_id}"
                    deadline = time.monotonic() + 3
                    task = None
                    while time.monotonic() < deadline:
                        result = run_cli(home, ["status", task_id, "--json"])
                        if result.returncode == 0:
                            candidate = single_json(result.stdout)["data"]
                            if candidate.get("conversation_id") == "c7":
                                task = candidate
                                break
                        time.sleep(0.05)
                    self.assertIsNotNone(task, "断连后任务记录应保留")
                    self.assertEqual(task["conversation_id"], "c7")
                    self.assertEqual(task["delivery"], "created_only")
                    self.assertEqual(task["state"], "uncertain")
                    time.sleep(0.1)
                    self.assertEqual(create_count[0], 1)
                finally:
                    rc, out, err = stop_process(proc)
                self.assertEqual(rc, 0)

    def test_start_missing_metadata_falls_back_to_get_and_http_error_is_unknown(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_project_config(home, "p1.json", project_config("p1", ["w1"]))
            mode = ["missing"]
            counts = {}

            def responder(method, path, headers, body):
                name = path.rsplit("/", 1)[-1]
                counts[name] = counts.get(name, 0) + 1
                if name == "CreateConversation":
                    if mode[0] == "missing":
                        return 200, {}, b'{"conversation":{"id":"c8"}}'
                    return 500, {}, b'{"error":"boom"}'
                if name == "GetConversation":
                    return 200, {}, json.dumps(
                        self.full_conversation("c8", env="w1")).encode()
                return 404, {}, b"{}"

            with MockUpstream(responder) as upstream:
                proc = start_sidecar(home, {
                    "ANTIGRAVITY_LS_ADDRESS": upstream.address,
                    "ANTIGRAVITY_CSRF_TOKEN": "token-fallback",
                })
                try:
                    wait_sidecar_ready(home, proc)
                    result = run_cli(home, [
                        "start", "--project", "p1", "--environment", "w1",
                        "--stdin", "--json",
                    ], stdin=b"x")
                    self.assertEqual(result.returncode, 0, result.stderr)
                    task = single_json(result.stdout)["data"]
                    self.assertEqual(task["conversation_id"], "c8")
                    self.assertEqual(task["project_id"], "p1")
                    self.assertEqual(task["environment_id"], "w1")
                    self.assertEqual(task["delivery"], "created_only")
                    self.assertEqual(task["state"], "uncertain")
                    self.assertEqual(counts.get("CreateConversation"), 1)
                    self.assertGreaterEqual(counts.get("GetConversation", 0), 1)

                    mode[0] = "error"
                    failed = run_cli(home, [
                        "start", "--project", "p1", "--environment", "w1",
                        "--stdin", "--json",
                    ], stdin=b"y")
                    self.assertEqual(failed.returncode, 0, failed.stderr)
                    unknown = single_json(failed.stdout)["data"]
                    self.assertEqual(unknown["delivery"], "unknown")
                    self.assertEqual(unknown["state"], "uncertain")
                    self.assertEqual(unknown["reason"], "http_error")
                    self.assertNotIn("conversation_id", unknown)
                    self.assertEqual(counts.get("CreateConversation"), 2)
                    status = run_cli(home, ["status", unknown["task_id"], "--json"])
                    self.assertEqual(status.returncode, 0, status.stderr)
                    self.assertEqual(single_json(status.stdout)["data"]["reason"], "http_error")
                finally:
                    rc, out, err = stop_process(proc)
                self.assertEqual(rc, 0)


if __name__ == "__main__":
    unittest.main()
