"""R0 回归复现：按 refactoring.md §2 断言修正后的 F1～F10 行为。

基线 5bd4703/75fadf3 上本文件有意暴露各缺陷；不得 skip、expectedFailure，
不得断言旧错误行为，也不得依赖随机超时。所有场景使用临时 HOME、模拟上游/
agentapi 替身与可控单调时钟。
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from helpers import (
    MockUpstream,
    ReplayHarness,
    append_full_rows,
    append_main_rows,
    cold_start_read_metrics,
    isolated_env,
    make_background_finish,
    make_background_start,
    make_canceled_tool,
    make_foreground_done,
    make_reply,
    make_tool_planner,
    make_truncated_row,
    make_user_input,
    make_env,
    read_recorded_args_log,
    run_cli,
    sample_background_rows,
    simple_history,
    single_json,
    start_sidecar_with_wait_marker,
    stop_process,
    wait_sidecar_ready,
    write_agentapi_script,
    write_project_config,
    write_transcript,
    BIN,
)
import agentapi
import observation
import sidecar
import tasks


def cfg(pid="p1", env="w1"):
    return {"id": pid, "name": "项目", "environments": {
        "environments": [{"id": env, "name": env}]}}


def backoff():
    # 保留生产退避序列；所有复查由可控单调时钟推进，不修改运行常量。
    return contextlib.nullcontext()


class HelperRecordingTests(unittest.IsolatedAsyncioTestCase):
    async def test_helper_agentapi_append_log_records_two_calls_in_order(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            record = home / "agentapi-calls.jsonl"
            write_agentapi_script(home, record, append=True)
            with isolated_env(home):
                first = await agentapi.send_message(
                    "c1", "第一次调用", model=None, timeout=2.0)
                second = await agentapi.send_message(
                    "c2", "第二次调用", model=None, timeout=2.0)
            self.assertEqual(first.kind, "accepted")
            self.assertEqual(second.kind, "accepted")
            calls = read_recorded_args_log(record)
            self.assertEqual(calls, [
                ["send-message", "--as-user", "c1", "第一次调用"],
                ["send-message", "--as-user", "c2", "第二次调用"],
            ])


class RegressionCaseTests(unittest.IsolatedAsyncioTestCase):
    def assert_no_reply_keys(self, snapshot: dict) -> None:
        self.assertNotIn("reply_step", snapshot, f"非完成快照不应含 reply_step: {snapshot}")
        self.assertNotIn("result", snapshot, f"非完成快照不应含 result: {snapshot}")

    async def dispatch_ok(self, h: ReplayHarness, op: str, args: dict, request_id: str) -> dict:
        try:
            return await h.app.dispatch(op, args, request_id)
        except (sidecar.SidecarError, tasks.TaskError) as exc:
            self.fail(f"{op} 应被接受，实际拒绝 {exc.code}: {exc.message}")

    async def _cancel_task(self, h: ReplayHarness, home: Path, prompt: str) -> str:
        started = await h.app.dispatch("start", {
            "project_id": "p1", "environment_id": "w1", "prompt": prompt,
        }, h.next_req())
        task_id = started["task_id"]
        for rows in (
            [make_user_input(0, prompt)],
            [make_canceled_tool(1)],
        ):
            append_main_rows(home, "c1", rows)
            append_full_rows(home, "c1", rows)
            await h.sync(task_id)
        canceled = await h.finish_budget(task_id)
        self.assertEqual((canceled["state"], canceled["reason"]),
                         ("canceled", "canceled_step"))
        self.assertNotIn("result", canceled)
        return task_id

    # ---------- F1 旧 Stop ----------
    async def test_f1_old_stop_does_not_deliver_new_round(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    started = await h.app.dispatch("start", {
                        "project_id": "p1", "environment_id": "w1",
                        "prompt": "旧 Stop 任务",
                    }, h.next_req())
                    task_id = started["task_id"]
                    self.assertEqual(started["delivery"], "created_only")
                    append_main_rows(home, "c1", [make_user_input(0, "旧 Stop 任务")])
                    append_full_rows(home, "c1", [make_user_input(0, "旧 Stop 任务")])
                    await h.sync(task_id)

                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    missing_reply = await h.finish_budget(task_id)
                    self.assertEqual((missing_reply["state"], missing_reply["reason"]),
                                     ("uncertain", "result_incomplete"))
                    self.assertNotIn("result", missing_reply)
                    self.assertNotIn("reply_step", missing_reply)
                    self.assertIn("c1", h.app.manager.slots)

                    # 服务转为 RUNNING，补新工具执行与前台步骤 2。
                    h.run_state = "RUN_STATE_RUNNING"
                    new_exec = [make_tool_planner(1), make_foreground_done(2)]
                    append_main_rows(home, "c1", new_exec)
                    append_full_rows(home, "c1", new_exec)
                    await h.sync(task_id)
                    running = await h.status(task_id)
                    self.assertEqual(running["run_state"], "RUN_STATE_RUNNING")
                    self.assertIn("c1", h.app.manager.slots)

                    # 新轮 R3、IDLE，不发新 Stop：旧 S+ 不得交付 R3。
                    h.run_state = "RUN_STATE_IDLE"
                    reply = make_reply(3, "旧 Stop 后的结果")
                    append_main_rows(home, "c1", [reply])
                    append_full_rows(home, "c1", [reply])
                    await h.sync(task_id)
                    rejected = await h.finish_budget(task_id)
                    self.assertEqual((rejected["state"], rejected["reason"]),
                                     ("uncertain", "missing_stop"),
                                     f"旧 Stop 不得结算新轮，实际快照: {rejected}")
                    self.assertNotIn("result", rejected)
                    self.assertNotIn("reply_step", rejected)
                    self.assertIn("c1", h.app.manager.slots)

                    # 补新 S+ 后只交付 R3 一次。
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    done = await h.status(task_id)
                    self.assertEqual((done["state"], done["reason"]),
                                     ("completed", "NO_TOOL_CALL"))
                    self.assertEqual(done["reply_step"], 3)
                    self.assertEqual(done["result"]["text"], "旧 Stop 后的结果")
                    self.assertNotIn("c1", h.app.manager.slots)
                    waited = await h.wait_now(task_id)
                    self.assertEqual(waited["wait_outcome"], "finished")
                    self.assertEqual(waited["result"]["text"], "旧 Stop 后的结果")
                    completed = [c for c in h.commits
                                 if c["task_id"] == task_id and c.get("state") == "completed"]
                    self.assertEqual(len(completed), 1)
                    self.assertEqual(h.agentapi_calls(), [])
                    creates = h.create_log_calls()
                    self.assertEqual(len(creates), 1)
                    self.assertEqual((creates[0]["project_id"], creates[0]["environment_id"],
                                      creates[0]["prompt"]), ("p1", "w1", "旧 Stop 任务"))

    # ---------- F2 全文错配 ----------
    async def _f2_mismatch_case(self, *, main_model: str, full_model: str,
                                main_full_text: str, full_text: str) -> dict:
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    started = await h.app.dispatch("start", {
                        "project_id": "p1", "environment_id": "w1",
                        "prompt": "全文校验",
                    }, h.next_req())
                    task_id = started["task_id"]
                    for rows in (
                        [make_user_input(0, "全文校验")],
                    ):
                        append_main_rows(home, "c1", rows)
                        append_full_rows(home, "c1", rows)
                        await h.sync(task_id)
                    main_row = make_truncated_row(
                        make_reply(1, main_full_text, model=main_model), 12)
                    full_row = make_reply(1, full_text, model=full_model)
                    append_main_rows(home, "c1", [main_row])
                    append_full_rows(home, "c1", [full_row])
                    await h.sync(task_id)
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    status = await h.finish_budget(task_id)
                    self.assertEqual((status["state"], status["reason"]),
                                     ("uncertain", "result_incomplete"),
                                     f"全文错配不得交付，实际快照: {status}")
                    self.assert_no_reply_keys(status)
                    self.assertIsNone(status.get("actual_model"))
                    self.assertIn("c1", h.app.manager.slots)
                    self.assertEqual(h.agentapi_calls(), [])
                    creates = h.create_log_calls()
                    self.assertEqual(len(creates), 1)
                    self.assertEqual((creates[0]["project_id"], creates[0]["environment_id"],
                                      creates[0]["prompt"]), ("p1", "w1", "全文校验"))
                    return status

    async def test_f2_fulltext_mismatch_rejected_by_model_or_retained_edges(self):
        new_text = "NEW_BEGIN___" + "a" * 80 + "___NEW_END__"
        old_text = "OLD_BEGIN___" + "a" * 80 + "___OLD_END__"
        prefix_mismatch = "OLD_BEGIN___" + "a" * 80 + "___NEW_END__"
        suffix_mismatch = "NEW_BEGIN___" + "a" * 80 + "___OLD_END__"
        cases = [
            ("model_and_content", "gemini-4-neon-high", "gemini-4-neon-xhigh",
             new_text, old_text),
            ("model_only", "gemini-4-neon-high", "gemini-4-neon-xhigh",
             new_text, new_text),
            ("content_edges_only", "gemini-4-neon-high", "gemini-4-neon-high",
             new_text, old_text),
            ("prefix_only", "gemini-4-neon-high", "gemini-4-neon-high",
             new_text, prefix_mismatch),
            ("suffix_only", "gemini-4-neon-high", "gemini-4-neon-high",
             new_text, suffix_mismatch),
        ]
        for label, main_model, full_model, main_text, full_text in cases:
            with self.subTest(case=label):
                await self._f2_mismatch_case(
                    main_model=main_model, full_model=full_model,
                    main_full_text=main_text, full_text=full_text)

    async def test_f2_model_fallback_delivers_with_warning(self):
        new_text = "NEW_BEGIN___" + "a" * 80 + "___NEW_END__"
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    started = await h.app.dispatch("start", {
                        "project_id": "p1", "environment_id": "w1",
                        "prompt": "模型回退", "model": "neon-high",
                    }, h.next_req())
                    task_id = started["task_id"]
                    for rows in ([make_user_input(0, "模型回退")],):
                        append_main_rows(home, "c1", rows)
                        append_full_rows(home, "c1", rows)
                        await h.sync(task_id)
                    main_row = make_truncated_row(
                        make_reply(1, new_text, model="gemini-4-neon-xhigh"), 12)
                    full_row = make_reply(1, new_text, model="gemini-4-neon-xhigh")
                    append_main_rows(home, "c1", [main_row])
                    append_full_rows(home, "c1", [full_row])
                    await h.sync(task_id)
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    done = await h.status(task_id)
                    self.assertEqual(done["state"], "completed")
                    self.assertEqual(done["result"]["text"], new_text)
                    self.assertEqual(done["requested_model"], "gemini-4-neon-high")
                    self.assertEqual(done["actual_model"], "gemini-4-neon-xhigh")
                    self.assertEqual(done["observed_models"], ["gemini-4-neon-xhigh"])
                    self.assertIn("model_mismatch", done["warnings"])
                    self.assertNotIn("c1", h.app.manager.slots)
                    self.assertEqual(h.agentapi_calls(), [])
                    creates = h.create_log_calls()
                    self.assertEqual(len(creates), 1)
                    self.assertEqual((creates[0]["project_id"], creates[0]["environment_id"],
                                      creates[0]["prompt"]), ("p1", "w1", "模型回退"))

    # ---------- F3 回执冲突 ----------
    async def test_f3_receipt_conflict_freezes_delivery_and_writes_once(self):
        conflict_response = (
            '{"error":{"code":"FAILED"},"response":{"sendMessage":'
            '{"conversationId":"c2"}}}'
        )
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(
                    home, initial_rows=simple_history("c1"),
                    agentapi_response=conflict_response,
                ) as h:
                    send_req = h.next_req()
                    sent = await h.app.dispatch("send", {
                        "conversation_id": "c1", "prompt": "回执冲突",
                    }, send_req)
                    task_id = sent["task_id"]
                    rows = [make_user_input(2, "回执冲突"),
                            make_reply(3, "不应交付的冲突正文")]
                    append_main_rows(home, "c1", rows)
                    append_full_rows(home, "c1", rows)
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)

                    def assert_conflict(snapshot: dict) -> None:
                        self.assertEqual(
                            (snapshot["state"], snapshot["reason"],
                             snapshot.get("delivery")),
                            ("uncertain", "target_mismatch", "unknown"),
                            f"冲突回执应冻结未知，实际: {snapshot}")
                        self.assertNotIn("input_step", snapshot)
                        self.assertNotIn("reply_step", snapshot)
                        self.assertNotIn("result", snapshot)
                        self.assertIsNone(snapshot.get("actual_model"))
                        self.assertEqual(snapshot.get("observed_models"), [])

                    status = await h.status(task_id)
                    assert_conflict(status)
                    waited = await h.wait_now(task_id)
                    self.assertEqual(waited["wait_outcome"], "uncertain")
                    assert_conflict(waited)
                    again = await h.status(task_id)
                    assert_conflict(again)
                    reconnect = await h.app.dispatch("send", {
                        "conversation_id": "c1", "prompt": "回执冲突",
                    }, send_req)
                    assert_conflict(reconnect)
                    calls = h.agentapi_calls()
                    self.assertEqual(len(calls), 1)
                    self.assertEqual(calls[0],
                                     ["send-message", "--as-user", "c1", "回执冲突"])
                    self.assertNotIn("c2", json.dumps(calls, ensure_ascii=False))
                    self.assertEqual(h.create_log_calls(), [])
                    self.assertIn("c1", h.app.manager.slots)

    # ---------- F4 连续输入 ----------
    async def test_f4_ambiguous_history_allows_new_round_without_changing_old_task(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    started = await h.app.dispatch("start", {
                        "project_id": "p1", "environment_id": "w1",
                        "prompt": "原始任务",
                    }, h.next_req())
                    old_task = started["task_id"]
                    first_rows = [make_user_input(0, "原始任务"),
                                  make_user_input(1, "人工插话"),
                                  make_reply(2, "人工回复")]
                    append_main_rows(home, "c1", first_rows)
                    append_full_rows(home, "c1", first_rows)
                    await h.sync(old_task)
                    await h.stop(fully_idle=True)
                    await h.sync(old_task)

                    old_status = await h.status(old_task)
                    self.assertEqual(
                        (old_status["state"], old_status["reason"]),
                        ("uncertain", "ambiguous_input"),
                        f"旧任务应冻结为插话未知，实际: {old_status}")
                    self.assertNotIn("result", old_status)
                    self.assertNotIn("reply_step", old_status)
                    self.assertNotIn("c1", h.app.manager.slots)
                    session = await h.session_status("c1")
                    self.assertEqual(session["activity"], "clear")
                    self.assertIsNone(session["active_task_id"])

                    sent = await self.dispatch_ok(h, "send", {
                        "conversation_id": "c1", "prompt": "续发轮",
                    }, h.next_req())
                    new_task = sent["task_id"]
                    self.assertEqual(sent["delivery"], "accepted")
                    new_rows = [make_user_input(3, "续发轮"),
                                make_reply(4, "新轮结果")]
                    append_main_rows(home, "c1", new_rows)
                    append_full_rows(home, "c1", new_rows)
                    await h.stop(fully_idle=True)
                    await h.sync(new_task)
                    done = await h.status(new_task)
                    self.assertEqual(done["state"], "completed")
                    self.assertEqual(done["input_step"], 3)
                    self.assertEqual(done["reply_step"], 4)
                    self.assertEqual(done["result"]["text"], "新轮结果")
                    self.assertNotIn("c1", h.app.manager.slots)

                    old_again = await h.status(old_task)
                    self.assertEqual(
                        (old_again["state"], old_again["reason"]),
                        ("uncertain", "ambiguous_input"))
                    self.assertNotIn("result", old_again)
                    self.assertNotIn("reply_step", old_again)
                    creates = h.create_log_calls()
                    self.assertEqual(len(creates), 1)
                    self.assertEqual((creates[0]["project_id"], creates[0]["environment_id"],
                                      creates[0]["prompt"]), ("p1", "w1", "原始任务"))
                    self.assertEqual(h.agentapi_calls(), [
                        ["send-message", "--as-user", "c1", "续发轮"],
                    ])

    # ---------- F5 取消与接管 ----------
    async def test_f5_in_place_continuation_after_canceled_step(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    old_task = await self._cancel_task(h, home, "取消任务")
                    self.assertNotIn("c1", h.app.manager.slots)

                    sent = await self.dispatch_ok(h, "send", {
                        "conversation_id": "c1", "prompt": "续发轮",
                    }, h.next_req())
                    new_task = sent["task_id"]
                    self.assertEqual(sent["delivery"], "accepted")
                    rows = [make_user_input(2, "续发轮"),
                            make_reply(3, "取消后续发结果")]
                    append_main_rows(home, "c1", rows)
                    append_full_rows(home, "c1", rows)
                    await h.stop(fully_idle=True)
                    await h.sync(new_task)
                    done = await h.status(new_task)
                    self.assertEqual(done["state"], "completed")
                    self.assertEqual(done["input_step"], 2)
                    self.assertEqual(done["reply_step"], 3)
                    self.assertEqual(done["result"]["text"], "取消后续发结果")

                    old = await h.status(old_task)
                    self.assertEqual((old["state"], old["reason"]),
                                     ("canceled", "canceled_step"))
                    self.assertNotIn("result", old)
                    creates = h.create_log_calls()
                    self.assertEqual(len(creates), 1)
                    self.assertEqual((creates[0]["project_id"], creates[0]["environment_id"],
                                      creates[0]["prompt"]), ("p1", "w1", "取消任务"))
                    self.assertEqual(h.agentapi_calls(), [
                        ["send-message", "--as-user", "c1", "续发轮"],
                    ])

    async def test_f5_continuation_after_desktop_round_following_cancel(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    old_task = await self._cancel_task(h, home, "取消任务")
                    desktop = [make_user_input(2, "桌面新一轮"),
                               make_reply(3, "桌面回复")]
                    append_main_rows(home, "c1", desktop)
                    append_full_rows(home, "c1", desktop)

                    sent = await self.dispatch_ok(h, "send", {
                        "conversation_id": "c1", "prompt": "客户端续发",
                    }, h.next_req())
                    new_task = sent["task_id"]
                    self.assertEqual(sent["delivery"], "accepted")
                    rows = [make_user_input(4, "客户端续发"),
                            make_reply(5, "客户端续发结果")]
                    append_main_rows(home, "c1", rows)
                    append_full_rows(home, "c1", rows)
                    await h.stop(fully_idle=True)
                    await h.sync(new_task)
                    done = await h.status(new_task)
                    self.assertEqual(done["state"], "completed")
                    self.assertEqual(done["input_step"], 4)
                    self.assertEqual(done["reply_step"], 5)
                    self.assertEqual(done["result"]["text"], "客户端续发结果")

                    old = await h.status(old_task)
                    self.assertEqual((old["state"], old["reason"]),
                                     ("canceled", "canceled_step"))
                    self.assertNotIn("result", old)
                    creates = h.create_log_calls()
                    self.assertEqual(len(creates), 1)
                    self.assertEqual((creates[0]["project_id"], creates[0]["environment_id"],
                                      creates[0]["prompt"]), ("p1", "w1", "取消任务"))
                    self.assertEqual(h.agentapi_calls(), [
                        ["send-message", "--as-user", "c1", "客户端续发"],
                    ])

    async def test_f5_cancel_with_pending_background_rejects_continuation_without_write(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    started = await h.app.dispatch("start", {
                        "project_id": "p1", "environment_id": "w1",
                        "prompt": "取消后台",
                    }, h.next_req())
                    task_id = started["task_id"]
                    rows = [make_user_input(0, "取消后台"),
                            make_background_start("c1", 1)]
                    append_main_rows(home, "c1", rows)
                    append_full_rows(home, "c1", rows)
                    await h.sync(task_id)
                    await h.stop(fully_idle=True, reason="USER_CANCELED")
                    await h.sync(task_id)
                    canceled = await h.status(task_id)
                    self.assertEqual((canceled["state"], canceled["reason"]),
                                     ("canceled", "USER_CANCELED"))
                    self.assertEqual(canceled["pending_background"], 1)
                    self.assertIn("c1", h.app.manager.slots)
                    session = await h.session_status("c1")
                    self.assertEqual(session["activity"], "busy")

                    with self.assertRaises(sidecar.SidecarError) as ctx:
                        await h.app.dispatch("send", {
                            "conversation_id": "c1", "prompt": "不应写入",
                        }, h.next_req())
                    self.assertIn(ctx.exception.code, ("busy", "activity_unknown"))
                    self.assertEqual(h.agentapi_calls(), [])
                    unchanged = await h.status(task_id)
                    self.assertEqual((unchanged["state"], unchanged["reason"]),
                                     ("canceled", "USER_CANCELED"))
                    creates = h.create_log_calls()
                    self.assertEqual(len(creates), 1)
                    self.assertEqual((creates[0]["project_id"], creates[0]["environment_id"],
                                      creates[0]["prompt"]), ("p1", "w1", "取消后台"))

    # ---------- F6 最后一次通知丢失 ----------
    async def test_f6_lost_last_notice_missing_stop_then_late_stop_delivers(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    started = await h.app.dispatch("start", {
                        "project_id": "p1", "environment_id": "w1",
                        "prompt": "运行测试",
                    }, h.next_req())
                    task_id = started["task_id"]
                    rows = sample_background_rows("c1", "运行测试")
                    append_main_rows(home, "c1", rows[:4])
                    append_full_rows(home, "c1", rows[:4])
                    await h.sync(task_id)
                    await h.stop(fully_idle=False)
                    await h.sync(task_id)
                    running = await h.status(task_id)
                    self.assertEqual(running["state"], "running")
                    self.assertEqual(running["pending_background"], 1)
                    self.assertNotIn("result", running)

                    append_main_rows(home, "c1", rows[4:])
                    append_full_rows(home, "c1", rows[4:])
                    await h.sync(task_id)
                    missing = await h.finish_budget(task_id)
                    self.assertEqual(
                        (missing["state"], missing["reason"]),
                        ("uncertain", "missing_stop"),
                        f"末通知后无 Stop 应耗尽复核，实际: {missing}")
                    self.assertNotIn("result", missing)
                    self.assertNotIn("reply_step", missing)
                    self.assertEqual(missing["pending_background"], 0)
                    self.assertIn("c1", h.app.manager.slots)
                    waited = await h.wait_now(task_id)
                    self.assertEqual(waited["wait_outcome"], "uncertain")
                    self.assertNotIn("result", waited)
                    self.assertNotIn("reply_step", waited)

                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    done = await h.status(task_id)
                    self.assertEqual((done["state"], done["reason"]),
                                     ("completed", "NO_TOOL_CALL"))
                    self.assertEqual(done["reply_step"], 6)
                    self.assertEqual(done["result"]["text"], "3 项测试通过")
                    self.assertNotIn("c1", h.app.manager.slots)
                    final_wait = await h.wait_now(task_id)
                    self.assertEqual(final_wait["wait_outcome"], "finished")
                    self.assertEqual(final_wait["result"]["text"], "3 项测试通过")
                    self.assertEqual(h.agentapi_calls(), [])
                    creates = h.create_log_calls()
                    self.assertEqual(len(creates), 1)
                    self.assertEqual((creates[0]["project_id"], creates[0]["environment_id"],
                                      creates[0]["prompt"]), ("p1", "w1", "运行测试"))

    # ---------- F7 两条通知待补读 ----------
    def _f7_rows(self):
        full4 = make_background_finish(4, "c1", 2)
        full5 = make_background_finish(5, "c1", 3)
        full6 = make_reply(6, "两个后台均完成")
        prefix = [sample_background_rows("c1", "运行测试")[0],
                  make_tool_planner(1),
                  make_background_start("c1", 2),
                  make_background_start("c1", 3)]
        main = prefix + [make_truncated_row(full4, 12),
                         make_truncated_row(full5, 12), dict(full6)]
        return prefix, main, [full4, full5, full6]

    async def _f7_prepare(self, h: ReplayHarness, home: Path):
        started = await h.app.dispatch("start", {
            "project_id": "p1", "environment_id": "w1",
            "prompt": "运行测试",
        }, h.next_req())
        task_id = started["task_id"]
        prefix, main, full_tail = self._f7_rows()
        append_main_rows(home, "c1", prefix)
        append_full_rows(home, "c1", prefix)
        await h.sync(task_id)
        early = await h.status(task_id)
        self.assertEqual(early["pending_background"], 2)
        append_main_rows(home, "c1", main[4:])
        await h.stop(fully_idle=True)
        await h.sync(task_id)
        for _ in range(5):
            if {4, 5} <= set(h.read_full_steps):
                break
            snap = await h.status(task_id)
            if snap["state"] != "verifying":
                break
            await h.advance_retry(task_id)
        return task_id, full_tail

    async def test_f7_two_notices_attempted_then_resolved_with_last_notice_step(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    task_id, full_tail = await self._f7_prepare(h, home)
                    pre = await h.status(task_id)
                    self.assertNotIn("result", pre)
                    self.assertNotIn("reply_step", pre)
                    self.assertTrue(
                        {4, 5} <= set(h.read_full_steps),
                        f"两条待补通知均应尝试补读，实际步骤: {h.read_full_steps}")
                    append_full_rows(home, "c1", full_tail)
                    await h.sync(task_id)
                    done = await h.status(task_id)
                    self.assertEqual(
                        (done["state"], done["reason"]),
                        ("completed", "NO_TOOL_CALL"),
                        f"补全两条通知后应交付最终回复，实际: {done}")
                    self.assertEqual(done["pending_background"], 0)
                    self.assertEqual(done["reply_step"], 6)
                    self.assertEqual(done["result"]["text"], "两个后台均完成")
                    self.assertNotIn("c1", h.app.manager.slots)
                    completed = [c for c in h.commits
                                 if c["task_id"] == task_id and c.get("state") == "completed"]
                    self.assertEqual(len(completed), 1)
                    self.assertEqual(completed[0].get("last_notice_step"), 5)
                    waited = await h.wait_now(task_id)
                    self.assertEqual(waited["wait_outcome"], "finished")
                    self.assertEqual(h.agentapi_calls(), [])
                    self.assertEqual(len(h.create_log_calls()), 1)

    async def test_f7_one_by_one_and_duplicate_full_notice_resolution(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    task_id, full_tail = await self._f7_prepare(h, home)
                    append_full_rows(home, "c1", [full_tail[0]])
                    await h.sync(task_id)
                    partial = await h.status(task_id)
                    self.assertEqual(
                        partial["pending_background"], 1,
                        f"逐条补齐第一条通知后应只剩一个后台，实际: {partial}")
                    self.assertNotIn("result", partial)
                    self.assertNotIn("reply_step", partial)

                    # 第二条通知全文重复相同记录，仍应去重接受并只交付最终回复。
                    append_full_rows(home, "c1", [full_tail[1], dict(full_tail[1]), full_tail[2]])
                    await h.sync(task_id)
                    done = await h.status(task_id)
                    self.assertEqual(done["state"], "completed")
                    self.assertEqual(done["pending_background"], 0)
                    self.assertEqual(done["reply_step"], 6)
                    self.assertEqual(done["result"]["text"], "两个后台均完成")
                    self.assertNotIn("c1", h.app.manager.slots)
                    completed = [c for c in h.commits
                                 if c["task_id"] == task_id and c.get("state") == "completed"]
                    self.assertEqual(len(completed), 1)
                    self.assertEqual(completed[0].get("last_notice_step"), 5)

    async def test_f7_one_notice_always_missing_exhausts_with_remaining_background(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    task_id, full_tail = await self._f7_prepare(h, home)
                    append_full_rows(home, "c1", [full_tail[0]])
                    await h.sync(task_id)
                    missing = await h.finish_budget(task_id)
                    self.assertEqual(
                        (missing["state"], missing["reason"]),
                        ("uncertain", "result_incomplete"),
                        f"一条通知缺失应耗尽复核，实际: {missing}")
                    self.assertEqual(missing["pending_background"], 1)
                    self.assertNotIn("result", missing)
                    self.assertNotIn("reply_step", missing)
                    self.assertIn("c1", h.app.manager.slots)
                    waited = await h.wait_now(task_id)
                    self.assertEqual(waited["wait_outcome"], "uncertain")
                    self.assertNotIn("result", waited)
                    self.assertNotIn("reply_step", waited)
                    self.assertEqual(h.agentapi_calls(), [])
                    self.assertEqual(len(h.create_log_calls()), 1)

    # ---------- F8 关闭等待 ----------
    async def test_f8_wait_task_wakes_and_raises_unavailable_on_shutdown(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home, initial_rows=simple_history("c1")) as h:
                    started = await h.app.dispatch("send", {
                        "conversation_id": "c1", "prompt": "进入等待",
                    }, h.next_req())
                    task_id = started["task_id"]
                    self.assertEqual(started["delivery"], "accepted")
                    attached = asyncio.Event()
                    original_attach = h.app.manager.attach_waiter

                    def attach(record, event):
                        handle = original_attach(record, event)
                        attached.set()
                        return handle

                    h.app.manager.attach_waiter = attach
                    waiter = asyncio.create_task(
                        observation.wait_task(h.app.manager, task_id, 30))
                    await asyncio.wait_for(attached.wait(), 5.0)
                    self.assertTrue(any(slot.waiters
                                        for slot in h.app.manager.slots.values()))
                    h.app.shutdown()
                    with self.assertRaises(tasks.TaskError) as ctx:
                        await asyncio.wait_for(waiter, 5.0)
                    self.assertEqual(ctx.exception.code, "unavailable")
                    self.assertTrue(all(not slot.waiters
                                        for slot in h.app.manager.slots.values()))
                    self.assertEqual(h.app.manager._orphan_waiters, {})
                    self.assertEqual(len(h.agentapi_calls()), 1)
                    self.assertEqual(h.agentapi_calls(), [
                        ["send-message", "--as-user", "c1", "进入等待"],
                    ])

    async def test_f8_wait_task_after_shutdown_raises_task_error_without_name_error(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home, initial_rows=simple_history("c1")) as h:
                    started = await h.app.dispatch("send", {
                        "conversation_id": "c1", "prompt": "关闭后等待",
                    }, h.next_req())
                    task_id = started["task_id"]
                    self.assertEqual(started["delivery"], "accepted")
                    h.app.shutdown()
                    with self.assertRaises(tasks.TaskError) as ctx:
                        await observation.wait_task(h.app.manager, task_id, 0)
                    self.assertEqual(ctx.exception.code, "unavailable")
                    self.assertEqual(h.app.manager._orphan_waiters, {})
                    self.assertTrue(all(not slot.waiters
                                        for slot in h.app.manager.slots.values()))
                    self.assertEqual(len(h.agentapi_calls()), 1)

    def test_f8_sidecar_shutdown_wait_cli_exits_4_without_stack_or_write(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_project_config(home, "p1.json", cfg())
            write_transcript(home, "c1", simple_history("c1"))
            recorded = home / "agentapi-calls.jsonl"
            write_agentapi_script(home, recorded, mode="wrapper", append=True)

            def responder(method, path, headers, body):
                if path.endswith("/GetConversation"):
                    cid = json.loads(body)["conversationId"]
                    return 200, {}, json.dumps({
                        "conversation": {
                            "id": cid,
                            "metadata": {"projectId": "p1", "environmentId": "w1"},
                            "annotations": {"title": "关闭等待"},
                            "state": {"runState": "RUN_STATE_IDLE"},
                        }
                    }).encode()
                return 404, {}, b"{}"

            with MockUpstream(responder) as upstream:
                marker = home / "wait-attached.marker"
                proc = start_sidecar_with_wait_marker(home, marker, {
                    "ANTIGRAVITY_LS_ADDRESS": upstream.address,
                    "ANTIGRAVITY_CSRF_TOKEN": "token-f8-wait",
                })
                waiter = None
                try:
                    wait_sidecar_ready(home, proc)
                    sent = run_cli(home, [
                        "send", "--session", "c1", "--expect-project", "p1",
                        "--stdin", "--json",
                    ], stdin=b"\xe7\xad\x89\xe5\xbe\x85\xe5\x85\xb3\xe9\x97\xad")
                    self.assertEqual(sent.returncode, 0, sent.stderr)
                    task_id = single_json(sent.stdout)["data"]["task_id"]
                    self.assertEqual(len(read_recorded_args_log(recorded)), 1)

                    waiter = subprocess.Popen(
                        [str(BIN), "wait", task_id, "--timeout", "30", "--json"],
                        cwd=str(home), env=make_env(home),
                        stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                    deadline = time.monotonic() + 5.0
                    while not marker.exists():
                        if time.monotonic() > deadline:
                            self.fail("wait CLI 未登记等待者")
                        time.sleep(0.01)

                    rc, _, err = stop_process(proc, timeout=5.0)
                    self.assertEqual(rc, 0, err)
                    out, waiter_err = waiter.communicate(timeout=5.0)
                    self.assertEqual(waiter.returncode, 4, waiter_err)
                    payload = single_json(out)
                    self.assertFalse(payload["ok"])
                    self.assertIn(payload["error"]["code"],
                                  ("unavailable", "transport_error"))
                    self.assertNotIn(b"Traceback", waiter_err)
                    self.assertNotIn(b"NameError", waiter_err)
                    self.assertNotIn(b"Traceback", err)
                    self.assertNotIn(b"token-f8-wait", err)
                    calls = read_recorded_args_log(recorded)
                    self.assertEqual(len(calls), 1)
                    self.assertEqual(calls[0][-2:], ["c1", "等待关闭"])
                finally:
                    if waiter is not None and waiter.poll() is None:
                        waiter.kill()
                        waiter.communicate(timeout=3)
                    if proc.poll() is None:
                        stop_process(proc)
                    upstream.stop()

    # ---------- F9 插话前的旧 Stop ----------
    async def test_f9_old_stop_invalidated_by_interjection_and_new_round_resumes(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    started = await h.app.dispatch("start", {
                        "project_id": "p1", "environment_id": "w1",
                        "prompt": "插话任务",
                    }, h.next_req())
                    task_id = started["task_id"]
                    first_row = make_user_input(0, "插话任务")
                    append_main_rows(home, "c1", [first_row])
                    append_full_rows(home, "c1", [first_row])
                    await h.sync(task_id)
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    incomplete = await h.finish_budget(task_id)
                    self.assertEqual((incomplete["state"], incomplete["reason"]),
                                     ("uncertain", "result_incomplete"))
                    self.assertIn("c1", h.app.manager.slots)

                    # 同一次追加 H1、R2，保持 IDLE，不发新 Stop。
                    interjection = [make_user_input(1, "人工插话"),
                                    make_reply(2, "人工回复")]
                    append_main_rows(home, "c1", interjection)
                    append_full_rows(home, "c1", interjection)
                    await h.sync(task_id)

                    status = await h.status(task_id)
                    self.assertEqual(
                        (status["state"], status["reason"]),
                        ("uncertain", "ambiguous_input"),
                        f"插话后应保持归属不明，实际: {status}")
                    self.assertNotIn("result", status)
                    self.assertNotIn("reply_step", status)
                    self.assertIn("c1", h.app.manager.slots,
                                  "旧 Stop 不得因插话释放占位")
                    session = await h.session_status("c1")
                    self.assertNotEqual(session["activity"], "clear")

                    with self.assertRaises(sidecar.SidecarError) as ctx:
                        await h.app.dispatch("send", {
                            "conversation_id": "c1", "prompt": "下一轮",
                        }, h.next_req())
                    self.assertIn(ctx.exception.code, ("busy", "activity_unknown"))
                    self.assertEqual(h.agentapi_calls(), [])

                    # 新 S+ 后才释放；沿原历史续发一次成功，旧任务永不交付。
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    self.assertNotIn("c1", h.app.manager.slots)
                    self.assertEqual((status["state"], status["reason"]),
                                     ("uncertain", "ambiguous_input"))
                    self.assertNotIn("result", status)

                    sent = await h.app.dispatch("send", {
                        "conversation_id": "c1", "prompt": "下一轮",
                    }, h.next_req())
                    new_task = sent["task_id"]
                    self.assertEqual(sent["delivery"], "accepted")
                    new_rows = [make_user_input(3, "下一轮"),
                                make_reply(4, "原历史续发成功")]
                    append_main_rows(home, "c1", new_rows)
                    append_full_rows(home, "c1", new_rows)
                    await h.stop(fully_idle=True)
                    await h.sync(new_task)
                    done = await h.status(new_task)
                    self.assertEqual(done["state"], "completed")
                    self.assertEqual(done["input_step"], 3)
                    self.assertEqual(done["reply_step"], 4)
                    self.assertEqual(done["result"]["text"], "原历史续发成功")

                    old = await h.status(task_id)
                    self.assertEqual((old["state"], old["reason"]),
                                     ("uncertain", "ambiguous_input"))
                    self.assertNotIn("result", old)
                    self.assertNotIn("reply_step", old)
                    creates = h.create_log_calls()
                    self.assertEqual(len(creates), 1)
                    self.assertEqual((creates[0]["project_id"], creates[0]["environment_id"],
                                      creates[0]["prompt"]), ("p1", "w1", "插话任务"))
                    self.assertEqual(h.agentapi_calls(), [
                        ["send-message", "--as-user", "c1", "下一轮"],
                    ])

    # ---------- F10 非完成快照 ----------
    async def test_f10_non_completed_snapshots_have_no_reply_step_or_result(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    started = await h.app.dispatch("start", {
                        "project_id": "p1", "environment_id": "w1",
                        "prompt": "缺 Stop 任务",
                    }, h.next_req())
                    task_id = started["task_id"]
                    rows = [make_user_input(0, "缺 Stop 任务"),
                            make_reply(1, "五次复核后的正文")]
                    append_main_rows(home, "c1", rows)
                    append_full_rows(home, "c1", rows)
                    await h.sync(task_id)
                    missing = await h.finish_budget(task_id)
                    self.assertEqual(
                        (missing["state"], missing["reason"]),
                        ("uncertain", "missing_stop"),
                        f"无 Stop 耗尽复核应为 missing_stop，实际: {missing}")
                    self.assertNotIn("reply_step", missing,
                                     f"非完成 status 含 reply_step: {missing}")
                    self.assertNotIn("result", missing,
                                     f"非完成 status 含 result: {missing}")
                    self.assertIn("c1", h.app.manager.slots)

                    waited = await h.wait_now(task_id)
                    self.assertEqual(waited["wait_outcome"], "uncertain")
                    self.assertEqual(waited["state"], "uncertain")
                    self.assertEqual(waited["reason"], "missing_stop")
                    self.assertNotIn("reply_step", waited,
                                     f"非完成 wait 含 reply_step: {waited}")
                    self.assertNotIn("result", waited,
                                     f"非完成 wait 含 result: {waited}")

                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    done = await h.status(task_id)
                    self.assertEqual(done["state"], "completed")
                    self.assertEqual(done["reply_step"], 1)
                    self.assertEqual(done["result"]["text"], "五次复核后的正文")
                    done_wait = await h.wait_now(task_id)
                    self.assertEqual(done_wait["wait_outcome"], "finished")
                    self.assertEqual(done_wait["reply_step"], 1)
                    self.assertEqual(done_wait["result"], done["result"])
                    self.assertNotIn("c1", h.app.manager.slots)
                    self.assertEqual(h.agentapi_calls(), [])
                    creates = h.create_log_calls()
                    self.assertEqual(len(creates), 1)
                    self.assertEqual((creates[0]["project_id"], creates[0]["environment_id"],
                                      creates[0]["prompt"]), ("p1", "w1", "缺 Stop 任务"))


class PerformanceFixtureTests(unittest.TestCase):
    def test_r3_performance_cold_start_measurements_are_recorded(self):
        for rounds in (32, 64, 128):
            with self.subTest(rounds=rounds):
                metrics = cold_start_read_metrics(rounds)
                print("R0_PERF " + json.dumps(metrics, ensure_ascii=False, sort_keys=True),
                      file=sys.stderr)
                self.assertEqual(metrics["rounds"], rounds)
                self.assertEqual(metrics["main_rows"], 2 * rounds)
                self.assertEqual(metrics["full_rows"], 2 * rounds)
                self.assertEqual(metrics["baseline_last_step"], 2 * rounds - 1)
                self.assertEqual(metrics["baseline_last_reply_step"], 2 * rounds - 1)
                self.assertGreater(metrics["full_file_bytes"], 0)
                self.assertGreaterEqual(metrics["full_bytes_read"],
                                        metrics["full_file_bytes"])


if __name__ == "__main__":
    unittest.main()
