"""R1 回归与验收：按 refactoring.md §2～§3 断言 F1～F10 及正反扩展行为。

R0 基线 5bd4703/75fadf3 上原 F1～F10 用例曾有意暴露各缺陷；R1 起全部纳入默认
发现。不得 skip、expectedFailure，不得断言旧错误行为，也不得依赖随机超时。
所有场景使用临时 HOME、模拟上游/agentapi 替身与可控单调时钟。
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import secrets
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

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
    transcript_logs,
    truncated_content,
    write_agentapi_script,
    write_project_config,
    write_transcript,
    write_transcript_parts,
    BIN,
)
import sidecar
from runtime import tasks
from storage import transcript
from upstream import agentapi, conversations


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
                        tasks.wait_task(h.app.manager, task_id, 30))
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
                        await tasks.wait_task(h.app.manager, task_id, 0)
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


class R1AcceptanceTests(unittest.IsolatedAsyncioTestCase):
    """R1 §3 扩展正反例：实际适配器、全文对齐、Stop 边界、接管与快照矩阵。"""

    async def _start_task(self, h: ReplayHarness, prompt: str, *,
                          model: str | None = None) -> str:
        args = {"project_id": "p1", "environment_id": "w1", "prompt": prompt}
        if model is not None:
            args["model"] = model
        started = await h.app.dispatch("start", args, h.next_req())
        return started["task_id"]

    def assert_no_reply_fields(self, snapshot: dict) -> None:
        self.assertNotIn("reply_step", snapshot, f"非完成快照不应含 reply_step: {snapshot}")
        self.assertNotIn("result", snapshot, f"非完成快照不应含 result: {snapshot}")

    async def test_stop_arriving_during_read_does_not_validate_later_rows(self):
        for mode in ("tool", "interjection"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as td:
                home = Path(td)
                with isolated_env(home), backoff():
                    async with ReplayHarness(home) as h:
                        task_id = await self._start_task(h, "读取期间旧Stop")
                        append_main_rows(home, "c1", [make_user_input(0, "读取期间旧Stop")])
                        append_full_rows(home, "c1", [make_user_input(0, "读取期间旧Stop")])
                        await h.sync(task_id)
                        entered = asyncio.Event()
                        release = asyncio.Event()
                        first = [True]
                        original_get = h.app._get_conversation

                        async def gated_get(cid):
                            if first[0]:
                                first[0] = False
                                entered.set()
                                await release.wait()
                            return await original_get(cid)

                        h.app._get_conversation = gated_get
                        h.clock.advance(32)  # 进入真实上游查询，再制造读期间的竞态。
                        check = asyncio.create_task(h.status(task_id))
                        await asyncio.wait_for(entered.wait(), 2.0)
                        # Stop 在读取期间到达；读取结束后才追加的新轮记录不能被它证明结束。
                        await h.stop(fully_idle=True)
                        if mode == "tool":
                            rows = [make_tool_planner(1), make_foreground_done(2),
                                    make_reply(3, "新工具后的结果")]
                        else:
                            rows = [make_user_input(1, "读取中人工插话"),
                                    make_reply(2, "人工回复")]
                        append_main_rows(home, "c1", rows)
                        append_full_rows(home, "c1", rows)
                        release.set()
                        await asyncio.wait_for(check, 2.0)
                        await h.sync(task_id)
                        if mode == "tool":
                            missing = await h.finish_budget(task_id)
                            self.assertEqual(
                                (missing["state"], missing["reason"]),
                                ("uncertain", "missing_stop"))
                            self.assert_no_reply_fields(missing)
                            self.assertIn("c1", h.app.manager.slots)
                            await h.stop(fully_idle=True)
                            await h.sync(task_id)
                            done = await h.status(task_id)
                            self.assertEqual(done["state"], "completed")
                            self.assertEqual(done["result"]["text"], "新工具后的结果")
                        else:
                            state = await h.status(task_id)
                            self.assertEqual((state["state"], state["reason"]),
                                             ("uncertain", "ambiguous_input"))
                            self.assert_no_reply_fields(state)
                            self.assertIn("c1", h.app.manager.slots)
                            self.assertNotEqual(
                                (await h.session_status("c1"))["activity"], "clear")
                            await h.stop(fully_idle=True)
                            await h.sync(task_id)
                            self.assertNotIn("c1", h.app.manager.slots)
                            final = await h.status(task_id)
                            self.assertEqual((final["state"], final["reason"]),
                                             ("uncertain", "ambiguous_input"))
                            self.assert_no_reply_fields(final)

    async def test_stop_during_refresh_thread_does_not_validate_same_cycle_rows(self):
        for mode in ("tool", "interjection"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as td:
                home = Path(td)
                with isolated_env(home), backoff():
                    async with ReplayHarness(home) as h:
                        task_id = await self._start_task(h, "刷新线程旧Stop")
                        append_main_rows(home, "c1", [make_user_input(0, "刷新线程旧Stop")])
                        append_full_rows(home, "c1", [make_user_input(0, "刷新线程旧Stop")])
                        await h.sync(task_id)
                        entered = threading.Event()
                        release = threading.Event()
                        timed_out = [False]
                        first = [True]
                        original_refresh = h.current_obs.reader.refresh

                        def gated_refresh(cursor=None):
                            if first[0]:
                                first[0] = False
                                entered.set()
                                if not release.wait(timeout=2.0):
                                    timed_out[0] = True
                            return original_refresh(cursor)

                        h.current_obs.reader.refresh = gated_refresh
                        check = asyncio.create_task(h.status(task_id))
                        for _ in range(400):
                            if entered.is_set():
                                break
                            await asyncio.sleep(0.005)
                        self.assertTrue(entered.is_set(), "观察器未进入刷新读取")
                        # Stop 在 refresh 线程读取前到达；随后写入的新轮记录在同一次
                        # 读取与版本冲突候选里出现，必须使这个旧 Stop 失效。
                        await h.stop(fully_idle=True)
                        if mode == "tool":
                            rows = [make_tool_planner(1), make_foreground_done(2),
                                    make_reply(3, "刷新后新结果")]
                        else:
                            rows = [make_user_input(1, "刷新中人工插话"),
                                    make_reply(2, "刷新中人工回复")]
                        append_main_rows(home, "c1", rows)
                        append_full_rows(home, "c1", rows)
                        release.set()
                        await asyncio.wait_for(check, 2.0)
                        await h.sync(task_id)
                        self.assertFalse(timed_out[0], "刷新读取门控超时，未覆盖冲突重放路径")
                        if mode == "tool":
                            missing = await h.finish_budget(task_id)
                            self.assertEqual(
                                (missing["state"], missing["reason"]),
                                ("uncertain", "missing_stop"))
                            self.assert_no_reply_fields(missing)
                            self.assertIn("c1", h.app.manager.slots)
                            await h.stop(fully_idle=True)
                            await h.sync(task_id)
                            done = await h.status(task_id)
                            self.assertEqual(done["state"], "completed")
                            self.assertEqual(done["result"]["text"], "刷新后新结果")
                        else:
                            state = await h.status(task_id)
                            self.assertEqual((state["state"], state["reason"]),
                                             ("uncertain", "ambiguous_input"))
                            self.assert_no_reply_fields(state)
                            self.assertIn("c1", h.app.manager.slots)
                            self.assertNotEqual(
                                (await h.session_status("c1"))["activity"], "clear")
                            await h.stop(fully_idle=True)
                            await h.sync(task_id)
                            self.assertNotIn("c1", h.app.manager.slots)
                            final = await h.status(task_id)
                            self.assertEqual((final["state"], final["reason"]),
                                             ("uncertain", "ambiguous_input"))
                            self.assert_no_reply_fields(final)

    async def test_f2_stored_full_witness_appended_conflict_and_positive_tails(self):
        full_text = "存储全文开头__" + "文" * 80 + "__存储全文结尾"
        for mode in ("duplicate", "unrelated", "conflict"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as td:
                home = Path(td)
                with isolated_env(home), backoff():
                    async with ReplayHarness(home) as h:
                        task_id = await self._start_task(h, "存储全文冲突")
                        user = [make_user_input(0, "存储全文冲突")]
                        append_main_rows(home, "c1", user)
                        append_full_rows(home, "c1", user)
                        await h.sync(task_id)
                        main_reply = make_truncated_row(make_reply(1, full_text), 12)
                        full_reply = make_reply(1, full_text)
                        append_main_rows(home, "c1", [main_reply])
                        append_full_rows(home, "c1", [full_reply])
                        await h.sync(task_id)
                        before = await h.status(task_id)
                        self.assertEqual(before["state"], "verifying")
                        self.assertEqual(before["input_step"], 0)
                        if mode == "duplicate":
                            append_full_rows(home, "c1", [make_reply(1, full_text)])
                        elif mode == "unrelated":
                            append_full_rows(home, "c1", [
                                make_reply(2, "无关合法追加__" + "后" * 40 + "__尾部")])
                        else:
                            append_full_rows(home, "c1", [
                                make_reply(1, "冲突旧正文__" + "旧" * 80 + "__冲突结尾")])
                        await h.stop(fully_idle=True)
                        await h.sync(task_id)
                        if mode in ("duplicate", "unrelated"):
                            done = await h.status(task_id)
                            self.assertEqual(
                                (done["state"], done["result"]["text"]),
                                ("completed", full_text), f"{mode} 不得误伤: {done}")
                            self.assertEqual(done["reply_step"], 1)
                            self.assertNotIn("c1", h.app.manager.slots)
                            self.assertEqual(h.agentapi_calls(), [])
                        else:
                            blocked = await h.finish_budget(task_id)
                            self.assertEqual(
                                (blocked["state"], blocked["reason"]),
                                ("uncertain", "result_incomplete"),
                                f"追加冲突副本不得交付: {blocked}")
                            self.assert_no_reply_fields(blocked)
                            self.assertIn("c1", h.app.manager.slots)
                            self.assertNotEqual(
                                (await h.session_status("c1"))["activity"], "clear")
                            self.assertEqual(
                                [c for c in h.commits if c["task_id"] == task_id
                                 and c.get("state") == "completed"], [])
                            # 恢复完整记录后可按原步骤重新核实并完成。
                            write_transcript_parts(
                                home, "c1",
                                user + [main_reply], user + [full_reply])
                            await h.sync(task_id)
                            recovered = await h.finish_budget(task_id)
                            self.assertEqual(
                                (recovered["state"], recovered["result"]["text"]),
                                ("completed", full_text))
                            self.assertNotIn("c1", h.app.manager.slots)

        for failure in ("false", "raise"):
            with self.subTest(batch_failure=failure), tempfile.TemporaryDirectory() as td:
                home = Path(td)
                with isolated_env(home), backoff():
                    async with ReplayHarness(home) as h:
                        task_id = await self._start_task(h, "批量核验失败")
                        user = [make_user_input(0, "批量核验失败")]
                        append_main_rows(home, "c1", user)
                        append_full_rows(home, "c1", user)
                        await h.sync(task_id)
                        main_reply = make_truncated_row(make_reply(1, full_text), 12)
                        full_reply = make_reply(1, full_text)
                        append_main_rows(home, "c1", [main_reply])
                        append_full_rows(home, "c1", [full_reply])
                        await h.sync(task_id)
                        self.assertEqual((await h.status(task_id))["state"], "verifying")
                        append_full_rows(home, "c1", [
                            make_reply(1, "冲突旧正文__" + "旧" * 80 + "__冲突结尾")])
                        calls = []

                        def fail_batch(_self, _witnesses, _trusted=None):
                            calls.append(1)
                            if failure == "raise":
                                raise RuntimeError("batch verification failed")
                            return False

                        with mock.patch.object(
                                transcript.TranscriptReader, "verify_full_prefixes",
                                fail_batch):
                            await h.stop(fully_idle=True)
                            await h.sync(task_id)
                            blocked = await h.finish_budget(task_id)
                        self.assertGreaterEqual(len(calls), 1)
                        self.assertEqual(
                            (blocked["state"], blocked["reason"]),
                            ("uncertain", "result_incomplete"))
                        self.assert_no_reply_fields(blocked)
                        self.assertEqual(
                            [c for c in h.commits if c["task_id"] == task_id
                             and c.get("state") == "completed"], [])

    async def test_f7_invalidated_full_notice_restores_pending_and_never_revives(self):
        full_finish = make_background_finish(3, "c1", 2)
        main_finish = make_truncated_row(full_finish, 12)
        prompt = "通知全文失效"
        main_rows = [make_user_input(0, prompt), make_tool_planner(1),
                     make_background_start("c1", 2), main_finish,
                     make_reply(4, "通知失效后的回复")]
        full_rows = [main_rows[0], main_rows[1], main_rows[2], full_finish,
                     main_rows[4]]
        mutated = dict(full_finish)
        mutated["content"] = full_finish["content"].replace(
            "finished with result:", "unverified notification:")
        self.assertTrue(mutated["content"].startswith(full_finish["content"][:12]))
        self.assertTrue(mutated["content"].endswith(full_finish["content"][-12:]))
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    task_id = await self._start_task(h, prompt)
                    append_main_rows(home, "c1", main_rows)
                    append_full_rows(home, "c1", full_rows)
                    await h.sync(task_id)
                    record = h.app.manager.tasks[task_id]
                    await h.wait_until(
                        lambda: record.state == "verifying"
                        and record.pending_background == 0
                        and record.input_step == 0,
                        "未进入已采信通知后的 verifying 状态")
                    # 把完整记录中已采信的通知改为非完成通知。
                    write_transcript_parts(
                        home, "c1", main_rows,
                        [full_rows[0], full_rows[1], full_rows[2], mutated,
                         full_rows[4]])
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    immediately = await h.status(task_id)
                    self.assertEqual(immediately["pending_background"], 1)
                    self.assert_no_reply_fields(immediately)
                    self.assertEqual(
                        [c for c in h.commits if c["task_id"] == task_id
                         and c.get("state") == "completed"], [])
                    # 下一次轮询按原步骤重读失效通知，仍不得复活旧 completed 结论。
                    await h.sync(task_id)
                    later = await h.status(task_id)
                    self.assertNotEqual(later["state"], "completed")
                    self.assertEqual(later["pending_background"], 1)
                    self.assert_no_reply_fields(later)
                    self.assertIn("c1", h.app.manager.slots)
                    self.assertNotEqual(
                        (await h.session_status("c1"))["activity"], "clear")
                    # 恢复有效通知后按原步骤重新核实，后台清零并正常交付。
                    write_transcript_parts(home, "c1", main_rows, full_rows)
                    await h.sync(task_id)
                    await h.sync(task_id)
                    recovered = await h.status(task_id)
                    self.assertEqual(
                        (recovered["state"], recovered["result"]["text"],
                         recovered["reply_step"]),
                        ("completed", "通知失效后的回复", 4))
                    self.assertEqual(recovered["pending_background"], 0)
                    self.assertNotIn("c1", h.app.manager.slots)

    async def test_f7_invalidated_full_background_start_requires_revalidation(self):
        prompt = "后台全文失效"
        full_start = make_background_start("c1", 2)
        main_start = make_truncated_row(full_start, 12)
        finish = make_background_finish(3, "c1", 2)
        reply = make_reply(4, "后台失效后的回复")
        main_rows = [make_user_input(0, prompt), make_tool_planner(1),
                     main_start, finish, reply]
        full_rows = [main_rows[0], main_rows[1], full_start, finish, reply]
        mutated = dict(full_start)
        mutated["content"] = full_start["content"].replace(
            "c1/task-2", "c1/task-99")
        self.assertTrue(mutated["content"].startswith(full_start["content"][:12]))
        self.assertTrue(mutated["content"].endswith(full_start["content"][-12:]))
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    task_id = await self._start_task(h, prompt)
                    append_main_rows(home, "c1", main_rows)
                    append_full_rows(home, "c1", full_rows)
                    await h.sync(task_id)
                    record = h.app.manager.tasks[task_id]
                    await h.wait_until(
                        lambda: record.state == "verifying"
                        and record.pending_background == 0,
                        "未进入已采信后台启动后的 verifying 状态")
                    write_transcript_parts(
                        home, "c1", main_rows,
                        [full_rows[0], full_rows[1], mutated, finish, reply])
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    await h.sync(task_id)
                    blocked = await h.status(task_id)
                    self.assertEqual(
                        (blocked["state"], blocked["reason"]),
                        ("uncertain", "activity_unknown"),
                        f"后台启动全文失效必须进入未知: {blocked}")
                    self.assert_no_reply_fields(blocked)
                    self.assertIn("c1", h.app.manager.slots)
                    await h.sync(task_id)
                    later = await h.status(task_id)
                    self.assertNotEqual(later["state"], "completed")
                    self.assert_no_reply_fields(later)

    async def test_f1_f6_late_first_matching_input_keeps_early_stop(self):
        for mode in ("send", "start"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as td:
                home = Path(td)
                with isolated_env(home), backoff():
                    initial = simple_history("c1") if mode == "send" else []
                    if mode == "start":
                        # 空文件已存在时 Stop 会记录文件身份，覆盖迟写首输入的豁免分支。
                        write_transcript(home, "c1", [])
                    async with ReplayHarness(home, initial_rows=initial) as h:
                        if mode == "send":
                            def fake_send(cid, prompt, *, model):
                                return conversations.WriteReceipt(
                                    "accepted", cid, None, True)
                            h.app._send_message = fake_send
                            prompt = "续发迟输入"
                            started = await h.app.dispatch("send", {
                                "conversation_id": "c1", "prompt": prompt,
                            }, h.next_req())
                            task_id = started["task_id"]
                            self.assertEqual(started["delivery"], "accepted")
                            rows = [make_user_input(2, prompt),
                                    make_reply(3, "续发迟输入结果")]
                        else:
                            prompt = "新建迟输入"
                            started = await h.app.dispatch("start", {
                                "project_id": "p1", "environment_id": "w1",
                                "prompt": prompt,
                            }, h.next_req())
                            task_id = started["task_id"]
                            rows = [make_user_input(0, prompt),
                                    make_reply(1, "新建迟输入结果")]
                        from hook import Stop
                        inbox = h.app.inboxes["c1"]
                        deadline = time.monotonic() + 2.0
                        while time.monotonic_ns() <= inbox.started_ns:
                            if time.monotonic() > deadline:
                                self.fail("无法生成晚于窗口的 Stop 时间")
                        now = time.monotonic_ns()
                        self.assertTrue(h.app.receive_stop(Stop(
                            "c1", "", True, "NO_TOOL_CALL", now,
                            secrets.token_hex(16))))
                        # 停止信号和首个匹配输入/回复在同一同步段追加，随后才让出循环。
                        append_main_rows(home, "c1", rows)
                        append_full_rows(home, "c1", rows)
                        await h.sync(task_id)
                        done = await h.status(task_id)
                        self.assertEqual(
                            (done["state"], done["reply_step"],
                             done["result"]["text"]),
                            ("completed", rows[-1]["step_index"],
                             rows[-1]["content"]), f"{mode} 不得丢失首输入迟写 Stop")
                        self.assertNotIn("c1", h.app.manager.slots)
                        self.assertEqual(len(h.create_log_calls()),
                                         1 if mode == "start" else 0)
                        if mode == "send":
                            self.assertEqual(len(h.agentapi_calls()), 0)

    async def test_f1_f6_late_first_input_stop_rejected_by_new_conflicts(self):
        for mode in ("second_input", "tool", "background"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as td:
                home = Path(td)
                with isolated_env(home), backoff():
                    async with ReplayHarness(
                        home, initial_rows=simple_history("c1")
                    ) as h:
                        def fake_send(cid, prompt, *, model):
                            return conversations.WriteReceipt(
                                "accepted", cid, None, True)
                        h.app._send_message = fake_send
                        prompt = f"冲突{mode}"
                        started = await h.app.dispatch("send", {
                            "conversation_id": "c1", "prompt": prompt,
                        }, h.next_req())
                        task_id = started["task_id"]
                        from hook import Stop
                        inbox = h.app.inboxes["c1"]
                        deadline = time.monotonic() + 2.0
                        while time.monotonic_ns() <= inbox.started_ns:
                            if time.monotonic() > deadline:
                                self.fail("无法生成晚于窗口的 Stop 时间")
                        now = time.monotonic_ns()
                        self.assertTrue(h.app.receive_stop(Stop(
                            "c1", "", True, "NO_TOOL_CALL", now,
                            secrets.token_hex(16))))
                        if mode == "second_input":
                            rows = [make_user_input(2, prompt),
                                    make_user_input(3, "第二用户输入"),
                                    make_reply(4, "不应交付")]
                        elif mode == "tool":
                            rows = [make_user_input(2, prompt),
                                    make_tool_planner(3),
                                    make_reply(4, "不应交付")]
                        else:
                            rows = [make_user_input(2, prompt),
                                    make_background_start("c1", 3),
                                    make_reply(4, "不应交付")]
                        append_main_rows(home, "c1", rows)
                        append_full_rows(home, "c1", rows)
                        await h.sync(task_id)
                        if mode == "second_input":
                            result = await h.finish_budget(task_id)
                            self.assertEqual(
                                (result["state"], result["reason"]),
                                ("uncertain", "ambiguous_input"))
                            self.assert_no_reply_fields(result)
                            self.assertIn("c1", h.app.manager.slots)
                            self.assertNotEqual(
                                (await h.session_status("c1"))["activity"], "clear")
                        elif mode == "tool":
                            result = await h.finish_budget(task_id)
                            self.assertEqual(
                                (result["state"], result["reason"]),
                                ("uncertain", "missing_stop"))
                            self.assert_no_reply_fields(result)
                            self.assertIn("c1", h.app.manager.slots)
                        else:
                            result = await h.status(task_id)
                            self.assertEqual(result["state"], "running")
                            self.assertEqual(result["pending_background"], 1)
                            self.assert_no_reply_fields(result)
                            self.assertIn("c1", h.app.manager.slots)
                        self.assertEqual(
                            [c for c in h.commits if c["task_id"] == task_id
                             and c.get("state") == "completed"], [])

    # ---------- §3.1 F2 全文对齐扩展 ----------
    async def test_f2_fulltext_alignment_acceptance_matrix(self):
        full_text = "对齐扩展开头__" + "文" * 80 + "__对齐扩展结尾"
        for mode in ("early", "late", "missing", "same_step_conflict", "unknown_layout"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as td:
                home = Path(td)
                with isolated_env(home), backoff():
                    async with ReplayHarness(home) as h:
                        task_id = await self._start_task(h, "全文矩阵")
                        rows = [make_user_input(0, "全文矩阵")]
                        append_main_rows(home, "c1", rows)
                        append_full_rows(home, "c1", rows)
                        await h.sync(task_id)
                        main_reply = make_truncated_row(
                            make_reply(1, full_text), 12)
                        full_reply = make_reply(1, full_text)
                        if mode == "early":
                            append_full_rows(home, "c1", [full_reply])
                            append_main_rows(home, "c1", [main_reply])
                        elif mode == "same_step_conflict":
                            append_full_rows(home, "c1", [
                                full_reply,
                                make_reply(1, "冲突的旧正文__" + "旧" * 60 + "__冲突结尾"),
                            ])
                            append_main_rows(home, "c1", [main_reply])
                        elif mode == "unknown_layout":
                            bad_main = dict(main_reply, content="无法唯一解析的截断正文")
                            append_full_rows(home, "c1", [full_reply])
                            append_main_rows(home, "c1", [bad_main])
                        else:
                            append_main_rows(home, "c1", [main_reply])
                            if mode == "late":
                                await h.stop(fully_idle=True)
                                await h.sync(task_id)
                                first = await h.finish_budget(task_id)
                                self.assertEqual(
                                    (first["state"], first["reason"]),
                                    ("uncertain", "result_incomplete"))
                                self.assert_no_reply_fields(first)
                                append_full_rows(home, "c1", [full_reply])
                                await h.sync(task_id)
                        if mode != "late":
                            await h.stop(fully_idle=True)
                            await h.sync(task_id)
                        if mode in ("early",):
                            done = await h.status(task_id)
                        elif mode == "late":
                            done = await h.status(task_id)
                        else:
                            done = await h.finish_budget(task_id)
                        if mode in ("early", "late"):
                            self.assertEqual((done["state"], done["result"]["text"]),
                                             ("completed", full_text))
                            self.assertEqual(done["reply_step"], 1)
                            self.assertNotIn("c1", h.app.manager.slots)
                        else:
                            self.assertEqual(
                                (done["state"], done["reason"]),
                                ("uncertain", "result_incomplete"),
                                f"{mode} 不得交付: {done}")
                            self.assert_no_reply_fields(done)
                            self.assertIn("c1", h.app.manager.slots)
                        self.assertEqual(h.agentapi_calls(), [])
                        self.assertEqual(len(h.create_log_calls()), 1)

    async def test_f2_full_file_change_before_commit_drops_candidate(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            full_text = "提交开头__" + "前" * 80 + "__提交结尾"
            main = [
                make_user_input(0, "提交前变化"),
                make_truncated_row(make_reply(1, full_text), 12),
            ]
            full = [main[0], make_reply(1, full_text)]
            with isolated_env(home), backoff():
                async with ReplayHarness(home, initial_rows=main,
                                         initial_full=full) as h:
                    entered = asyncio.Event()
                    release = asyncio.Event()
                    first = [True]
                    original_get = h.app._get_conversation

                    async def gated_get(cid):
                        if first[0]:
                            first[0] = False
                            entered.set()
                            await release.wait()
                        return await original_get(cid)

                    h.app._get_conversation = gated_get
                    started = await h.app.dispatch("start", {
                        "project_id": "p1", "environment_id": "w1",
                        "prompt": "提交前变化",
                    }, h.next_req())
                    task_id = started["task_id"]
                    await asyncio.wait_for(entered.wait(), 2.0)
                    # 观测器已读全文，提交前追加冲突副本改变正文文件身份与末端。
                    append_full_rows(home, "c1", [
                        make_reply(1, "被篡改的正文__" + "改" * 80 + "__篡改结尾")])
                    release.set()
                    await h.sync(task_id)
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    done = await h.finish_budget(task_id)
                    self.assertEqual(
                        (done["state"], done["reason"]),
                        ("uncertain", "result_incomplete"),
                        f"正文文件变化后不得提交: {done}")
                    self.assert_no_reply_fields(done)
                    self.assertIn("c1", h.app.manager.slots)
                    completed = [c for c in h.commits
                                 if c.get("state") == "completed"]
                    self.assertEqual(completed, [])
                    self.assertEqual(h.agentapi_calls(), [])
                    self.assertEqual(len(h.create_log_calls()), 1)

    async def test_f2_input_unverified_without_delivery(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            prompt = "输入全文校验"
            full_input = f"<USER_REQUEST>\n{prompt}\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\n示例\n</ADDITIONAL_METADATA>"
            # 主记录输入截断为可对齐合成对，但全文内容不匹配主记录首尾。
            main_input = make_truncated_row(make_user_input(0, prompt), 12)
            main_input["content"] = truncated_content(full_input, 12)
            bad_full = dict(make_user_input(0, prompt),
                            content="不同输入__" + "错" * 80 + "__不同结尾")
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    started = await h.app.dispatch("start", {
                        "project_id": "p1", "environment_id": "w1",
                        "prompt": prompt,
                    }, h.next_req())
                    task_id = started["task_id"]
                    append_main_rows(home, "c1", [main_input])
                    append_full_rows(home, "c1", [bad_full])
                    await h.sync(task_id)
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    done = await h.finish_budget(task_id)
                    self.assertEqual((done["state"], done["reason"]),
                                     ("uncertain", "input_unverified"))
                    self.assert_no_reply_fields(done)
                    self.assertIn("c1", h.app.manager.slots)
                    self.assertEqual(h.agentapi_calls(), [])
                    self.assertEqual(len(h.create_log_calls()), 1)

    # ---------- §3.1 F3 实际适配器早/晚回执与非零退出 ----------
    async def test_f3_actual_adapter_conflict_early_late_and_nonzero(self):
        conflict = ('{"error":{"code":"FAILED"},"response":'
                    '{"sendMessage":{"conversationId":"c2"}}}')
        for mode in ("early", "late", "nonzero"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as td:
                home = Path(td)
                with isolated_env(home), backoff():
                    async with ReplayHarness(
                        home, initial_rows=simple_history("c1"),
                        agentapi_response=conflict,
                    ) as h:
                        if mode == "nonzero":
                            write_agentapi_script(
                                home, h.agentapi_log, mode="wrapper",
                                response=conflict, exit_code=1, append=True)
                        entered = asyncio.Event()
                        release = asyncio.Event()

                        async def gated_send(cid, prompt, *, model):
                            entered.set()
                            await release.wait()
                            return await agentapi.send_message(
                                cid, prompt, model=model, timeout=2.0)

                        h.app._send_message = gated_send
                        req_id = h.next_req()
                        task_id = "a" * 32 + "." + req_id
                        send_task = asyncio.create_task(h.app.dispatch("send", {
                            "conversation_id": "c1", "prompt": "实际回执",
                        }, req_id))
                        await asyncio.wait_for(entered.wait(), 2.0)
                        if mode == "early":
                            release.set()
                            snapshot = await send_task
                            # 回执早于输入、回复与 Stop 时，后来的证据也不能解除冲突冻结。
                            rows = [make_user_input(2, "实际回执"),
                                    make_reply(3, "不应交付的正文")]
                            append_main_rows(home, "c1", rows)
                            append_full_rows(home, "c1", rows)
                            await h.stop(fully_idle=True)
                            await h.sync(task_id)
                        else:
                            rows = [make_user_input(2, "实际回执"),
                                    make_reply(3, "不应交付的正文")]
                            append_main_rows(home, "c1", rows)
                            append_full_rows(home, "c1", rows)
                            await h.stop(fully_idle=True)
                            await h.sync(task_id)
                            pending = await h.status(task_id)
                            self.assertEqual(pending["state"], "dispatching")
                            self.assert_no_reply_fields(pending)
                            release.set()
                            snapshot = await send_task
                        for item in (snapshot, await h.status(task_id),
                                     await h.wait_now(task_id)):
                            self.assertEqual(
                                (item["state"], item["reason"],
                                 item.get("delivery")),
                                ("uncertain", "target_mismatch", "unknown"),
                                f"{mode} 冲突应冻结: {item}")
                            self.assertNotIn("input_step", item)
                            self.assert_no_reply_fields(item)
                            self.assertIsNone(item.get("actual_model"))
                            self.assertEqual(item.get("observed_models"), [])
                        self.assertIn("c1", h.app.manager.slots)
                        if mode != "early":
                            await h.stop(fully_idle=True)
                            await h.sync(task_id)
                        reconnect = await h.app.dispatch("send", {
                            "conversation_id": "c1", "prompt": "实际回执",
                        }, req_id)
                        self.assertEqual((reconnect["state"], reconnect["reason"]),
                                         ("uncertain", "target_mismatch"))
                        calls = h.agentapi_calls()
                        self.assertEqual(calls, [
                            ["send-message", "--as-user", "c1", "实际回执"],
                        ])
                        self.assertNotIn("c2", json.dumps(calls, ensure_ascii=False))
                        self.assertEqual(h.create_log_calls(), [])

    # ---------- §3.2 F1/F6 Stop 有效范围扩展 ----------
    async def test_f1_f6_stop_validity_positive_and_negative_edges(self):
        from hook import Stop
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    task_id = await self._start_task(h, "Stop边界")
                    append_main_rows(home, "c1", [make_user_input(0, "Stop边界")])
                    append_full_rows(home, "c1", [make_user_input(0, "Stop边界")])
                    await h.sync(task_id)
                    # 重复同轮 Stop 只结算一次。
                    await h.stop(fully_idle=True)
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    reply = make_reply(1, "同轮延迟正文")
                    append_main_rows(home, "c1", [reply])
                    append_full_rows(home, "c1", [reply])
                    await h.sync(task_id)
                    done = await h.status(task_id)
                    self.assertEqual((done["state"], done["result"]["text"]),
                                     ("completed", "同轮延迟正文"))
                    self.assertNotIn("c1", h.app.manager.slots)
                    completed = [c for c in h.commits
                                 if c["task_id"] == task_id and c.get("state") == "completed"]
                    self.assertEqual(len(completed), 1)

        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    task_id = await self._start_task(h, "旧RUNNING")
                    append_main_rows(home, "c1", [make_user_input(0, "旧RUNNING")])
                    append_full_rows(home, "c1", [make_user_input(0, "旧RUNNING")])
                    await h.sync(task_id)
                    inbox = h.app.inboxes["c1"]
                    expired = Stop("c1", "", True, "NO_TOOL_CALL",
                                   inbox.started_ns, secrets.token_hex(16))
                    other = Stop("c2", "", True, "NO_TOOL_CALL",
                                 inbox.started_ns + 1, secrets.token_hex(16))
                    self.assertFalse(h.app.receive_stop(expired))
                    self.assertFalse(h.app.receive_stop(other))
                    self.assertFalse(inbox.receive(other))
                    with self.assertRaises(ValueError):
                        Stop("child-session", "c1", True, "NO_TOOL_CALL",
                             inbox.started_ns + 1, secrets.token_hex(16))
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    first = await h.finish_budget(task_id)
                    self.assertEqual((first["state"], first["reason"]),
                                     ("uncertain", "result_incomplete"))
                    # S+ 后短暂读到旧 RUNNING 且无新工具执行，不使候选失效。
                    h.run_state = "RUN_STATE_RUNNING"
                    h.clock.advance(32)  # 无文件或事件变化，等上游兜底查询。
                    await h.sync(task_id)
                    running = await h.status(task_id)
                    self.assertEqual(running["run_state"], "RUN_STATE_RUNNING")
                    self.assertIn("c1", h.app.manager.slots)
                    h.run_state = "RUN_STATE_IDLE"
                    reply = make_reply(1, "短暂旧状态后的正文")
                    append_main_rows(home, "c1", [reply])
                    append_full_rows(home, "c1", [reply])
                    await h.sync(task_id)
                    done = await h.finish_budget(task_id)
                    self.assertEqual((done["state"], done["result"]["text"]),
                                     ("completed", "短暂旧状态后的正文"))
                    self.assertNotIn("c1", h.app.manager.slots)
                    # 结束后同名 Stop 不改变已完成任务。
                    self.assertFalse(h.app.receive_stop(Stop(
                        "c1", "c1", True, "NO_TOOL_CALL", time.monotonic_ns(),
                        secrets.token_hex(16))))
                    again = await h.status(task_id)
                    self.assertEqual(again["state"], "completed")

        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    task_id = await self._start_task(h, "早到Stop")
                    rows = sample_background_rows("c1", "早到Stop")
                    append_main_rows(home, "c1", rows[:4])
                    append_full_rows(home, "c1", rows[:4])
                    await h.sync(task_id)
                    self.assertEqual((await h.status(task_id))["pending_background"], 1)
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    running = await h.status(task_id)
                    self.assertEqual(running["state"], "running")
                    append_main_rows(home, "c1", rows[4:])
                    append_full_rows(home, "c1", rows[4:])
                    await h.sync(task_id)
                    done = await h.status(task_id)
                    self.assertEqual((done["state"], done["reason"]),
                                     ("completed", "NO_TOOL_CALL"))
                    self.assertEqual(done["reply_step"], 6)
                    self.assertEqual(done["result"]["text"], "3 项测试通过")
                    self.assertNotIn("c1", h.app.manager.slots)

    # ---------- §3.3 F4/F5 接管连续性与重启证明 ----------
    async def test_f4_f5_serial_continuations_and_instance_restart(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    first = await self._start_task(h, "连续取消")
                    rows = [make_user_input(0, "连续取消"), make_canceled_tool(1)]
                    append_main_rows(home, "c1", rows)
                    append_full_rows(home, "c1", rows)
                    await h.sync(first)
                    canceled = await h.finish_budget(first)
                    self.assertEqual((canceled["state"], canceled["reason"]),
                                     ("canceled", "canceled_step"))

                    results = []
                    for round_index, prompt in enumerate(("第二轮", "第三轮"), start=1):
                        base = round_index * 2
                        sent = await h.app.dispatch("send", {
                            "conversation_id": "c1", "prompt": prompt,
                        }, h.next_req())
                        self.assertEqual(sent["delivery"], "accepted")
                        task_id = sent["task_id"]
                        round_rows = [make_user_input(base, prompt),
                                      make_reply(base + 1, f"{prompt}结果")]
                        append_main_rows(home, "c1", round_rows)
                        append_full_rows(home, "c1", round_rows)
                        await h.stop(fully_idle=True)
                        await h.sync(task_id)
                        done = await h.status(task_id)
                        self.assertEqual(done["state"], "completed")
                        self.assertEqual(done["result"]["text"], f"{prompt}结果")
                        self.assertEqual(done["reply_step"], base + 1)
                        results.append((task_id, done))
                    # 逆序查询新旧任务，不串用快照。
                    for task_id, expected in reversed(results):
                        current = await h.status(task_id)
                        self.assertEqual(current, expected)
                    old = await h.status(first)
                    self.assertEqual((old["state"], old["reason"]),
                                     ("canceled", "canceled_step"))
                    self.assert_no_reply_fields(old)
                    self.assertEqual(h.agentapi_calls(), [
                        ["send-message", "--as-user", "c1", "第二轮"],
                        ["send-message", "--as-user", "c1", "第三轮"],
                    ])
                    self.assertEqual(len(h.create_log_calls()), 1)
                    # 追加一轮取消尾行，使会话末尾不是完整普通回复。
                    tail = await h.app.dispatch("send", {
                        "conversation_id": "c1", "prompt": "取消收尾",
                    }, h.next_req())
                    self.assertEqual(tail["delivery"], "accepted")
                    tail_rows = [make_user_input(6, "取消收尾"),
                                 make_canceled_tool(7)]
                    append_main_rows(home, "c1", tail_rows)
                    append_full_rows(home, "c1", tail_rows)
                    await h.sync(tail["task_id"])
                    canceled_tail = await h.finish_budget(tail["task_id"])
                    self.assertEqual((canceled_tail["state"], canceled_tail["reason"]),
                                     ("canceled", "canceled_step"))
                    calls_before_restart = h.agentapi_calls()

            # 重启后的新实例没有旧 clear 证明，严格回放取消尾行必须拒绝写入。
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as restarted:
                    with self.assertRaises(sidecar.SidecarError) as ctx:
                        await restarted.app.dispatch("send", {
                            "conversation_id": "c1", "prompt": "重启后续发",
                        }, restarted.next_req())
                    self.assertEqual(ctx.exception.code, "activity_unknown")
                    self.assertEqual(restarted.agentapi_calls(), calls_before_restart)

        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    task_id = await self._start_task(h, "证明失效")
                    rows = [make_user_input(0, "证明失效"), make_reply(1, "旧正文")]
                    append_main_rows(home, "c1", rows)
                    append_full_rows(home, "c1", rows)
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    self.assertEqual((await h.status(task_id))["state"], "completed")
                    # 前缀改写：旧 clear 证明废弃并拒绝写入。
                    main_path, _ = transcript_logs(home, "c1")
                    content = main_path.read_text(encoding="utf-8")
                    main_path.write_text(content.replace("旧正文", "改正文"),
                                         encoding="utf-8")
                    with self.assertRaises(sidecar.SidecarError) as ctx:
                        await h.app.dispatch("send", {
                            "conversation_id": "c1", "prompt": "不应写入",
                        }, h.next_req())
                    self.assertEqual(ctx.exception.code, "activity_unknown")
                    self.assertEqual(h.agentapi_calls(), [])
                    # 恢复原前缀并追加半行：仍须拒绝且不写入。
                    main_path.write_text(content, encoding="utf-8")
                    write_transcript(home, "c1", rows)
                    with open(main_path, "a", encoding="utf-8") as stream:
                        stream.write('{"step_index":2')
                    with self.assertRaises(sidecar.SidecarError) as ctx:
                        await h.app.dispatch("send", {
                            "conversation_id": "c1", "prompt": "半行拒绝",
                        }, h.next_req())
                    self.assertEqual(ctx.exception.code, "activity_unknown")
                    self.assertEqual(h.agentapi_calls(), [])

        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    task_id = await self._start_task(h, "状态证明")
                    rows = [make_user_input(0, "状态证明"),
                            make_reply(1, "状态正文")]
                    append_main_rows(home, "c1", rows)
                    append_full_rows(home, "c1", rows)
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    self.assertEqual((await h.status(task_id))["state"], "completed")
                    self.assertEqual(
                        (await h.session_status("c1"))["activity"], "clear")
                    # 运行状态忙碌/未知时不能继续展示旧 clear。
                    h.run_state = "RUN_STATE_RUNNING"
                    busy = await h.session_status("c1")
                    self.assertEqual(busy["activity"], "busy")
                    h.run_state = "RUN_STATE_IDLE"
                    self.assertEqual(
                        (await h.session_status("c1"))["activity"], "clear")
                    # 纯追加后展示 unknown，但保留旧边界证明供 send 校验前缀并回放追加。
                    appended = [make_user_input(2, "桌面追加轮"),
                                make_reply(3, "桌面追加回复")]
                    append_main_rows(home, "c1", appended)
                    append_full_rows(home, "c1", appended)
                    changed = await h.session_status("c1")
                    self.assertEqual(changed["activity"], "unknown")
                    self.assertIn("c1", h.app.manager.session_clear_witness)
                    sent = await h.app.dispatch("send", {
                        "conversation_id": "c1", "prompt": "追加后续发",
                    }, h.next_req())
                    self.assertEqual(sent["delivery"], "accepted")
                    next_rows = [make_user_input(4, "追加后续发"),
                                 make_reply(5, "追加后续发结果")]
                    append_main_rows(home, "c1", next_rows)
                    append_full_rows(home, "c1", next_rows)
                    await h.stop(fully_idle=True)
                    await h.sync(sent["task_id"])
                    done = await h.status(sent["task_id"])
                    self.assertEqual(done["state"], "completed")
                    self.assertEqual(done["result"]["text"], "追加后续发结果")

        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    task_id = await self._start_task(h, "篡改证明")
                    rows = [make_user_input(0, "篡改证明"),
                            make_reply(1, "状态正文")]
                    append_main_rows(home, "c1", rows)
                    append_full_rows(home, "c1", rows)
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    self.assertEqual((await h.status(task_id))["state"], "completed")
                    self.assertEqual(
                        (await h.session_status("c1"))["activity"], "clear")
                    # 主记录前缀被改写后展示 unknown；旧证明保留给 send 复核并拒绝写入。
                    main_path, _ = transcript_logs(home, "c1")
                    main_path.write_text(
                        main_path.read_text(encoding="utf-8").replace(
                            "状态正文", "改态正文"),
                        encoding="utf-8")
                    invalid = await h.session_status("c1")
                    self.assertEqual(invalid["activity"], "unknown")
                    self.assertIn("c1", h.app.manager.session_clear_witness)
                    with self.assertRaises(sidecar.SidecarError) as ctx:
                        await h.app.dispatch("send", {
                            "conversation_id": "c1", "prompt": "不应写入",
                        }, h.next_req())
                    self.assertEqual(ctx.exception.code, "activity_unknown")
                    self.assertNotIn("c1", h.app.manager.session_clear_witness)
                    self.assertEqual(h.agentapi_calls(), [])

    # ---------- §3.2 F9 插话组合与读取竞态 ----------
    async def test_f9_interjection_variants_multiple_and_inflight_event(self):
        for mode in ("separate", "multiple"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as td:
                home = Path(td)
                with isolated_env(home), backoff():
                    async with ReplayHarness(home) as h:
                        task_id = await self._start_task(h, "插话组合")
                        append_main_rows(home, "c1", [make_user_input(0, "插话组合")])
                        append_full_rows(home, "c1", [make_user_input(0, "插话组合")])
                        await h.sync(task_id)
                        await h.stop(fully_idle=True)
                        await h.sync(task_id)
                        first_missing = await h.finish_budget(task_id)
                        self.assertEqual((first_missing["state"], first_missing["reason"]),
                                         ("uncertain", "result_incomplete"))
                        H = [make_user_input(1, "人工插话"), make_reply(2, "人工回复")]
                        if mode == "separate":
                            append_main_rows(home, "c1", [H[0]])
                            append_full_rows(home, "c1", [H[0]])
                            await h.sync(task_id)
                            self.assertIn("c1", h.app.manager.slots)
                            append_main_rows(home, "c1", [H[1]])
                            append_full_rows(home, "c1", [H[1]])
                            await h.sync(task_id)
                        else:
                            append_main_rows(home, "c1", H)
                            append_full_rows(home, "c1", H)
                            await h.sync(task_id)
                            second = [make_user_input(3, "第二次插话"),
                                      make_reply(4, "第二次回复")]
                            append_main_rows(home, "c1", second)
                            append_full_rows(home, "c1", second)
                            await h.sync(task_id)
                        state = await h.status(task_id)
                        self.assertEqual((state["state"], state["reason"]),
                                         ("uncertain", "ambiguous_input"))
                        self.assert_no_reply_fields(state)
                        self.assertIn("c1", h.app.manager.slots)
                        self.assertNotEqual(
                            (await h.session_status("c1"))["activity"], "clear")
                        with self.assertRaises(sidecar.SidecarError) as ctx:
                            await h.app.dispatch("send", {
                                "conversation_id": "c1", "prompt": "不应写入",
                            }, h.next_req())
                        self.assertEqual(ctx.exception.code, "activity_unknown")
                        self.assertEqual(h.agentapi_calls(), [])
                        await h.stop(fully_idle=True)
                        await h.sync(task_id)
                        self.assertNotIn("c1", h.app.manager.slots)
                        next_step = 5 if mode == "multiple" else 3
                        sent = await h.app.dispatch("send", {
                            "conversation_id": "c1", "prompt": "新轮",
                        }, h.next_req())
                        self.assertEqual(sent["delivery"], "accepted")
                        rows = [make_user_input(next_step, "新轮"),
                                make_reply(next_step + 1, "新轮成功")]
                        append_main_rows(home, "c1", rows)
                        append_full_rows(home, "c1", rows)
                        await h.stop(fully_idle=True)
                        await h.sync(sent["task_id"])
                        done = await h.status(sent["task_id"])
                        self.assertEqual(done["state"], "completed")
                        self.assertEqual(done["result"]["text"], "新轮成功")
                        old = await h.status(task_id)
                        self.assertEqual((old["state"], old["reason"]),
                                         ("uncertain", "ambiguous_input"))
                        self.assert_no_reply_fields(old)
                        self.assertEqual(h.agentapi_calls(), [
                            ["send-message", "--as-user", "c1", "新轮"]])

        # 读取过程中插入新插话与事件：版本冲突不丢失通知，也不提前释放。
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    task_id = await self._start_task(h, "读取竞态")
                    append_main_rows(home, "c1", [make_user_input(0, "读取竞态")])
                    append_full_rows(home, "c1", [make_user_input(0, "读取竞态")])
                    await h.sync(task_id)
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    await h.finish_budget(task_id)
                    entered = asyncio.Event()
                    release = asyncio.Event()
                    first = [True]
                    original_get = h.app._get_conversation

                    async def gated_get(cid):
                        if first[0]:
                            first[0] = False
                            entered.set()
                            await release.wait()
                        return await original_get(cid)

                    h.app._get_conversation = gated_get
                    h.clock.advance(32)
                    check = asyncio.create_task(h.status(task_id))
                    await asyncio.wait_for(entered.wait(), 2.0)
                    rows = [make_user_input(1, "读取中插话"),
                            make_reply(2, "读取中回复")]
                    append_main_rows(home, "c1", rows)
                    append_full_rows(home, "c1", rows)
                    release.set()
                    await asyncio.wait_for(check, 2.0)
                    await h.sync(task_id)
                    state = await h.status(task_id)
                    self.assertEqual((state["state"], state["reason"]),
                                     ("uncertain", "ambiguous_input"))
                    self.assertIn("c1", h.app.manager.slots)
                    self.assert_no_reply_fields(state)
                    self.assertNotEqual(
                        (await h.session_status("c1"))["activity"], "clear")
                    # 补与末次插话相符的新 Stop 后可释放。
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    self.assertNotIn("c1", h.app.manager.slots)
                    final = await h.status(task_id)
                    self.assertEqual((final["state"], final["reason"]),
                                     ("uncertain", "ambiguous_input"))
                    self.assert_no_reply_fields(final)

        # 仅插话 H 且同周期收到新 Stop：末尾仍是 H，不能据此释放。
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    task_id = await self._start_task(h, "仅插话")
                    append_main_rows(home, "c1", [make_user_input(0, "仅插话")])
                    append_full_rows(home, "c1", [make_user_input(0, "仅插话")])
                    await h.sync(task_id)
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    await h.finish_budget(task_id)
                    human = make_user_input(1, "只有人工插话")
                    append_main_rows(home, "c1", [human])
                    append_full_rows(home, "c1", [human])
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    state = await h.status(task_id)
                    self.assertEqual((state["state"], state["reason"]),
                                     ("uncertain", "ambiguous_input"))
                    self.assert_no_reply_fields(state)
                    self.assertIn("c1", h.app.manager.slots)
                    self.assertNotEqual(
                        (await h.session_status("c1"))["activity"], "clear")
                    with self.assertRaises(sidecar.SidecarError) as ctx:
                        await h.app.dispatch("send", {
                            "conversation_id": "c1", "prompt": "不应写入",
                        }, h.next_req())
                    self.assertEqual(ctx.exception.code, "activity_unknown")
                    self.assertEqual(h.agentapi_calls(), [])

        # 新结束 Stop 与插话/回复同周期读取：Stop 晚于已读记录，可释放会话。
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    task_id = await self._start_task(h, "同周期新Stop")
                    append_main_rows(home, "c1", [make_user_input(0, "同周期新Stop")])
                    append_full_rows(home, "c1", [make_user_input(0, "同周期新Stop")])
                    await h.sync(task_id)
                    rows = [make_user_input(1, "同周期插话"),
                            make_reply(2, "同周期回复")]
                    append_main_rows(home, "c1", rows)
                    append_full_rows(home, "c1", rows)
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    state = await h.status(task_id)
                    self.assertEqual((state["state"], state["reason"]),
                                     ("uncertain", "ambiguous_input"))
                    self.assert_no_reply_fields(state)
                    self.assertNotIn("c1", h.app.manager.slots)
                    self.assertEqual(
                        (await h.session_status("c1"))["activity"], "clear")
                    sent = await h.app.dispatch("send", {
                        "conversation_id": "c1", "prompt": "续发成功",
                    }, h.next_req())
                    self.assertEqual(sent["delivery"], "accepted")
                    next_rows = [make_user_input(3, "续发成功"),
                                 make_reply(4, "续发成功结果")]
                    append_main_rows(home, "c1", next_rows)
                    append_full_rows(home, "c1", next_rows)
                    await h.stop(fully_idle=True)
                    await h.sync(sent["task_id"])
                    done = await h.status(sent["task_id"])
                    self.assertEqual(done["state"], "completed")
                    self.assertEqual(done["result"]["text"], "续发成功结果")
                    self.assertEqual(h.agentapi_calls(), [
                        ["send-message", "--as-user", "c1", "续发成功"]])

    # ---------- §3.4 F7 顺序变化、超限与 F8 清理 ----------
    async def test_f7_notice_resolution_order_and_limit_keeps_old_entries(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    task_id = await self._start_task(h, "逆序通知")
                    prefix = [make_user_input(0, "逆序通知"),
                              make_tool_planner(1),
                              make_background_start("c1", 2),
                              make_background_start("c1", 3)]
                    full4 = make_background_finish(4, "c1", 2)
                    full5 = make_background_finish(5, "c1", 3)
                    main = prefix + [
                        make_truncated_row(full4, 12),
                        make_truncated_row(full5, 12),
                        make_reply(6, "逆序补齐结果"),
                    ]
                    append_main_rows(home, "c1", prefix)
                    append_full_rows(home, "c1", prefix)
                    await h.sync(task_id)
                    append_main_rows(home, "c1", main[4:])
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    # 先补较晚通知，再补较早通知；max(last_notice_step) 不回退。
                    append_full_rows(home, "c1", [full5])
                    await h.sync(task_id)
                    partial = await h.status(task_id)
                    self.assertEqual(partial["pending_background"], 1)
                    self.assert_no_reply_fields(partial)
                    append_full_rows(home, "c1", [full4,
                                                  make_reply(6, "逆序补齐结果")])
                    await h.sync(task_id)
                    done = await h.status(task_id)
                    self.assertEqual(done["state"], "completed")
                    self.assertEqual(done["reply_step"], 6)
                    self.assertEqual(done["result"]["text"], "逆序补齐结果")
                    completed = [c for c in h.commits
                                 if c["task_id"] == task_id
                                 and c.get("state") == "completed"]
                    self.assertEqual(len(completed), 1)
                    self.assertEqual(completed[0].get("last_notice_step"), 5)
                    self.assertNotIn("c1", h.app.manager.slots)

        # 未决通知集合超限时保留旧项并显式报 resource_limit。
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), backoff():
                async with ReplayHarness(home) as h:
                    task_id = await self._start_task(h, "通知上限")
                    rows = [make_user_input(0, "通知上限")]
                    for step in range(1, 70):
                        rows.append(make_background_start("c1", step))
                    # 让每个后台都有截断完成通知，全文暂缺。
                    for index, step in enumerate(range(1, 70), start=70):
                        full_notice = make_background_finish(index, "c1", step)
                        rows.append(make_truncated_row(full_notice, 12))
                    rows.append(make_reply(139, "超限后的结尾"))
                    append_main_rows(home, "c1", rows)
                    append_full_rows(home, "c1", [make_user_input(0, "通知上限")])
                    await h.sync(task_id)
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    limited = await h.status(task_id)
                    self.assertEqual((limited["state"], limited["reason"]),
                                     ("uncertain", "resource_limit"),
                                     f"通知集合超限应显式报告: {limited}")
                    self.assert_no_reply_fields(limited)
                    self.assertEqual(limited["pending_background"], 69)
                    self.assertIn("c1", h.app.manager.slots)
                    # 保留的是较早的未决项：补齐最旧通知可释放对应后台。
                    append_full_rows(home, "c1", [make_background_finish(70, "c1", 1)])
                    await h.sync(task_id)
                    retained = await h.status(task_id)
                    self.assertEqual((retained["state"], retained["reason"]),
                                     ("uncertain", "resource_limit"))
                    self.assertEqual(retained["pending_background"], 68)
                    self.assert_no_reply_fields(retained)
                    self.assertIn("c1", h.app.manager.slots)

    async def test_f8_orphan_waiter_cleanup_on_shutdown(self):
        manager = tasks.TaskManager("a" * 32, inboxes={})
        request_id = "1" * 32
        task_id = "a" * 32 + "." + request_id
        record = manager.create_task(task_id, "start", request_id,
                                     "p1", "w1", None, "未绑定")
        attached = asyncio.Event()
        original_attach = manager.attach_waiter

        def attach(rec, event):
            handle = original_attach(rec, event)
            attached.set()
            return handle

        manager.attach_waiter = attach
        waiter = asyncio.create_task(
            tasks.wait_task(manager, task_id, 30))
        await asyncio.wait_for(attached.wait(), 2.0)
        self.assertIn(task_id, manager._orphan_waiters)
        manager.shutdown()
        with self.assertRaises(tasks.TaskError) as ctx:
            await asyncio.wait_for(waiter, 2.0)
        self.assertEqual(ctx.exception.code, "unavailable")
        self.assertEqual(manager._orphan_waiters, {})
        with self.assertRaises(tasks.TaskError):
            await tasks.wait_task(manager, task_id, 0)

    # ---------- §3.5 F10 快照契约矩阵 ----------
    async def test_f10_noncompleted_snapshot_contract_matrix(self):
        cases = ("accepted", "canceled", "failed", "sensitive", "resource_limit")
        for case in cases:
            with self.subTest(case=case), tempfile.TemporaryDirectory() as td:
                home = Path(td)
                extra_env = ({"ANTIGRAVITY_CSRF_TOKEN": "token-f10-matrix"}
                             if case == "sensitive" else None)
                limits = tasks.Limits(max_result_bytes=5) if case == "resource_limit" else None
                with isolated_env(home, extra_env), backoff():
                    async with ReplayHarness(
                        home, initial_rows=simple_history("c1"), limits=limits,
                    ) as h:
                        send_calls = []
                        if case == "failed":
                            async def rejected(cid, prompt, *, model=None):
                                send_calls.append((cid, prompt))
                                return conversations.WriteReceipt(
                                    "rejected", cid, "model_rejected", True)
                            h.app._send_message = rejected
                        request_id = h.next_req()
                        sent = await h.app.dispatch("send", {
                            "conversation_id": "c1", "prompt": f"快照-{case}",
                        }, request_id)
                        task_id = sent["task_id"]
                        if case == "failed":
                            self.assertEqual((sent["state"], sent["reason"]),
                                             ("failed", "model_rejected"))
                        else:
                            self.assertEqual(sent["delivery"], "accepted")
                        if case == "accepted":
                            await h.stop(fully_idle=False)
                            await h.sync(task_id)
                            current = await h.status(task_id)
                            self.assertEqual((current["state"], current["reason"]),
                                             ("accepted", None))
                        elif case == "canceled":
                            rows = [make_user_input(2, f"快照-{case}"),
                                    make_canceled_tool(3)]
                            append_main_rows(home, "c1", rows)
                            append_full_rows(home, "c1", rows)
                            await h.sync(task_id)
                            canceled = await h.finish_budget(task_id)
                            self.assertEqual((canceled["state"], canceled["reason"]),
                                             ("canceled", "canceled_step"))
                        elif case == "sensitive":
                            rows = [make_user_input(2, f"快照-{case}"),
                                    make_reply(3, "结果是 token-f10-matrix")]
                            append_main_rows(home, "c1", rows)
                            append_full_rows(home, "c1", rows)
                            await h.stop(fully_idle=True)
                            await h.sync(task_id)
                            sensitive = await h.finish_budget(task_id)
                            self.assertEqual((sensitive["state"], sensitive["reason"]),
                                             ("uncertain", "sensitive_result"))
                            self.assert_no_reply_fields(sensitive)
                        elif case == "resource_limit":
                            rows = [make_user_input(2, f"快照-{case}"),
                                    make_reply(3, "超过五个字节的正文")]
                            append_main_rows(home, "c1", rows)
                            append_full_rows(home, "c1", rows)
                            await h.stop(fully_idle=True)
                            await h.sync(task_id)
                            limited = await h.finish_budget(task_id)
                            self.assertEqual((limited["state"], limited["reason"]),
                                             ("uncertain", "resource_limit"))
                            self.assert_no_reply_fields(limited)
                        status = await h.status(task_id)
                        waited = await h.wait_now(task_id)
                        for snapshot in (sent, status, waited):
                            self.assert_no_reply_fields(snapshot)
                        reconnect = await h.app.dispatch("send", {
                            "conversation_id": "c1", "prompt": f"快照-{case}",
                        }, request_id)
                        self.assert_no_reply_fields(reconnect)
                        if case == "failed":
                            self.assertEqual((reconnect["state"], reconnect["reason"]),
                                             ("failed", "model_rejected"))
                        if case == "failed":
                            self.assertEqual(send_calls, [("c1", f"快照-{case}")])
                        else:
                            self.assertEqual(h.agentapi_calls(), [
                                ["send-message", "--as-user", "c1", f"快照-{case}"]])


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
