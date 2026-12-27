import asyncio
import json
import secrets
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from helpers import (BIN, MockUpstream, isolated_env, make_env,
                     read_recorded_args, run_cli, run_hook, simple_history,
                     single_json, start_sidecar, stop_process,
                     wait_sidecar_ready, write_agentapi_script,
                     write_project_config, write_transcript)

import conversations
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


def append_rows(home, cid, rows):
    logs = home / ".gemini" / "antigravity" / "brain" / cid / ".system_generated" / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    for name in ("transcript.jsonl", "transcript_full.jsonl"):
        with open(logs / name, "a", encoding="utf-8") as stream:
            for row in rows:
                stream.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")


class RecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def wait_for(self, app, task_id, predicate, timeout=3.0):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            last = await app.dispatch("status", {"task_id": task_id}, req(999))
            if predicate(last):
                return last
            await asyncio.sleep(0.01)
        self.fail(f"状态未达到预期: {last}")

    async def stop(self, app, cid="c1", reason="NO_TOOL_CALL"):
        inbox = app.inboxes[cid]
        while time.monotonic_ns() <= inbox.started_ns:
            await asyncio.sleep(0.001)
        await asyncio.sleep(0.002)
        self.assertTrue(app.receive_stop(Stop(
            cid, "", True, reason, time.monotonic_ns(), secrets.token_hex(16))))

    async def test_active_target_outage_marks_stale_and_pauses_new_writes(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_project_config(home, "p1.json", cfg())
            write_transcript(home, "c1", simple_history("c1"))
            fail = [False]
            get_calls = []
            create_calls = []

            async def fake_get(cid):
                get_calls.append(cid)
                if fail[0]:
                    raise conversations.ConversationError(
                        "upstream_unavailable", conversations.UPSTREAM_MESSAGE)
                return conversations.Conversation(cid, "p1", "w1", "RUN_STATE_IDLE", ())

            async def fake_send(cid, prompt, *, model):
                return conversations.WriteReceipt("accepted", cid, None, True)

            async def fake_create(project_id, prompt, *, environment_id, title, model):
                create_calls.append(prompt)
                return conversations.WriteReceipt(
                    "created", "new1", None, True,
                    conversations.Conversation("new1", "p1", "w1", "RUN_STATE_IDLE", ()))

            with mock.patch.object(observation, "BACKOFF", (0.01,) * 5):
                with isolated_env(home):
                    app = sidecar.Sidecar(
                        instance_id="a" * 32, get_conversation=fake_get,
                        send_message=fake_send, create_conversation=fake_create)
                    sent = await app.dispatch("send", {
                        "conversation_id": "c1", "prompt": "目标失联"}, req(1))
                    self.assertEqual(sent["delivery"], "accepted")
                    fail[0] = True
                    app.manager.request_recheck(sent["task_id"])
                    stale = await self.wait_for(
                        app, sent["task_id"],
                        lambda d: d.get("stale") is True)
                    self.assertNotIn("result", stale)
                    self.assertEqual(stale["state"], "accepted")
                    self.assertIn("c1", app.manager.slots)

                    # 已知活动目标失联期间拒绝新写入，不产生 Create。
                    with self.assertRaises(sidecar.SidecarError) as ctx:
                        await app.dispatch("start", {
                            "project_id": "p1", "environment_id": "w1",
                            "prompt": "暂停写入"}, req(2))
                    self.assertEqual(ctx.exception.code, "upstream_unavailable")
                    self.assertEqual(create_calls, [])

                    fail[0] = False
                    app.manager.request_recheck(sent["task_id"])
                    recovered = await self.wait_for(
                        app, sent["task_id"], lambda d: d.get("stale") is False)
                    self.assertNotIn("result", recovered)
                    append_rows(home, "c1", [
                        input_row(2, "目标失联"), reply_row(3, "恢复后的结果")])
                    await self.stop(app, "c1")
                    waited = await app.dispatch("wait", {
                        "task_id": sent["task_id"], "timeout_seconds": 2}, req(3))
                    self.assertEqual(waited["state"], "completed")
                    self.assertEqual(waited["result"]["text"], "恢复后的结果")
                    self.assertTrue(get_calls)
                    self.assertTrue(all(cid == "c1" for cid in get_calls))
                    self.assertEqual(create_calls, [])

    async def test_created_without_metadata_then_get_503_recovers_only_same_target(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_project_config(home, "p1.json", cfg())
            fail = [True]
            get_calls = []
            create_calls = []

            async def fake_create(project_id, prompt, *, environment_id, title, model):
                create_calls.append(prompt)
                return conversations.WriteReceipt("created", "c7", "target_unverified", False)

            async def fake_get(cid):
                get_calls.append(cid)
                if fail[0]:
                    raise conversations.ConversationError(
                        "upstream_unavailable", conversations.UPSTREAM_MESSAGE)
                return conversations.Conversation(cid, "p1", "w1", "RUN_STATE_IDLE", ())

            with mock.patch.object(observation, "BACKOFF", (0.01,) * 5):
                with isolated_env(home):
                    app = sidecar.Sidecar(
                        instance_id="a" * 32, create_conversation=fake_create,
                        get_conversation=fake_get)
                    created = await app.dispatch("start", {
                        "project_id": "p1", "environment_id": "w1",
                        "prompt": "创建后核实失败"}, req(1))
                    self.assertEqual(created["delivery"], "created_only")
                    self.assertEqual(created["state"], "uncertain")
                    self.assertEqual(created["conversation_id"], "c7")
                    self.assertTrue(created["stale"])
                    self.assertNotIn("result", created)
                    self.assertIn("c7", app.manager.slots)
                    self.assertIn("c7", app.inboxes)
                    self.assertIsNotNone(app.manager.slots["c7"].observe)

                    append_rows(home, "c7", [
                        input_row(0, "创建后核实失败"), reply_row(1, "不应在失联时交付")])
                    await self.stop(app, "c7")
                    await asyncio.sleep(0.08)
                    frozen = await app.dispatch("status", {
                        "task_id": created["task_id"]}, req(2))
                    self.assertTrue(frozen["stale"])
                    self.assertNotEqual(frozen["state"], "completed")
                    self.assertNotIn("result", frozen)
                    self.assertIn("c7", app.manager.slots)

                    fail[0] = False
                    app.manager.request_recheck(created["task_id"])
                    await self.wait_for(
                        app, created["task_id"],
                        lambda d: d["state"] == "completed" and d["stale"] is False)
                    waited = await app.dispatch("wait", {
                        "task_id": created["task_id"], "timeout_seconds": 3}, req(3))
                    self.assertEqual(waited["wait_outcome"], "finished")
                    self.assertEqual(waited["state"], "completed")
                    self.assertEqual(waited["delivery"], "accepted")
                    self.assertEqual(waited["result"]["text"], "不应在失联时交付")
                    self.assertNotIn("c7", app.manager.slots)
                    self.assertEqual(len(create_calls), 1)
                    self.assertTrue(get_calls)
                    self.assertTrue(all(cid == "c7" for cid in get_calls))

    async def test_created_recovery_mismatch_or_history_change_blocks_delivery(self):
        for variant in ("mismatch", "history"):
            with self.subTest(variant=variant), tempfile.TemporaryDirectory() as td:
                home = Path(td)
                write_project_config(home, "p1.json", cfg())
                fail = [True]
                create_calls = []

                async def fake_create(project_id, prompt, *, environment_id, title, model):
                    create_calls.append(prompt)
                    return conversations.WriteReceipt("created", "c8", "target_unverified", False)

                async def fake_get(cid):
                    if fail[0]:
                        raise conversations.ConversationError(
                            "upstream_unavailable", conversations.UPSTREAM_MESSAGE)
                    project = "p2" if variant == "mismatch" else "p1"
                    return conversations.Conversation(cid, project, "w1", "RUN_STATE_IDLE", ())

                with mock.patch.object(observation, "BACKOFF", (0.01,) * 5):
                    with isolated_env(home):
                        app = sidecar.Sidecar(
                            instance_id="a" * 32, create_conversation=fake_create,
                            get_conversation=fake_get)
                        created = await app.dispatch("start", {
                            "project_id": "p1", "environment_id": "w1",
                            "prompt": "冲突恢复"}, req(1))
                        self.assertEqual(created["delivery"], "created_only")
                        write_transcript(home, "c8", [
                            input_row(0, "冲突恢复"), reply_row(1, "不应交付")])
                        await self.stop(app, "c8")
                        await self.wait_for(
                            app, created["task_id"],
                            lambda d: d.get("input_step") == 0)
                        if variant == "history":
                            # 失联期间记录被替换（历史不连续）。
                            write_transcript(home, "c8", [
                                input_row(0, "冲突恢复"), reply_row(1, "替换后的正文")])
                        fail[0] = False
                        app.manager.request_recheck(created["task_id"])
                        if variant == "mismatch":
                            status = await self.wait_for(
                                app, created["task_id"],
                                lambda d: d["state"] == "uncertain"
                                and d["reason"] == "target_mismatch")
                        else:
                            status = await self.wait_for(
                                app, created["task_id"],
                                lambda d: d["state"] == "uncertain"
                                and d["reason"] == "history_changed")
                        self.assertNotIn("result", status)
                        self.assertEqual(len(create_calls), 1)
                        self.assertIn("c8", app.manager.slots)


class RecoveryProcessTests(unittest.TestCase):
    def test_old_result_readable_after_server_down_and_restart_rejects_old_id(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_project_config(home, "p1.json", cfg())
            write_transcript(home, "c1", simple_history("c1"))
            recorded = home / "agentapi.json"
            write_agentapi_script(home, recorded, mode="wrapper")

            def responder(method, path, headers, body):
                if path.endswith("/GetConversation"):
                    cid = json.loads(body)["conversationId"]
                    return 200, {}, json.dumps({"conversation": {
                        "id": cid,
                        "metadata": {"projectId": "p1", "environmentId": "w1"},
                        "annotations": {"title": "恢复测试"},
                        "state": {"runState": "RUN_STATE_IDLE"},
                    }}).encode()
                return 404, {}, b"{}"

            upstream = MockUpstream(responder).start()
            proc = start_sidecar(home, {
                "ANTIGRAVITY_LS_ADDRESS": upstream.address,
                "ANTIGRAVITY_CSRF_TOKEN": "token-recovery",
            })
            try:
                wait_sidecar_ready(home, proc)
                sent = run_cli(home, [
                    "send", "--session", "c1", "--expect-project", "p1",
                    "--stdin", "--json"], stdin="持久结果".encode())
                self.assertEqual(sent.returncode, 0, sent.stderr)
                task = single_json(sent.stdout)["data"]
                append_rows(home, "c1", [
                    input_row(2, "持久结果"), reply_row(3, "上游断开仍可读")])
                hook = run_hook(home, json.dumps({
                    "hookEventName": "Stop", "conversationId": "c1",
                    "rootConversationId": "", "fullyIdle": True,
                    "terminationReason": "NO_TOOL_CALL",
                }).encode())
                self.assertEqual(hook.returncode, 0)
                waited = run_cli(home, ["wait", task["task_id"], "--timeout", "4", "--json"])
                self.assertEqual(waited.returncode, 0, waited.stderr)
                done = single_json(waited.stdout)["data"]
                self.assertEqual(done["state"], "completed")
                self.assertEqual(done["result"]["text"], "上游断开仍可读")

                upstream.stop()
                old = run_cli(home, ["status", task["task_id"], "--json"])
                self.assertEqual(old.returncode, 0, old.stderr)
                old_data = single_json(old.stdout)["data"]
                self.assertEqual(old_data["state"], "completed")
                self.assertEqual(old_data["result"]["text"], "上游断开仍可读")
                old_wait = run_cli(home, ["wait", task["task_id"], "--timeout", "0", "--json"])
                self.assertEqual(old_wait.returncode, 0, old_wait.stderr)
                self.assertEqual(single_json(old_wait.stdout)["data"]["wait_outcome"], "finished")
                rc, _, err = stop_process(proc)
                self.assertEqual(rc, 0)
                self.assertNotIn(b"token-recovery", err)
            finally:
                try:
                    upstream.stop()
                except Exception:
                    pass
                if proc.poll() is None:
                    stop_process(proc)

            # 重启后的新实例拒绝旧任务 ID，退出 3，不能用语会话代替旧结果。
            upstream2 = MockUpstream(responder).start()
            proc2 = start_sidecar(home, {
                "ANTIGRAVITY_LS_ADDRESS": upstream2.address,
                "ANTIGRAVITY_CSRF_TOKEN": "token-recovery",
            })
            try:
                wait_sidecar_ready(home, proc2)
                rejected = run_cli(home, ["wait", task["task_id"], "--timeout", "0", "--json"])
                self.assertEqual(rejected.returncode, 3, rejected.stderr)
                self.assertEqual(single_json(rejected.stdout)["error"]["code"],
                                 "task_unavailable")
                status = run_cli(home, ["status", task["task_id"], "--json"])
                self.assertEqual(status.returncode, 3, status.stderr)
                self.assertEqual(single_json(status.stdout)["error"]["code"],
                                 "task_unavailable")
            finally:
                rc, _, err = stop_process(proc2)
                upstream2.stop()
                self.assertEqual(rc, 0)

    def test_wait_cli_eof_and_sigterm_cleanup(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_project_config(home, "p1.json", cfg())
            write_transcript(home, "c1", simple_history("c1"))
            write_transcript(home, "c2", simple_history("c2"))
            recorded = home / "agentapi.json"
            write_agentapi_script(home, recorded, mode="wrapper")

            def responder(method, path, headers, body):
                if path.endswith("/GetConversation"):
                    cid = json.loads(body)["conversationId"]
                    return 200, {}, json.dumps({"conversation": {
                        "id": cid,
                        "metadata": {"projectId": "p1", "environmentId": "w1"},
                        "annotations": {"title": "等待测试"},
                        "state": {"runState": "RUN_STATE_IDLE"},
                    }}).encode()
                return 404, {}, b"{}"

            upstream = MockUpstream(responder).start()
            proc = start_sidecar(home, {
                "ANTIGRAVITY_LS_ADDRESS": upstream.address,
                "ANTIGRAVITY_CSRF_TOKEN": "token-wait",
            })
            try:
                wait_sidecar_ready(home, proc)
                sent = run_cli(home, [
                    "send", "--session", "c1", "--expect-project", "p1",
                    "--stdin", "--json"], stdin="等待断线".encode())
                self.assertEqual(sent.returncode, 0, sent.stderr)
                task_id = single_json(sent.stdout)["data"]["task_id"]
                waiter = subprocess.Popen(
                    [str(BIN), "wait", task_id, "--timeout", "30", "--json"],
                    cwd=str(home), env=make_env(home),
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                time.sleep(0.35)
                waiter.kill()
                waiter.communicate(timeout=3)
                # Sidecar 与观察器继续存活，随后完成的同一任务仍可等待。
                append_rows(home, "c1", [
                    input_row(2, "等待断线"), reply_row(3, "断线后仍完成")])
                hook = run_hook(home, json.dumps({
                    "hookEventName": "Stop", "conversationId": "c1",
                    "rootConversationId": "", "fullyIdle": True,
                    "terminationReason": "NO_TOOL_CALL",
                }).encode())
                self.assertEqual(hook.returncode, 0)
                waited = run_cli(home, ["wait", task_id, "--timeout", "4", "--json"])
                self.assertEqual(waited.returncode, 0, waited.stderr)
                done = single_json(waited.stdout)["data"]
                self.assertEqual(done["state"], "completed")
                self.assertEqual(done["result"]["text"], "断线后仍完成")

                # 另一任务进入长等待后收到 SIGTERM：CLI 尽快退出 4，Sidecar 正常收尾。
                sent2 = run_cli(home, [
                    "send", "--session", "c2", "--expect-project", "p1",
                    "--stdin", "--json"], stdin="终止等待".encode())
                self.assertEqual(sent2.returncode, 0, sent2.stderr)
                task2 = single_json(sent2.stdout)["data"]["task_id"]
                waiter2 = subprocess.Popen(
                    [str(BIN), "wait", task2, "--timeout", "30", "--json"],
                    cwd=str(home), env=make_env(home),
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                time.sleep(0.35)
                rc, _, err = stop_process(proc, sig=15)
                self.assertEqual(rc, 0)
                out2, err2 = waiter2.communicate(timeout=4)
                self.assertEqual(waiter2.returncode, 4, err2)
                payload = single_json(out2)
                self.assertFalse(payload["ok"])
                self.assertIn(payload["error"]["code"], ("unavailable", "transport_error"))
                self.assertNotIn(b"token-wait", err)
            finally:
                upstream.stop()
                if proc.poll() is None:
                    stop_process(proc)


if __name__ == "__main__":
    unittest.main()
