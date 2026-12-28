import asyncio
import json
import secrets
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

from helpers import (MockControlServer, isolated_env, run_cli, simple_history,
                     single_json, write_project_config, write_transcript)

import conversations
import ipc
import observer
import sidecar
import tasks
import transcript
from hook import Stop
from observer import StopInbox
from transcript import Baseline, RefreshResult, TranscriptCursor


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


class LimitTests(unittest.IsolatedAsyncioTestCase):
    async def wait_for(self, app, task_id, predicate, timeout=3.0):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            last = await app.dispatch("status", {"task_id": task_id}, req(990))
            if predicate(last):
                return last
            await asyncio.sleep(0.01)
        self.fail(f"状态未达到预期: {last}")

    async def stop(self, app, cid, reason="NO_TOOL_CALL"):
        inbox = app.inboxes[cid]
        while time.monotonic_ns() <= inbox.started_ns:
            await asyncio.sleep(0.001)
        await asyncio.sleep(0.002)
        self.assertTrue(app.receive_stop(Stop(
            cid, "", True, reason, time.monotonic_ns(), secrets.token_hex(16))))

    async def test_control_connection_limit(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            sock_path = home / "control.sock"
            app = sidecar.Sidecar(instance_id="a" * 32)
            async def handler(reader, writer):
                await app.handle_control(reader, writer)
            server = await asyncio.start_unix_server(handler, path=str(sock_path))
            clients = []
            try:
                for _ in range(64):
                    reader, writer = await asyncio.wait_for(
                        asyncio.open_unix_connection(str(sock_path)), 1.0)
                    handshake = await asyncio.wait_for(
                        ipc.read_frame(reader, ipc.CONTROL_LIMIT), 1.0)
                    self.assertEqual(handshake["version"], 1)
                    clients.append((reader, writer))
                self.assertEqual(app._active_controls, 64)

                r65, w65 = await asyncio.open_unix_connection(str(sock_path))
                try:
                    data = await asyncio.wait_for(r65.read(64), 1.0)
                    self.assertEqual(data, b"")
                finally:
                    w65.close()
                    await w65.wait_closed()

                # 释放一个连接后，新连接可重新握手；其他连接不受影响。
                r_old, w_old = clients.pop()
                w_old.close()
                await w_old.wait_closed()
                deadline = time.monotonic() + 2
                while app._active_controls >= 64 and time.monotonic() < deadline:
                    await asyncio.sleep(0.01)
                r_new, w_new = await asyncio.open_unix_connection(str(sock_path))
                try:
                    handshake = await asyncio.wait_for(
                        ipc.read_frame(r_new, ipc.CONTROL_LIMIT), 1.0)
                    self.assertEqual(handshake["version"], 1)
                finally:
                    w_new.close()
                    await w_new.wait_closed()
            finally:
                for _, writer in clients:
                    writer.close()
                for _, writer in clients:
                    await writer.wait_closed()
                server.close()
                await server.wait_closed()
                await asyncio.sleep(0.05)

    async def test_file_read_concurrency_and_other_session_responsive(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_project_config(home, "p1.json", cfg())
            gate = threading.Event()
            lock = threading.Lock()
            active = [0]
            maximum = [0]

            class SlowReader:
                def __init__(self, cid):
                    self.cid = cid
                def baseline(self, clear_witness=None):
                    return Baseline.empty(self.cid)
                def verify_unchanged(self, value):
                    return None
                def refresh(self, cursor=None):
                    with lock:
                        active[0] += 1
                        maximum[0] = max(maximum[0], active[0])
                    try:
                        gate.wait(timeout=3.0)
                    finally:
                        with lock:
                            active[0] -= 1
                    current = cursor if isinstance(cursor, TranscriptCursor) else TranscriptCursor(self.cid)
                    return RefreshResult([], True, current, False)
                def capture_full_index(self):
                    return (None, [], set())
                def restore_full_index(self, snapshot):
                    return None
                def reset_full_witnesses(self):
                    return None
                def full_witnesses(self):
                    return ()
                def verify_full_witness(self, witness):
                    return True
                def verify_full_prefixes(self, witnesses, trusted=None):
                    return True
                def verify_cursor(self, cursor):
                    return isinstance(cursor, TranscriptCursor) and cursor.file_name is None

            async def fake_get(cid):
                return conversations.Conversation(cid, "p1", "w1", "RUN_STATE_IDLE", ())

            async def fake_send(cid, prompt, *, model):
                return conversations.WriteReceipt("accepted", cid, None, True)

            with mock.patch.object(observer, "BACKOFF", (0.01,) * 5):
                with isolated_env(home):
                    app = sidecar.Sidecar(
                        instance_id="a" * 32, get_conversation=fake_get,
                        send_message=fake_send,
                        transcript_reader=lambda cid: SlowReader(cid))
                    try:
                        for index in range(1, 7):
                            cid = f"c{index}"
                            sent = await app.dispatch("send", {
                                "conversation_id": cid, "prompt": "read"}, req(index))
                            self.assertEqual(sent["state"], "accepted")
                        deadline = time.monotonic() + 2
                        while active[0] < 4 and time.monotonic() < deadline:
                            await asyncio.sleep(0.01)
                        self.assertEqual(active[0], 4)
                        self.assertLessEqual(maximum[0], 4)
                        # 大文件读取被限流时，其他会话的只读请求仍及时响应。
                        other = await asyncio.wait_for(app.dispatch(
                            "status", {"conversation_id": "other"}, req(50)), 1.0)
                        self.assertEqual(other["conversation_id"], "other")
                    finally:
                        gate.set()
                        for slot in list(app.manager.slots.values()):
                            if slot.observe is not None:
                                slot.observe.cancel()
                        await asyncio.sleep(0.05)
                        app.shutdown()
            self.assertLessEqual(maximum[0], 4)

    async def test_result_budget_reservation_release_and_prewrite_limit(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_project_config(home, "p1.json", cfg())
            write_transcript(home, "c1", simple_history("c1"))
            write_transcript(home, "c2", simple_history("c2"))
            send_calls = []
            create_calls = []

            async def fake_get(cid):
                return conversations.Conversation(cid, "p1", "w1", "RUN_STATE_IDLE", ())

            async def fake_send(cid, prompt, *, model):
                send_calls.append(cid)
                return conversations.WriteReceipt("accepted", cid, None, True)

            async def fake_create(project_id, prompt, *, environment_id, title, model):
                create_calls.append(prompt)
                return conversations.WriteReceipt(
                    "created", "new1", None, True,
                    conversations.Conversation("new1", "p1", "w1", "RUN_STATE_IDLE", ()))

            limits = tasks.Limits(max_result_bytes=6, max_total_result_bytes=11)
            with mock.patch.object(observer, "BACKOFF", (0.01,) * 5):
                with isolated_env(home):
                    app = sidecar.Sidecar(
                        instance_id="a" * 32, get_conversation=fake_get,
                        send_message=fake_send, create_conversation=fake_create,
                        limits=limits)
                    try:
                        first = await app.dispatch("send", {
                            "conversation_id": "c1", "prompt": "轮一"}, req(1))
                        self.assertEqual(first["delivery"], "accepted")
                        self.assertEqual(app.manager.reserved_result_bytes(), 6)
                        # 第二个写入前容量不足：不调用发送也不创建任务。
                        with self.assertRaises(sidecar.SidecarError) as ctx:
                            await app.dispatch("send", {
                                "conversation_id": "c2", "prompt": "轮二"}, req(2))
                        self.assertEqual(ctx.exception.code, "resource_limit")
                        self.assertEqual(send_calls, ["c1"])
                        with self.assertRaises(sidecar.SidecarError) as sctx:
                            await app.dispatch("start", {
                                "project_id": "p1", "environment_id": "w1",
                                "prompt": "新"}, req(3))
                        self.assertEqual(sctx.exception.code, "resource_limit")
                        self.assertEqual(create_calls, [])

                        append_rows(home, "c1", [
                            input_row(2, "轮一"), reply_row(3, "12345")])
                        await self.stop(app, "c1")
                        done = await self.wait_for(
                            app, first["task_id"], lambda d: d["state"] == "completed")
                        self.assertEqual(done["result"]["text"], "12345")
                        self.assertEqual(app.manager.result_bytes_used, 5)
                        self.assertEqual(app.manager.reserved_result_bytes(), 0)

                        second = await app.dispatch("send", {
                            "conversation_id": "c2", "prompt": "轮二"}, req(4))
                        self.assertEqual(second["delivery"], "accepted")
                        self.assertEqual(send_calls, ["c1", "c2"])
                        self.assertEqual(app.manager.reserved_result_bytes(), 6)
                        append_rows(home, "c2", [
                            input_row(2, "轮二"), reply_row(3, "67890")])
                        await self.stop(app, "c2")
                        done2 = await self.wait_for(
                            app, second["task_id"], lambda d: d["state"] == "completed")
                        self.assertEqual(done2["result"]["text"], "67890")
                        self.assertEqual(app.manager.result_bytes_used, 10)
                        self.assertEqual(app.manager.reserved_result_bytes(), 0)

                        with self.assertRaises(sidecar.SidecarError) as nctx:
                            await app.dispatch("send", {
                                "conversation_id": "c1", "prompt": "轮三"}, req(5))
                        self.assertEqual(nctx.exception.code, "resource_limit")
                        self.assertEqual(send_calls, ["c1", "c2"])
                    finally:
                        app.shutdown()

    async def test_oversized_result_releases_reservation_without_partial_text(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_project_config(home, "p1.json", cfg())
            write_transcript(home, "c5", simple_history("c5"))
            write_transcript(home, "c6", simple_history("c6"))

            async def fake_get(cid):
                return conversations.Conversation(cid, "p1", "w1", "RUN_STATE_IDLE", ())

            async def fake_send(cid, prompt, *, model):
                return conversations.WriteReceipt("accepted", cid, None, True)

            limits = tasks.Limits(max_result_bytes=5, max_total_result_bytes=10)
            with mock.patch.object(observer, "BACKOFF", (0.01,) * 5):
                with isolated_env(home):
                    app = sidecar.Sidecar(
                        instance_id="a" * 32, get_conversation=fake_get,
                        send_message=fake_send, limits=limits)
                    try:
                        sent = await app.dispatch("send", {
                            "conversation_id": "c5", "prompt": "超限"}, req(1))
                        append_rows(home, "c5", [
                            input_row(2, "超限"), reply_row(3, "123456")])
                        await self.stop(app, "c5")
                        limited = await self.wait_for(
                            app, sent["task_id"],
                            lambda d: d["reason"] == "resource_limit")
                        self.assertEqual(limited["state"], "uncertain")
                        self.assertNotIn("result", limited)
                        self.assertEqual(app.manager.reserved_result_bytes(), 0)
                        self.assertEqual(app.manager.result_bytes_used, 0)
                        # 失败释放预留后，其他空闲会话可正常写入。
                        second = await app.dispatch("send", {
                            "conversation_id": "c6", "prompt": "正常"}, req(2))
                        self.assertEqual(second["delivery"], "accepted")
                    finally:
                        app.shutdown()


class EscapeAndPrivacyTests(unittest.IsolatedAsyncioTestCase):
    def test_prompt_64kib_and_result_16384_worst_escape_fit_control_frame(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            prompt = b"\x01" * (64 * 1024)
            with MockControlServer(home, responder=lambda request: {
                "version": 1, "ok": False,
                "error": {"code": "not_implemented", "message": "当前阶段尚未实现该操作。"},
            }) as server:
                result = run_cli(
                    home, ["start", "--project", "p1", "--stdin", "--json"],
                    stdin=prompt)
                self.assertEqual(result.returncode, 3, result.stderr)
                request = server.requests[-1]
                self.assertEqual(request["args"]["prompt"], "\x01" * (64 * 1024))

        manager = tasks.TaskManager("a" * 32, inboxes={})
        record = manager.create_task(
            "a" * 32 + "." + req(1), "send", req(1), "p1", None, None, "x")
        record.state = "completed"
        record.reason = "NO_TOOL_CALL"
        record.result_text = "\x01" * 16384
        data = tasks.snapshot(record, offset=0, limit=16384)
        frame = ipc.encode_frame({"version": 1, "ok": True, "data": data},
                                 ipc.CONTROL_LIMIT)
        self.assertLess(len(frame), ipc.CONTROL_LIMIT)
        parsed = ipc.parse_json_object(frame[:-1])
        self.assertEqual(parsed["data"]["result"]["text"], "\x01" * 16384)

    async def test_credentials_blocked_in_titles_summaries_models_and_reply(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_project_config(home, "p1.json", {
                "id": "p1", "name": "项目",
                "environments": {"environments": [{"id": "w1", "name": "w1"}]}})
            token = "fake-secret-token-xyz"
            async def fake_list(project_id, page_size, page_token=None):
                return conversations.ConversationPage([{
                    "conversation_id": "c1", "project_id": "p1",
                    "environment_id": "w1",
                    "title": f"标题 {token} 尾", "run_state": "RUN_STATE_IDLE",
                }])
            async def fake_get(cid):
                return conversations.Conversation(cid, "p1", "w1", "RUN_STATE_IDLE", ())
            async def fake_send(cid, prompt, *, model):
                return conversations.WriteReceipt("accepted", cid, None, True)

            with mock.patch.object(observer, "BACKOFF", (0.01,) * 5):
                with isolated_env(home, {"ANTIGRAVITY_CSRF_TOKEN": token}):
                    app = sidecar.Sidecar(
                        instance_id="a" * 32, list_conversations=fake_list,
                        get_conversation=fake_get, send_message=fake_send)
                    try:
                        sessions = await app.dispatch(
                            "sessions", {"project_id": "p1"}, req(1))
                        encoded = json.dumps(sessions, ensure_ascii=False)
                        self.assertNotIn(token, encoded)
                        self.assertEqual(sessions["items"][0]["conversation_id"], "c1")
                        self.assertEqual(sessions["items"][0]["title"], "")

                        write_transcript(home, "c2", simple_history("c2"))
                        sent = await app.dispatch("send", {
                            "conversation_id": "c2", "prompt": "工具令牌"}, req(2))
                        append_rows(home, "c2", [
                            input_row(2, "工具令牌"),
                            {"step_index": 3, "source": "MODEL",
                             "type": "PLANNER_RESPONSE", "status": "DONE",
                             "model": f"model-{token}",
                             "tool_calls": [{"name": f"tool-{token}"}],
                             "content": f"工具记录 {token}"},
                            reply_row(4, "干净结果"),
                        ])
                        inbox = app.inboxes["c2"]
                        while time.monotonic_ns() <= inbox.started_ns:
                            await asyncio.sleep(0.001)
                        await asyncio.sleep(0.002)
                        app.receive_stop(Stop(
                            "c2", "", True, "NO_TOOL_CALL",
                            time.monotonic_ns(), secrets.token_hex(16)))
                        deadline = time.monotonic() + 3
                        status = None
                        while time.monotonic() < deadline:
                            status = await app.dispatch(
                                "status", {"task_id": sent["task_id"]}, req(3))
                            if status["state"] == "completed":
                                break
                            await asyncio.sleep(0.01)
                        self.assertIsNotNone(status)
                        self.assertEqual(status["state"], "completed")
                        self.assertEqual(status["result"]["text"], "干净结果")
                        dump = json.dumps(status, ensure_ascii=False)
                        self.assertNotIn(token, dump)
                        self.assertEqual(status["observed_models"], ["gemini-4-neon-high"])
                        self.assertEqual(status["actual_model"], "gemini-4-neon-high")

                        # 完整回复命中凭据：uncertain / sensitive_result，无正文。
                        write_transcript(home, "c3", simple_history("c3"))
                        sensitive = await app.dispatch("send", {
                            "conversation_id": "c3", "prompt": "最终令牌"}, req(4))
                        append_rows(home, "c3", [
                            input_row(2, "最终令牌"),
                            reply_row(3, f"泄露 {token} 内容"),
                        ])
                        inbox3 = app.inboxes["c3"]
                        while time.monotonic_ns() <= inbox3.started_ns:
                            await asyncio.sleep(0.001)
                        await asyncio.sleep(0.002)
                        app.receive_stop(Stop(
                            "c3", "", True, "NO_TOOL_CALL",
                            time.monotonic_ns(), secrets.token_hex(16)))
                        deadline = time.monotonic() + 3
                        final = None
                        while time.monotonic() < deadline:
                            final = await app.dispatch(
                                "status", {"task_id": sensitive["task_id"]}, req(5))
                            if final.get("reason") == "sensitive_result":
                                break
                            await asyncio.sleep(0.01)
                        self.assertEqual(final["state"], "uncertain")
                        self.assertEqual(final["reason"], "sensitive_result")
                        self.assertNotIn("result", final)
                        self.assertNotIn(token, json.dumps(final, ensure_ascii=False))
                    finally:
                        app.shutdown()

    async def test_response_frame_limit_returns_resource_limit_hint(self):
        home_dir = tempfile.TemporaryDirectory()
        self.addCleanup(home_dir.cleanup)
        home = Path(home_dir.name)
        with isolated_env(home):
            app = sidecar.Sidecar(instance_id="a" * 32)
            with mock.patch.object(app, "dispatch", new=mock.AsyncMock(
                    return_value={"items": [{"x": "y" * (ipc.CONTROL_LIMIT)}]})):
                response = await app._respond({
                    "version": 1, "instance_id": "a" * 32,
                    "request_id": req(1), "op": "sessions",
                    "args": {"project_id": "p1"},
                })
            self.assertFalse(response["ok"])
            self.assertEqual(response["error"]["code"], "resource_limit")
            self.assertIn("分页", response["error"]["message"])

    def test_human_output_escapes_dangerous_control_characters(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            response = {
                "version": 1, "ok": True,
                "data": {
                    "items": [{
                        "conversation_id": "c1", "project_id": "p1",
                        "environment_id": None,
                        "title": "\x1b[31mred\x07\u0085尾",
                        "run_state": "RUN_STATE_IDLE",
                    }],
                    "coverage": "complete", "next_cursor": None,
                },
            }
            with MockControlServer(home, responder=lambda request: response):
                result = run_cli(home, ["sessions", "--project", "p1"])
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertNotIn(b"\x1b", result.stdout)
            self.assertNotIn(b"\x07", result.stdout)
            self.assertNotIn(b"\xc2\x85", result.stdout)
            self.assertIn(b"\\x1b", result.stdout)
            self.assertIn(b"\\x07", result.stdout)
            self.assertIn(b"\\x85", result.stdout)


if __name__ == "__main__":
    unittest.main()
