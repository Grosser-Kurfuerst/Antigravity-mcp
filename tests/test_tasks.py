import asyncio
import json
import secrets
import tempfile
import time
import unittest
from pathlib import Path

from helpers import (isolated_env, simple_history, write_project_config,
                     write_transcript)

import conversations
import sidecar
import tasks
from hook import Stop
from observer import StopInbox
from transcript import Baseline


def req(number: int) -> str:
    return f"{number:032x}"


def cfg(pid="p1"):
    return {"id": pid, "name": "项目"}


def append_rows(home: Path, cid: str, rows: list[dict]) -> None:
    logs = home / ".gemini" / "antigravity" / "brain" / cid / ".system_generated" / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    with open(logs / "transcript.jsonl", "a", encoding="utf-8") as stream:
        for row in rows:
            stream.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
    # 将完整记录与主记录保持一致（本测试无截断）。
    with open(logs / "transcript_full.jsonl", "a", encoding="utf-8") as stream:
        for row in rows:
            stream.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")


def input_row(step: int, text: str) -> dict:
    return {
        "step_index": step, "source": "USER_EXPLICIT", "type": "USER_INPUT",
        "status": "DONE", "content": f"<USER_REQUEST>\n{text}\n</USER_REQUEST>",
    }


def tool_row(step: int, model: str) -> dict:
    return {
        "step_index": step, "source": "MODEL", "type": "PLANNER_RESPONSE",
        "status": "DONE", "model": model, "tool_calls": [{"name": "run_command"}],
    }


def reply_row(step: int, model: str, text: str) -> dict:
    return {
        "step_index": step, "source": "MODEL", "type": "PLANNER_RESPONSE",
        "status": "DONE", "model": model, "content": text,
    }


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
                rows1 = [input_row(2, "第一轮")]
                rows1 += [tool_row(step, "gemini-4-neon-high") for step in range(3, 12)]
                rows1.append(reply_row(12, "gemini-4-neon-high", "第一轮结果"))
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
                rows2 = [input_row(13, "第二轮")]
                rows2 += [tool_row(step, "gemini-4-neon-xhigh") for step in range(14, 18)]
                rows2.append(reply_row(18, "gemini-4-neon-xhigh", "第二轮结果"))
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
                    input_row(19, "人工插话"),
                    reply_row(20, "gemini-4-neon-high", "人工回复"),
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
        manager.detach_waiter(handle, event)


if __name__ == "__main__":
    unittest.main()
