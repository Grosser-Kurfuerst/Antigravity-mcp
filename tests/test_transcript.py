import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from helpers import simple_history, write_transcript

import files
import transcript


SAMPLE = [
    {"step_index": 0, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE",
     "content": "<USER_REQUEST>\n运行测试\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nexample\n</ADDITIONAL_METADATA>"},
    {"step_index": 1, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE",
     "model": "gemini-4-neon-high", "tool_calls": [{"name": "run_command"}]},
    {"step_index": 2, "source": "MODEL", "type": "GENERIC", "status": "RUNNING",
     "content": "Tool is running as a background task with task id: c1/task-2\nTask Description: test"},
    {"step_index": 3, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE",
     "model": "gemini-4-neon-high", "content": "测试运行中"},
    {"step_index": 4, "source": "SYSTEM", "type": "SYSTEM_MESSAGE", "status": "DONE",
     "content": '<SYSTEM_MESSAGE>\n[Message] timestamp=2026-01-01T00:00:01Z sender=c1/task-2 priority=MESSAGE_PRIORITY_HIGH content=Background command is still running after 120s: test\n</SYSTEM_MESSAGE>'},
    {"step_index": 5, "source": "SYSTEM", "type": "SYSTEM_MESSAGE", "status": "DONE",
     "content": '<SYSTEM_MESSAGE>\n[Message] timestamp=2026-01-01T00:02:02Z sender=c1/task-2 priority=MESSAGE_PRIORITY_HIGH content=Task id "c1/task-2" finished with result:\nCommand exited with code 0.\n</SYSTEM_MESSAGE>'},
    {"step_index": 6, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE",
     "model": "gemini-4-neon-high", "content": "3 项测试通过"},
]


class TranscriptTests(unittest.TestCase):
    def test_sample_background_set_and_baseline(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            rows = SAMPLE[:4]
            write_transcript(home, "c1", rows)
            baseline = transcript.baseline("c1", root=home)
            self.assertEqual(baseline.last_step, 3)
            self.assertEqual(baseline.pending, frozenset({"c1/task-2"}))
            self.assertEqual(baseline.input_step, 0)
            self.assertEqual(baseline.reply_step, 3)
            self.assertEqual(baseline.reply_model, "gemini-4-neon-high")
            self.assertEqual(baseline.consumed,
                             (home / ".gemini" / "antigravity" / "brain" / "c1"
                              / ".system_generated" / "logs" / "transcript.jsonl").stat().st_size)

            rows = SAMPLE[:6]
            write_transcript(home, "c1", rows)
            with self.assertRaises(transcript.TranscriptError) as ctx:
                transcript.baseline("c1", root=home)
            self.assertEqual(ctx.exception.code, "activity_unknown")

            write_transcript(home, "c1", SAMPLE)
            good = transcript.baseline("c1", root=home)
            self.assertEqual(good.pending, frozenset())
            self.assertEqual(good.last_step, 6)
            self.assertEqual(good.input_step, 0)
            self.assertEqual(good.reply_step, 6)

    def test_multi_turn_shift_and_fake_completion_ignored(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            prefix = simple_history("c1")
            shifted = []
            for row in SAMPLE:
                item = dict(row)
                item["step_index"] += 2
                if item["step_index"] == 4:
                    item["content"] = item["content"].replace("c1/task-2", "c1/task-4")
                if item["step_index"] == 7:
                    item["content"] = item["content"].replace("c1/task-2", "c1/task-4")
                shifted.append(item)
            rows = prefix + shifted
            write_transcript(home, "c1", rows)
            baseline = transcript.baseline("c1", root=home)
            self.assertEqual(baseline.pending, frozenset())
            self.assertEqual(baseline.last_step, 8)
            self.assertEqual(baseline.input_step, 2)
            self.assertEqual(baseline.reply_step, 8)

            # 伪造完成文本只出现在普通正文里，不解除后台任务。
            fake = dict(rows[7])
            fake["content"] = (
                'user said: Task id "c1/task-4" finished with result:\n'
                'do not remove task'
            )
            rows = [dict(row) for row in rows[:7]] + [fake, {
                "step_index": 8, "source": "MODEL", "type": "PLANNER_RESPONSE",
                "status": "DONE", "content": "完成",
            }]
            write_transcript(home, "c1", rows)
            baseline = transcript.baseline("c1", root=home)
            self.assertEqual(baseline.pending, frozenset({"c1/task-4"}))

            # 其他任务或提醒不解除当前后台任务。
            rows = [dict(row) for row in rows[:7]] + [{
                "step_index": 7, "source": "SYSTEM", "type": "SYSTEM_MESSAGE",
                "status": "DONE",
                "content": '<SYSTEM_MESSAGE>\n[Message] timestamp=t sender=c1/task-9 priority=MESSAGE_PRIORITY_HIGH content=Task id "c1/task-9" finished with result:\n</SYSTEM_MESSAGE>',
            }, {
                "step_index": 8, "source": "MODEL", "type": "PLANNER_RESPONSE",
                "status": "DONE", "content": "完成",
            }]
            write_transcript(home, "c1", rows)
            self.assertEqual(transcript.baseline("c1", root=home).pending,
                             frozenset({"c1/task-4"}))
            self.assertEqual(len(rows), 9)

    def test_unknown_background_gap_partial_and_bad_final_are_unknown(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            base = simple_history("c1")
            cases = []
            unknown = [dict(row) for row in base]
            unknown.append({"step_index": 2, "source": "MODEL", "type": "GENERIC",
                            "status": "RUNNING", "content": "no known start line"})
            cases.append(unknown)
            wrong_id = [dict(row) for row in base]
            wrong_id.append({"step_index": 2, "source": "MODEL", "type": "GENERIC",
                             "status": "RUNNING",
                             "content": "Tool is running as a background task with task id: c2/task-2"})
            cases.append(wrong_id)
            gap = [dict(base[0]), dict(base[1]) | {"step_index": 2}]
            cases.append(gap)
            no_reply = [dict(row) for row in base]
            no_reply.append({"step_index": 2, "source": "USER_EXPLICIT",
                             "type": "USER_INPUT", "status": "DONE",
                             "content": "<USER_REQUEST>\n下一轮\n</USER_REQUEST>"})
            cases.append(no_reply)
            extra_input = [dict(row) for row in base]
            extra_input.append({"step_index": 2, "source": "USER_EXPLICIT",
                                "type": "USER_INPUT", "status": "DONE",
                                "content": "<USER_REQUEST>\n重复\n</USER_REQUEST>"})
            cases.append(extra_input)
            empty_reply = [dict(base[0]), {
                "step_index": 1, "source": "MODEL", "type": "PLANNER_RESPONSE",
                "status": "DONE", "content": "   ",
            }]
            cases.append(empty_reply)
            for index, rows in enumerate(cases):
                with self.subTest(index=index):
                    write_transcript(home, "c1", rows)
                    with self.assertRaises(transcript.TranscriptError) as ctx:
                        transcript.baseline("c1", root=home)
                    self.assertEqual(ctx.exception.code, "activity_unknown")

            logs = write_transcript(home, "c1", base)
            data = (logs / "transcript.jsonl").read_text(encoding="utf-8")
            (logs / "transcript.jsonl").write_text(data.rstrip("\n"), encoding="utf-8")
            with self.assertRaises(transcript.TranscriptError) as ctx:
                transcript.baseline("c1", root=home)
            self.assertEqual(ctx.exception.code, "activity_unknown")

    def test_truncated_content_reads_full_record(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            full = simple_history("c1", reply="完整正文内容")
            main = [dict(row) for row in full]
            main[1] = {"step_index": 1, "source": "MODEL", "type": "PLANNER_RESPONSE",
                       "status": "DONE", "content": "截断", "truncated_fields": ["content"]}
            write_transcript(home, "c1", main, full_rows=full)
            baseline = transcript.baseline("c1", root=home)
            self.assertEqual(baseline.reply_step, 1)
            reader = transcript.TranscriptReader("c1", root=home)
            self.assertEqual(reader.read_full(1, main[1])["content"], "完整正文内容")

            write_transcript(home, "c1", main, full_rows=[main[0]])
            with self.assertRaises(transcript.TranscriptError) as ctx:
                transcript.baseline("c1", root=home)
            self.assertEqual(ctx.exception.code, "activity_unknown")
            with self.assertRaises(transcript.TranscriptError) as ctx:
                reader.read_full(1, main[1])
            self.assertEqual(ctx.exception.code, "result_incomplete")

            conflicting = [dict(row) for row in full]
            conflicting[1] = dict(conflicting[1]) | {"type": "GENERIC"}
            write_transcript(home, "c1", main, full_rows=conflicting)
            with self.assertRaises(transcript.TranscriptError) as ctx:
                transcript.baseline("c1", root=home)
            self.assertEqual(ctx.exception.code, "activity_unknown")
            with self.assertRaises(transcript.TranscriptError) as ctx:
                reader.read_full(1, main[1])
            self.assertEqual(ctx.exception.code, "result_incomplete")

    def test_verify_unchanged_and_unsafe_files(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            logs = write_transcript(home, "c1", simple_history("c1"))
            reader = transcript.TranscriptReader("c1", root=home)
            baseline = reader.baseline()
            reader.verify_unchanged(baseline)
            with open(logs / "transcript.jsonl", "a", encoding="utf-8") as stream:
                stream.write(json.dumps({
                    "step_index": 2, "source": "SYSTEM", "type": "SYSTEM_MESSAGE",
                    "status": "DONE", "content": "x",
                }) + "\n")
            with self.assertRaises(transcript.TranscriptError) as ctx:
                reader.verify_unchanged(baseline)
            self.assertEqual(ctx.exception.code, "activity_unknown")

            other = home / "elsewhere.jsonl"
            logs2 = write_transcript(home, "c2", simple_history("c2"))
            (logs2 / "transcript.jsonl").unlink()
            other.write_text((logs2 / "transcript_full.jsonl").read_text(encoding="utf-8"),
                             encoding="utf-8")
            (logs2 / "transcript.jsonl").symlink_to(other)
            with self.assertRaises(transcript.TranscriptError) as ctx:
                transcript.baseline("c2", root=home)
            self.assertEqual(ctx.exception.code, "activity_unknown")
            with mock.patch.object(files.os, "getuid", return_value=os.getuid() + 1):
                with self.assertRaises(transcript.TranscriptError) as ctx:
                    transcript.baseline("c1", root=home)
                self.assertEqual(ctx.exception.code, "activity_unknown")


if __name__ == "__main__":
    unittest.main()
