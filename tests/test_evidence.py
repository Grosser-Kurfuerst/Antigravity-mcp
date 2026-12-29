import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from helpers import (make_background_finish, make_background_start,
                     make_canceled_tool, make_foreground_done, make_reply,
                     make_tool_planner, make_truncated_row, make_user_input,
                     sample_background_rows, transcript_logs,
                     write_transcript)
from observation.evidence import EvidenceState
from storage.records import needs_full_row
from storage.transcript import TranscriptReader


def snapshot(ev: EvidenceState) -> dict:
    return {
        "pending": tuple(sorted(ev.pending)),
        "last_notice_step": ev.last_notice_step,
        "background_unknown": ev.background_unknown,
        "model_steps": tuple(ev.model_steps),
        "input_first_seen": ev.input_first_seen,
        "latest_input_step": ev.latest_input_step,
        "input_steps": tuple(ev._inputs),
        "last_canceled_step": ev.last_canceled_step,
        "after_canceled_activity": ev.after_canceled_activity,
        "reply_step": ev.reply_step,
        "reply_model": ev.reply_model,
        "reply_text": ev.reply_text,
        "sensitive_result": ev.sensitive_result,
        "reply_incomplete": ev.reply_incomplete,
        "result_incomplete": ev.result_incomplete,
        "resource_limit": ev.resource_limit,
        "notice_limit": ev.notice_limit,
    }


def ownership_snapshot(ev: EvidenceState) -> dict:
    data = snapshot(ev)
    data.update({
        "input_unverified": ev.input_unverified,
        "input_step": ev.input_step,
        "ambiguous_input": ev.ambiguous_input,
        "last_ambiguous_step": ev.last_ambiguous_step,
        "first_input_mismatch": ev.first_input_mismatch,
    })
    return data


def apply_rows(ev: EvidenceState, main_rows: list[dict],
               full_by_step: dict[int, dict] | None, *, late_full: bool = False) -> None:
    full_by_step = full_by_step or {}
    for row in main_rows:
        step = row.get("step_index")
        if needs_full_row(row):
            full = full_by_step.get(step)
            ev.apply_row(row, resolved=None if late_full else full)
        else:
            ev.apply_row(row)
    if late_full:
        for pending in ev.pending_reads():
            ev.resolve_pending(pending, full_by_step.get(pending.step))


def full_map(full_rows: list[dict]) -> dict[int, dict]:
    return {row["step_index"]: row for row in full_rows}


class EvidenceReplayTests(unittest.TestCase):
    cid = "c1"

    def samples(self) -> list[tuple[str, list[dict], list[dict]]]:
        cid = self.cid
        prompt = "测试批处理输入正文，必须足够长以便截断。"
        long_reply = "这是一段足够长的完整回复正文，用于验证迟到全文回放后的候选事实。"
        f4_main = [
            make_truncated_row(make_user_input(0, prompt), k=10),
            make_user_input(1, "插话输入"),
            make_reply(2, long_reply),
        ]
        f4_full = [
            make_user_input(0, prompt),
            make_user_input(1, "插话输入"),
            make_reply(2, long_reply),
        ]
        f5 = [
            make_user_input(0, prompt),
            make_canceled_tool(1),
            make_foreground_done(2),
            make_reply(3, long_reply),
        ]
        f6_main = [
            make_user_input(0, prompt),
            make_tool_planner(1),
            make_truncated_row(make_background_start(cid, 2), k=10),
            make_reply(3, long_reply),
        ]
        f6_full = [
            make_user_input(0, prompt),
            make_tool_planner(1),
            make_background_start(cid, 2),
            make_reply(3, long_reply),
        ]
        f7_main = [
            make_user_input(0, prompt),
            make_tool_planner(1),
            make_truncated_row(make_background_start(cid, 2), k=10),
            make_truncated_row(make_background_start(cid, 3), k=10),
            make_truncated_row(make_background_finish(4, cid, 2), k=10),
            make_truncated_row(make_background_finish(5, cid, 3), k=10),
            make_truncated_row(make_reply(6, long_reply), k=10),
        ]
        f7_full = [
            make_user_input(0, prompt),
            make_tool_planner(1),
            make_background_start(cid, 2),
            make_background_start(cid, 3),
            make_background_finish(4, cid, 2),
            make_background_finish(5, cid, 3),
            make_reply(6, long_reply),
        ]
        p2 = sample_background_rows(cid, prompt)
        p2 = [dict(row) for row in p2]
        p2[3]["model"] = "gemini-4-neon-xhigh"
        p2[6]["model"] = "gemini-4-neon-xhigh"
        return [
            ("F4 多输入归属", f4_main, f4_full),
            ("F5 取消后继续", f5, f5),
            ("F6 截断后台启动", f6_main, f6_full),
            ("F7 截断通知与回复", f7_main, f7_full),
            ("P2 后台样本", p2, p2),
        ]

    def _matcher(self, prompt: str):
        return lambda text: text == prompt

    def test_history_and_incremental_replay_share_same_facts(self):
        for name, main_rows, full_rows in self.samples():
            with self.subTest(sample=name):
                prompt = full_rows[0]["content"].split("\n", 1)[1].split(
                    "\n</USER_REQUEST>", 1)[0]
                fulls = full_map(full_rows)
                # 历史入口使用完整行集直接重建基线事实。
                history = EvidenceState(self.cid)
                apply_rows(history, main_rows, fulls)
                # 实时入口采用归属判断；整批与逐行副本推进得到完全相同的归属事实。
                incremental = EvidenceState(self.cid,
                                            input_matcher=self._matcher(prompt))
                apply_rows(incremental, main_rows, fulls)
                rowwise = EvidenceState(self.cid,
                                        input_matcher=self._matcher(prompt))
                for row in main_rows:
                    clone = rowwise.copy()
                    apply_rows(clone, [row], fulls)
                    rowwise = clone
                self.assertEqual(ownership_snapshot(incremental),
                                 ownership_snapshot(rowwise))
                # 迟到全文回放：先按主行记录未决事实，再按原步骤送回同一解析规则。
                late = EvidenceState(self.cid,
                                     input_matcher=self._matcher(prompt))
                apply_rows(late, main_rows, fulls, late_full=True)
                self.assertEqual(ownership_snapshot(incremental),
                                 ownership_snapshot(late))
                # 两种入口对共享事实保持一致；归属字段只在实时入口有语义。
                self.assertEqual(snapshot(history), snapshot(incremental))
                self.assertEqual(snapshot(history), snapshot(late))
                if name.startswith("F4"):
                    self.assertEqual(history.input_step, 1)
                    self.assertEqual(incremental.input_step, 0)
                    self.assertTrue(incremental.ambiguous_input)
                    self.assertEqual(incremental.latest_input_step, 1)
                if name.startswith("F5"):
                    self.assertEqual(history.last_canceled_step, 1)
                    self.assertTrue(history.after_canceled_activity)
                if name.startswith("F6"):
                    self.assertEqual(history.pending, {"c1/task-2"})
                if name.startswith(("F7", "P2")):
                    self.assertEqual(history.pending, set())
                if name.startswith(("F7", "P2")):
                    self.assertEqual(history.reply_text,
                                     fulls[main_rows[-1]["step_index"]]["content"])
                if name.startswith("F7"):
                    self.assertEqual(history.last_notice_step, 5)
                    self.assertEqual(history.model_steps,
                                     [(1, "gemini-4-neon-high")])

    def test_half_written_main_line_resume_matches_batch(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            for name, main_rows, full_rows in self.samples():
                with self.subTest(sample=name):
                    cid = self.cid
                    logs = write_transcript(home, cid, main_rows, full_rows)
                    raw_main = (logs / "transcript.jsonl").read_bytes()
                    main_path, _ = transcript_logs(home, cid)
                    first_line_end = raw_main.find(b"\n")
                    self.assertGreater(first_line_end, 2)
                    split = first_line_end // 2
                    main_path.write_bytes(raw_main[:split])
                    reader = TranscriptReader(cid, root=home)
                    first = reader.refresh(None)
                    self.assertTrue(first.complete is False)
                    rows: list[dict] = list(first.rows)
                    cursor = first.cursor
                    main_path.write_bytes(raw_main)
                    second = reader.refresh(cursor)
                    self.assertTrue(second.complete)
                    rows.extend(second.rows)
                    self.assertEqual([row["step_index"] for row in rows],
                                     [row["step_index"] for row in main_rows])
                    prompt = full_rows[0]["content"].split("\n", 1)[1].split(
                        "\n</USER_REQUEST>", 1)[0]
                    incremental = EvidenceState(
                        cid, input_matcher=self._matcher(prompt))
                    apply_rows(incremental, main_rows, full_map(full_rows))
                    resumed = EvidenceState(
                        cid, input_matcher=self._matcher(prompt))
                    apply_rows(resumed, rows, full_map(full_rows))
                    self.assertEqual(ownership_snapshot(incremental),
                                     ownership_snapshot(resumed))

    def test_late_full_reply_does_not_become_latest_over_later_steps(self):
        ev = EvidenceState(self.cid, input_matcher=lambda text: True)
        old_reply = make_reply(1, "旧的回复正文，足够长以便截断测试。")
        main = [make_user_input(0, "输入"), make_truncated_row(old_reply, k=5),
                make_reply(2, "新的回复")]
        full = [make_user_input(0, "输入"), old_reply, make_reply(2, "新的回复")]
        apply_rows(ev, main, full_map(full), late_full=True)
        self.assertEqual(ev.reply_step, 2)
        self.assertEqual(ev.reply_text, "新的回复")
        self.assertNotIn(1, ev.unresolved["reply"])
        for real_pending in ev.pending_reads():
            self.assertNotEqual((real_pending.kind, real_pending.step),
                                ("reply", 1))

    def test_late_full_input_and_background_are_applied_at_original_step(self):
        cid = self.cid
        prompt = "原始输入正文，长度足够用于截断测试。"
        main = [
            make_truncated_row(make_user_input(0, prompt), k=8),
            make_truncated_row(make_background_start(cid, 1), k=8),
            make_truncated_row(make_background_finish(2, cid, 1), k=8),
            make_reply(3, "完成回复"),
        ]
        full = [
            make_user_input(0, prompt),
            make_background_start(cid, 1),
            make_background_finish(2, cid, 1),
            make_reply(3, "完成回复"),
        ]
        ev = EvidenceState(cid, input_matcher=self._matcher(prompt))
        apply_rows(ev, main, full_map(full), late_full=True)
        self.assertEqual(ev.input_step, 0)
        self.assertEqual(tuple(ev._inputs), (0,))
        self.assertEqual(ev.pending, set())
        self.assertEqual(ev.last_notice_step, 2)
        self.assertEqual(ev.reply_step, 3)
        self.assertFalse(hasattr(ev, "full_undo"))

    def test_second_truncated_input_invalidates_stop_in_both_modes(self):
        for matcher in (None, self._matcher("first")):
            with self.subTest(history=matcher is None):
                ev = EvidenceState(self.cid, input_matcher=matcher)
                ev.apply_row(make_user_input(0, "first"))
                transition = ev.apply_row(make_truncated_row(make_user_input(1, "next"), k=4))
                self.assertEqual(transition.invalidate_at, 1)
                self.assertEqual(ev.history_changed, matcher is None)
                self.assertEqual(ev.ambiguous_input, matcher is not None)
                self.assertFalse(ev.pending_reads())

    def test_cancel_continuation_survives_only_independent_activity(self):
        for continued in (False, True):
            with self.subTest(continued=continued):
                ev = EvidenceState(self.cid, input_matcher=self._matcher("first"))
                ev.apply_row(make_user_input(0, "first"))
                ev.apply_row(make_canceled_tool(1))
                if continued:
                    ev.apply_row(make_foreground_done(2))
                full = make_reply(ev.last_step + 1, "late reply content")
                ev.apply_row(make_truncated_row(full, k=4), resolved=full)
                candidate = ev.copy()
                candidate.invalidate_full_events()
                self.assertEqual(candidate.after_canceled_activity, continued)
                self.assertTrue(ev.after_canceled_activity)
                self.assertIsNone(candidate.reply_text)
                self.assertEqual(ev.reply_text, full["content"])
                candidate.resolve_pending(candidate.pending_reads()[0], full)
                self.assertEqual(ownership_snapshot(candidate), ownership_snapshot(ev))

    def test_ordinary_steps_do_not_accumulate_replay_history(self):
        ev = EvidenceState(self.cid, input_matcher=self._matcher("first"))
        ev.apply_row(make_user_input(0, "first"))
        for step in range(1, 1001):
            ev.apply_row(make_tool_planner(step) if step % 2 else make_foreground_done(step))
        self.assertEqual(ev.last_step, 1000)
        self.assertEqual(tuple(ev._inputs), (0,))
        self.assertEqual(ev.model_steps, [(1, "gemini-4-neon-high")])
        self.assertFalse(ev._background or ev._full or ev._after_cancel or ev.pending_reads())

    def test_full_invalidation_restores_activity_facts_without_old_undo_log(self):
        cid = self.cid
        prompt = "原始输入正文，长度足够用于截断测试。"
        reply = "这是一段足够长的完成回复正文，用于验证全文失效后的回复回滚。"
        main = [
            make_truncated_row(make_user_input(0, prompt), k=8),
            make_truncated_row(make_background_start(cid, 1), k=8),
            make_truncated_row(make_background_finish(2, cid, 1), k=8),
            make_truncated_row(make_reply(3, reply), k=8),
        ]
        full = [
            make_user_input(0, prompt),
            make_background_start(cid, 1),
            make_background_finish(2, cid, 1),
            make_reply(3, reply),
        ]
        ev = EvidenceState(cid, input_matcher=self._matcher(prompt))
        apply_rows(ev, main, full_map(full))
        self.assertEqual(ev.pending, set())
        transition = ev.invalidate_full_events()
        self.assertTrue(transition.changed)
        self.assertEqual(ev.input_step, None)
        self.assertTrue(ev.input_unverified)
        self.assertEqual(set(ev.unresolved["input"]), {0})
        self.assertEqual(set(ev.unresolved["background"]), {1})
        self.assertEqual(set(ev.unresolved["notice"]), {2})
        self.assertEqual(ev.pending, set())
        self.assertIsNone(ev.last_notice_step)
        self.assertTrue(ev.result_incomplete)
        # 重新按原步骤解析仍可恢复同样事实。
        for pending in list(ev.pending_reads()):
            ev.resolve_pending(pending, full_map(full)[pending.step])
        self.assertEqual(ev.input_step, 0)
        self.assertEqual(ev.pending, set())
        self.assertEqual(ev.last_notice_step, 2)
        self.assertEqual(ev.reply_text, reply)
        self.assertEqual(ev._full[3].row, main[3])
        self.assertFalse(ev.result_incomplete)
        carried = EvidenceState(cid, initial_pending=frozenset({"c1/task-init"}))
        original = make_background_start(cid, 0)
        carried.apply_row(make_truncated_row(original, k=4), resolved=original)
        self.assertEqual(carried.pending, {"c1/task-init", "c1/task-0"})
        transition = carried.invalidate_full_events()
        self.assertTrue(transition.changed)
        self.assertEqual(carried.pending, {"c1/task-init"})
        self.assertEqual(set(carried.unresolved["background"]), {0})
        carried.resolve_pending(carried.pending_reads()[0], original)
        self.assertEqual(carried.pending, {"c1/task-init", "c1/task-0"})


class EvidenceIncrementalPerformanceTests(unittest.TestCase):
    cid = "c1"

    def test_sequential_append_updates_incrementally_without_full_replay(self):
        rounds = 400
        rows = []
        for index in range(rounds):
            rows.append(make_user_input(2 * index, "增量输入"))
            rows.append(make_reply(
                2 * index + 1, f"增量回复 {index}",
                model="model-a" if index % 2 == 0 else "model-b"))
        ev = EvidenceState(self.cid, input_matcher=lambda text: text == "增量输入")

        class NoReplay(dict):
            def __iter__(self):
                raise AssertionError("顺序追加不应遍历历史")

            items = keys = values = __iter__

        ev._inputs = NoReplay()
        ev._background = NoReplay()
        with mock.patch.object(EvidenceState, "_recompute_inputs",
                               side_effect=AssertionError("不应重算全部输入")), \
                mock.patch.object(EvidenceState, "_recompute_background",
                                  side_effect=AssertionError("不应重算后台集合")):
            for row in rows:
                ev.apply_row(row)
        self.assertEqual(ev.last_step, 2 * rounds - 1)
        self.assertEqual(ev.input_first_seen, True)
        self.assertEqual(ev.input_step, 0)
        self.assertEqual(ev.latest_input_step, 2 * rounds - 2)
        self.assertEqual(tuple(dict.keys(ev._inputs)),
                         tuple(2 * index for index in range(rounds)))
        self.assertTrue(ev.ambiguous_input)
        self.assertEqual(ev.last_ambiguous_step, 2 * rounds - 2)
        self.assertEqual(ev.reply_step, 2 * rounds - 1)
        self.assertEqual(ev.reply_text, f"增量回复 {rounds - 1}")
        self.assertEqual(ev.model_steps,
                         [(1, "model-a"), (3, "model-b")])
        self.assertEqual(ev.pending, set())
        self.assertFalse(ev.history_changed)
        self.assertFalse(ev.resource_limit)

    def test_late_and_revoked_steps_refresh_only_affected_facts(self):
        main = [
            make_truncated_row(make_user_input(0, "迟到输入"), k=4),
            make_truncated_row(make_reply(1, "这是一段迟到的完整回复正文"), k=5),
        ]
        full = [make_user_input(0, "迟到输入"), make_reply(1, "这是一段迟到的完整回复正文")]
        full_by_step = full_map(full)
        ev = EvidenceState(self.cid,
                           input_matcher=lambda text: text == "迟到输入")
        with mock.patch.object(EvidenceState, "_recompute_background",
                               side_effect=AssertionError("不应重算后台集合")):
            apply_rows(ev, main, full_by_step, late_full=True)
            self.assertEqual(ev.input_step, 0)
            self.assertEqual(ev.reply_step, 1)
            self.assertEqual(ev.reply_text, "这是一段迟到的完整回复正文")
            self.assertTrue(ev.invalidate_full_events().changed)
            self.assertIsNone(ev.input_step)
            self.assertTrue(ev.input_unverified)
            self.assertEqual(set(ev.unresolved["input"]), {0})
            self.assertIn(1, ev.unresolved["reply"])
            self.assertIsNone(ev.reply_text)
            self.assertTrue(ev.reply_incomplete)
            for pending in list(ev.pending_reads()):
                ev.resolve_pending(pending, full_by_step[pending.step])
        self.assertEqual(ev.input_step, 0)
        self.assertEqual(ev.reply_step, 1)
        self.assertEqual(ev.reply_text, "这是一段迟到的完整回复正文")
        self.assertFalse(ev.reply_incomplete)

    def test_copy_shares_immutable_history_without_deep_cloning(self):
        ev = EvidenceState(self.cid, input_matcher=lambda text: text == "输入")
        ev.apply_row(make_user_input(0, "输入"))
        ev.apply_row(make_reply(1, "回复"))
        clone = ev.copy()
        self.assertIsNot(clone._inputs, ev._inputs)
        self.assertIsNot(clone._model_first, ev._model_first)
        self.assertIsNot(clone.pending, ev.pending)
        clone.apply_row(make_user_input(2, "后来输入"))
        self.assertEqual(ev.last_step, 1)
        self.assertEqual(ev.reply_step, 1)
        self.assertEqual(ev.reply_text, "回复")
        self.assertEqual(tuple(ev._inputs), (0,))
        self.assertEqual(clone.last_step, 2)
        self.assertEqual(tuple(clone._inputs), (0, 2))
        self.assertIsNone(clone.reply_text)

        # clone 迟到补读模型与待补项时，模型索引和未决字典不得污染原状态。
        main = [
            make_user_input(0, "待补回复输入"),
            make_truncated_row(
                make_reply(1, "这是一段足够长的待补完整回复正文", model="model-main"), k=5),
        ]
        full = [make_user_input(0, "待补回复输入"),
                make_reply(1, "这是一段足够长的待补完整回复正文", model="model-full")]
        pending = EvidenceState(self.cid,
                                input_matcher=lambda text: text == "待补回复输入")
        apply_rows(pending, main, {}, late_full=False)
        self.assertIn(1, pending.unresolved["reply"])
        self.assertEqual(pending._model_first, {"model-main": 1})
        candidate = pending.copy()
        self.assertIs(candidate.unresolved["reply"][1], pending.unresolved["reply"][1])
        item, = candidate.pending_reads()
        item.row["model"] = "reader-change"
        self.assertEqual(pending.unresolved["reply"][1]["model"], "model-main")
        candidate.resolve_pending(item, full[1])
        self.assertEqual(pending._model_first, {"model-main": 1})
        self.assertEqual(pending.model_steps, [(1, "model-main")])
        self.assertIn(1, pending.unresolved["reply"])
        self.assertEqual(candidate._model_first, {"model-main": 1, "model-full": 1})
        self.assertEqual(candidate.model_steps,
                         [(1, "model-main"), (1, "model-full")])
        self.assertEqual(candidate.unresolved["reply"], {})


if __name__ == "__main__":
    unittest.main()
