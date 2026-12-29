import asyncio
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

from helpers import (ControlledClock, ReplayHarness, append_full_rows, append_main_rows, append_rows,
                     isolated_env, make_background_finish, make_background_start,
                     make_canceled_tool, make_reply, make_tool_planner,
                     make_truncated_row, make_user_input)
from observation.decision import Activity, Decision, Evidence, RECHECK_MISSING
from observation.evidence import EvidenceState
from observation.observer import ObservationState
from observation.scheduling import ObservationSchedule
from runtime import tasks


async def start_task(h: ReplayHarness, prompt: str = "观察任务") -> str:
    started = await h.app.dispatch("start", {
        "project_id": "p1", "environment_id": "w1", "prompt": prompt,
    }, h.next_req())
    return started["task_id"]


class QueueSource:
    """只实现 next_activity 的测试信号源，不依赖 StopInbox 内部结构。"""

    def __init__(self) -> None:
        self.queue: asyncio.Queue = asyncio.Queue()

    async def next_activity(self) -> Activity:
        return await self.queue.get()

    def push(self, activity: Activity) -> None:
        self.queue.put_nowait(activity)


class ScheduleTests(unittest.TestCase):
    def test_only_external_receipt_resets_verification(self):
        clock = ControlledClock()
        schedule = ObservationSchedule(clock)
        state = ObservationState(EvidenceState("c1"))

        def observe(delivery):
            policy = schedule.policy(state, Evidence(delivery=delivery),
                                     observed_mismatch=False, budget_failed=False)
            schedule.update(Decision("verifying", None, "accepted", "unknown",
                                     recheck=RECHECK_MISSING),
                            version=2, checked=True, stale=False)
            return policy

        # 本轮将投递状态由 unknown 升级到 accepted，核验期限不应随查询唤醒而推迟。
        observe("unknown")
        clock.advance(0.125)
        self.assertFalse(schedule.needs_conversation(state, state, 2, "verifying"))
        self.assertTrue(schedule.needs_conversation(state, state, 3, "verifying"))
        self.assertFalse(observe("accepted").cancel_confirmed)
        self.assertEqual(schedule.deadline() - clock(), 0.125)
        clock.advance(0.125)
        self.assertTrue(schedule.needs_conversation(state, state, 2, "verifying"))
        self.assertTrue(observe("accepted").cancel_confirmed)
        self.assertEqual(schedule.deadline() - clock(), 0.5)
        self.assertFalse(observe("unknown").cancel_confirmed)
        self.assertEqual(schedule.deadline() - clock(), 0.25)


class ActivityAndCloseTests(unittest.IsolatedAsyncioTestCase):
    async def tick(self, h, seconds):
        self.assertEqual(h.wait_records[-1]["deadline"] - h.clock(), seconds)
        seq = h.wait_seq
        h.clock.advance(seconds)
        await h.wait_until(lambda: h.wait_seq > seq or not h.app.manager.slots,
                           "定时观察没有推进")

    async def test_poll_backoff_reset_and_stop_interrupt(self):
        with tempfile.TemporaryDirectory() as td, isolated_env(Path(td)):
            async with ReplayHarness(Path(td), run_state="RUN_STATE_RUNNING",
                                     initial_rows=[make_user_input(0, "观察任务")]) as h:
                task_id = await start_task(h)
                await h.wait_until(lambda: h.obs_waiting, "首次检查未完成")
                self.assertEqual(h.current_obs.schedule.poll_backoff, (1, 2, 4, 8, 32))
                for seconds in (1, 2, 4, 8):
                    await self.tick(h, seconds)
                self.assertEqual(len(h.get_calls), 1)
                await self.tick(h, 17)  # 32 秒上游核验期限先到。
                self.assertEqual(len(h.get_calls), 2)
                await h.sync(task_id)  # 无新证据的唤醒不重置退避。
                await self.tick(h, 32)
                self.assertEqual(len(h.get_calls), 3)
                append_rows(h.home, h.cid, [make_tool_planner(1)])
                await h.sync(task_id)
                self.assertEqual(len(h.get_calls), 3)
                for seconds in (1, 2, 4, 8, 17):
                    await self.tick(h, seconds)
                self.assertEqual(len(h.get_calls), 4)
                self.assertEqual(h.wait_records[-1]["deadline"] - h.clock(), 32)
                h.run_state = "RUN_STATE_IDLE"
                append_rows(h.home, h.cid, [make_reply(2, "完成")])
                await h.stop()
                await h.wait_until(lambda: not h.app.manager.slots, "Hook 未唤醒长间隔观察")
                self.assertEqual((await h.status(task_id))["result"]["text"], "完成")
                self.assertEqual(len(h.get_calls), 5)

    async def test_oversize_transcript_cannot_publish_previous_progress_on_stop(self):
        with tempfile.TemporaryDirectory() as td, isolated_env(Path(td)):
            async with ReplayHarness(Path(td), run_state="RUN_STATE_RUNNING", initial_rows=[
                    make_user_input(0, "观察任务"), make_reply(1, "旧进度")]) as h:
                task_id = await start_task(h)
                await h.wait_until(lambda: h.obs_waiting, "首次检查未完成")
                self.assertEqual(h.current_obs.state.evidence.reply_text, "旧进度")
                with mock.patch("limits.MAX_TRANSCRIPT_BYTES", 1024):
                    append_rows(h.home, h.cid, [make_reply(2, "x" * 1025)])
                    h.run_state = "RUN_STATE_IDLE"
                    await h.stop()
                    await h.sync(task_id)
                    snapshot = await h.status(task_id)
                    self.assertEqual((snapshot["state"], snapshot["reason"]),
                                     ("uncertain", "resource_limit"))
                    self.assertNotIn("result", snapshot)
                    self.assertIn(h.cid, h.app.manager.slots)

    async def test_task_queries_and_tool_updates_cannot_starve_remote_check(self):
        with tempfile.TemporaryDirectory() as td, isolated_env(Path(td)):
            async with ReplayHarness(Path(td), run_state="RUN_STATE_RUNNING",
                                     initial_rows=[make_user_input(0, "观察任务")]) as h:
                task_id = await start_task(h)
                await h.wait_until(lambda: h.obs_waiting, "首次检查未完成")
                for i in range(1, 33):
                    append_rows(h.home, h.cid, [make_tool_planner(i)])
                    await h.status(task_id)
                    await self.tick(h, 1)
                    self.assertEqual(len(h.get_calls), 1 if i < 32 else 2)
                await h.session_status()
                await h.sync(task_id)
                self.assertEqual(len(h.get_calls), 3)
                append_rows(h.home, h.cid, [make_canceled_tool(33)])
                await h.sync(task_id)
                self.assertEqual(len(h.get_calls), 4)
                self.assertEqual(h.app.manager.tasks[task_id].state, "running")

    async def test_background_finish_queries_even_after_idle_and_requires_fresh_idle(self):
        with tempfile.TemporaryDirectory() as td, isolated_env(Path(td)):
            async with ReplayHarness(Path(td), initial_rows=[
                    make_user_input(0, "观察任务"), make_background_start("c1", 1)]) as h:
                task_id = await start_task(h)
                await h.wait_until(lambda: h.obs_waiting, "首次检查未完成")
                await h.stop()
                await h.sync(task_id)
                self.assertEqual(len(h.get_calls), 2)
                h.run_state = "RUN_STATE_RUNNING"
                append_rows(h.home, h.cid, [make_background_finish(2, "c1", 1)])
                await h.sync(task_id)
                self.assertEqual(len(h.get_calls), 3)
                append_rows(h.home, h.cid, [make_reply(3, "还在运行")])
                await h.sync(task_id)
                self.assertEqual(len(h.get_calls), 4)
                self.assertNotIn("result", await h.status(task_id))
                self.assertIn("c1", h.app.manager.slots)

    async def test_terminal_slot_retries_outage_without_changing_frozen_snapshot(self):
        with tempfile.TemporaryDirectory() as td, isolated_env(Path(td)):
            async with ReplayHarness(Path(td), initial_rows=[
                    make_user_input(0, "观察任务"), make_background_start("c1", 1)]) as h:
                task_id = await start_task(h)
                await h.wait_until(lambda: h.obs_waiting, "首次检查未完成")
                await h.stop(reason="USER_CANCELED")
                await h.sync(task_id)
                record = h.app.manager.tasks[task_id]
                self.assertEqual((record.state, record.pending_background), ("canceled", 1))
                with mock.patch.object(h.app, "_get_conversation", side_effect=OSError) as outage:
                    append_rows(h.home, h.cid, [make_background_finish(2, "c1", 1)])
                    await self.tick(h, 1)
                    outage.assert_called_once_with(h.cid)
                    self.assertIn(h.cid, h.app.manager.slots)
                await self.tick(h, 1)
                self.assertNotIn(h.cid, h.app.manager.slots)
                self.assertEqual((record.state, record.pending_background), ("canceled", 1))

    async def test_missing_stop_and_cancel_keep_fast_verification(self):
        for canceled in (False, True):
            with self.subTest(canceled=canceled), tempfile.TemporaryDirectory() as td, isolated_env(Path(td)):
                tail = make_canceled_tool(1) if canceled else make_reply(1, "完成")
                async with ReplayHarness(Path(td), initial_rows=[
                        make_user_input(0, "观察任务"), tail]) as h:
                    task_id = await start_task(h)
                    await h.wait_until(lambda: h.obs_waiting, "没有进入复查")
                    for delay in ((0.25,) if canceled else (0.25, 0.5, 1, 2, 4)):
                        await self.tick(h, delay)
                    record = h.app.manager.tasks[task_id]
                    if canceled:
                        self.assertEqual((record.state, record.reason), ("canceled", "canceled_step"))
                        self.assertFalse(h.app.manager.slots)
                    else:
                        self.assertEqual((record.state, record.reason), ("uncertain", "missing_stop"))
                        self.assertEqual(h.wait_records[-1]["deadline"] - h.clock(), 32)

    async def test_custom_next_activity_source_drives_observation_and_settles_once(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            source = QueueSource()
            self.assertFalse(hasattr(source, "_pending"))
            self.assertFalse(hasattr(source, "pop_nowait"))
            with isolated_env(home):
                async with ReplayHarness(
                        home,
                        activity_source_factory=lambda _r, _s, _i: source) as h:
                    prompt = "自定义来源任务"
                    task_id = await start_task(h, prompt)
                    rows = [make_user_input(0, prompt), make_reply(1, "最终答案")]
                    append_main_rows(home, "c1", rows)
                    append_full_rows(home, "c1", rows)
                    await h.sync(task_id)
                    waiting = await h.status(task_id)
                    self.assertEqual((waiting["state"], waiting["reason"]),
                                     ("verifying", None))
                    self.assertNotIn("result", waiting)

                    # 无已知原因的 Stop 不得误交付，耗尽后保持脱敏不确定状态。
                    source.push(Activity(True, None))
                    await h.sync(task_id)
                    uncertain = await h.finish_budget(task_id)
                    self.assertEqual((uncertain["state"], uncertain["reason"]),
                                     ("uncertain", "unknown_termination"))
                    self.assertNotIn("result", uncertain)
                    self.assertNotIn("reply_step", uncertain)
                    self.assertIn("c1", h.app.manager.slots)

                    # 后续有效 Stop 让同一任务完成，且只释放/结算一次。
                    source.push(Activity(True, "NO_TOOL_CALL"))
                    await h.wait_until(
                        lambda: (h.app.manager.tasks[task_id].state == "completed"
                                 and h._slot_for(task_id) is None),
                        "自定义活动源未驱动任务完成")
                    done = await h.status(task_id)
                    self.assertEqual((done["state"], done["reason"]),
                                     ("completed", "NO_TOOL_CALL"))
                    self.assertEqual(done["result"]["text"], "最终答案")
                    completed = [item for item in h.commits
                                 if item["task_id"] == task_id
                                 and item.get("state") == "completed"]
                    self.assertEqual(len(completed), 1)
                    self.assertEqual(h.app.manager.active_task_count(), 0)
                    self.assertEqual(h.app.manager.result_bytes_used,
                                     len("最终答案".encode("utf-8")))
                    self.assertEqual(h.app.manager.reserved_result_bytes(), 0)
                    self.assertEqual(h.agentapi_calls(), [])

    async def test_wait_timeout_cancel_and_no_fixed_polling_use_explicit_clock(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home):
                async with ReplayHarness(home) as h:
                    prompt = "等待时钟任务"
                    task_id = await start_task(h, prompt)
                    append_main_rows(home, "c1", [make_user_input(0, prompt)])
                    append_full_rows(home, "c1", [make_user_input(0, prompt)])
                    await h.sync(task_id)
                    obs = await h.wait_until(
                        lambda: (h.current_obs
                                 if h.current_obs is not None
                                 and h.current_obs.schedule.retry_at is not None
                                 and h.obs_waiting else None),
                        "观察器未进入退避等待")
                    snapshot_before = await h.wait_now(task_id)
                    self.assertEqual(snapshot_before["wait_outcome"], "timeout")
                    self.assertEqual(snapshot_before["state"], "verifying")

                    base_seq = h.wait_seq
                    base_subscribe = h.clock.subscribe_calls
                    base_listeners = h.clock.listener_count()
                    calls = 0
                    real_wait_for = asyncio.wait_for

                    async def counting_wait_for(coro, timeout):
                        nonlocal calls
                        calls += 1
                        return await real_wait_for(coro, timeout)

                    with mock.patch("asyncio.wait_for", side_effect=counting_wait_for):
                        await asyncio.sleep(0.18)
                    self.assertEqual(calls, 0)
                    self.assertEqual(h.wait_seq, base_seq)
                    self.assertEqual(h.clock.subscribe_calls, base_subscribe)
                    self.assertEqual(h.clock.listener_count(), base_listeners)
                    self.assertEqual(obs.schedule.retry_at is not None, True)

                    # 同一个显式时钟推进直接触发超时，不依赖真实 30 秒等待。
                    waiter = asyncio.create_task(
                        tasks.wait_task(h.app.manager, task_id, 30))
                    await h.wait_until(
                        lambda: bool(h.app.manager.slots["c1"].waiters),
                        "等待者未登记到会话占位")
                    h.clock.advance(31)
                    result = await asyncio.wait_for(waiter, 1.0)
                    self.assertEqual(result["wait_outcome"], "timeout")
                    self.assertEqual(result["state"], "verifying")
                    self.assertEqual(h.app.manager.slots["c1"].waiters, set())

                    # 取消等待只移除本次登记与时钟订阅，观察器继续保留自己的等待。
                    cancelled = asyncio.create_task(
                        tasks.wait_task(h.app.manager, task_id, 30))
                    await h.wait_until(
                        lambda: bool(h.app.manager.slots["c1"].waiters),
                        "第二个等待者未登记")
                    cancelled.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await cancelled
                    await h.wait_until(
                        lambda: (h.obs_waiting and h.clock.listener_count() == 1),
                        "取消等待后时钟订阅未按登记清理")
                    self.assertEqual(h.app.manager.slots["c1"].waiters, set())
                    self.assertEqual(h.app.manager._orphan_waiters, {})

    async def test_pausing_full_read_and_appending_tail_never_commits_stale_reply(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            entered = threading.Event()
            release = threading.Event()
            state = {"blocked": False}

            with isolated_env(home):
                async with ReplayHarness(home) as h:
                    base_reader = h._probe_reader_class

                    class GatedReader(base_reader):
                        def read_full(self, step_index, main_row=None):
                            value = super().read_full(step_index, main_row)
                            if step_index == 1 and not state["blocked"]:
                                state["blocked"] = True
                                entered.set()
                                release.wait(3.0)
                            return value

                    h._probe_reader_class = GatedReader
                    prompt = "补读竞态任务"
                    task_id = await start_task(h, prompt)
                    append_main_rows(home, "c1", [make_user_input(0, prompt)])
                    append_full_rows(home, "c1", [make_user_input(0, prompt)])
                    await h.sync(task_id)
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)

                    old_reply = "旧回复正文，足够长用于补读截断测试。"
                    append_main_rows(home, "c1", [
                        make_truncated_row(make_reply(1, old_reply), k=6)])
                    append_full_rows(home, "c1", [make_reply(1, old_reply)])
                    h.app.manager.request_recheck(task_id)
                    try:
                        deadline = asyncio.get_running_loop().time() + 3.0
                        while not entered.is_set():
                            if asyncio.get_running_loop().time() > deadline:
                                self.fail("观察器未进入全文补读暂停")
                            await asyncio.sleep(0.005)
                        # 暂停在补读全文期间，主/全文记录末端追加新回复。
                        append_main_rows(home, "c1", [make_reply(2, "新回复正文")])
                        append_full_rows(home, "c1", [make_reply(2, "新回复正文")])
                    finally:
                        release.set()

                    await h.wait_until(
                        lambda: (h.app.manager.tasks[task_id].state == "completed"
                                 and h._slot_for(task_id) is None),
                        "补读被改写后任务未按新末端收敛")
                    done = await h.status(task_id)
                    self.assertEqual(done["state"], "completed")
                    self.assertEqual(done["reply_step"], 2)
                    self.assertEqual(done["result"]["text"], "新回复正文")
                    completed = [item for item in h.commits
                                 if item["task_id"] == task_id
                                 and item.get("state") == "completed"]
                    self.assertEqual(len(completed), 1)
                    self.assertEqual(completed[0].get("result_text"), "新回复正文")
                    self.assertNotIn(
                        old_reply,
                        [item.get("result_text") for item in h.commits])
                    self.assertEqual(h.read_full_steps.count(1) >= 1, True)
                    self.assertEqual(h.app.manager.active_task_count(), 0)

    async def test_truncated_background_start_after_early_stop_invalidates_old_stop(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home):
                async with ReplayHarness(home) as h:
                    prompt = "截断后台旧Stop"
                    task_id = await start_task(h, prompt)
                    append_main_rows(home, "c1", [make_user_input(0, prompt)])
                    append_full_rows(home, "c1", [make_user_input(0, prompt)])
                    await h.sync(task_id)
                    await h.stop(fully_idle=True)
                    # 旧 Stop 已收到后追加截断后台启动，全文暂缺。
                    append_main_rows(home, "c1", [
                        make_truncated_row(make_background_start("c1", 1), k=10)])
                    await h.sync(task_id)
                    # 补齐后台启动全文，并追加完成通知与末尾回复。
                    full_rows = [
                        make_background_start("c1", 1),
                        make_background_finish(2, "c1", 1),
                        make_reply(3, "后台后的回复"),
                    ]
                    main_rows = [
                        make_background_finish(2, "c1", 1),
                        make_reply(3, "后台后的回复"),
                    ]
                    append_full_rows(home, "c1", full_rows)
                    append_main_rows(home, "c1", main_rows)
                    await h.sync(task_id)
                    final = await h.finish_budget(task_id)
                    self.assertEqual((final["state"], final["reason"]),
                                     ("uncertain", "missing_stop"))
                    self.assertNotIn("result", final)
                    self.assertNotIn("reply_step", final)
                    self.assertIn("c1", h.app.manager.slots)
                    self.assertNotIn("completed", [
                        item.get("state") for item in h.commits
                        if item["task_id"] == task_id])

    async def test_observer_exception_wakes_waiters_keeps_slot_and_other_session_runs(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home):
                async with ReplayHarness(home) as h:
                    prompt = "异常任务"
                    task_id = await start_task(h, prompt)
                    append_main_rows(home, "c1", [make_user_input(0, prompt)])
                    append_full_rows(home, "c1", [make_user_input(0, prompt)])
                    await h.sync(task_id)
                    obs = h.current_obs
                    waiters = [
                        asyncio.create_task(tasks.wait_task(
                            h.app.manager, task_id, 30))
                        for _ in range(2)
                    ]
                    await h.wait_until(
                        lambda: len(h.app.manager.slots["c1"].waiters) == 2,
                        "等待者未登记")

                    async def boom(version):
                        raise RuntimeError("secret internal detail")

                    with self.assertLogs("observer", level="ERROR") as logs:
                        obs._read_cycle = boom
                        h.app.manager.request_recheck(task_id)
                        results = await asyncio.wait_for(
                            asyncio.gather(*waiters), 2.0)
                    self.assertIn("internal_error", "\n".join(logs.output))
                    self.assertNotIn("secret internal detail",
                                     "\n".join(logs.output))
                    for item in results:
                        self.assertEqual(item["wait_outcome"], "uncertain")
                        self.assertEqual((item["state"], item["reason"]),
                                         ("uncertain", "internal_error"))
                        self.assertNotIn("result", item)
                        self.assertNotIn("reply_step", item)
                    status = await h.status(task_id)
                    self.assertEqual((status["state"], status["reason"]),
                                     ("uncertain", "internal_error"))
                    self.assertIn("c1", h.app.manager.slots)
                    self.assertEqual(h.app.manager.reserved_result_bytes(), 0)
                    self.assertEqual(h.app.manager.result_bytes_used, 0)

                    # 另一会话可继续正常创建、观察与完成，不被异常会话阻塞。
                    async def create_other(project_id, prompt_text, *,
                                           environment_id, title, model):
                        from upstream import conversations
                        return conversations.WriteReceipt(
                            "created", "c2", None, True,
                            conversations.Conversation(
                                "c2", "p1", "w1", "RUN_STATE_IDLE", ()))

                    h.app._create = create_other
                    other_prompt = "另一会话任务"
                    other_id = await start_task(h, other_prompt)
                    other_rows = [
                        make_user_input(0, other_prompt),
                        make_reply(1, "另一会话完成"),
                    ]
                    append_main_rows(home, "c2", other_rows)
                    append_full_rows(home, "c2", other_rows)
                    await h.sync(other_id)
                    await h.stop(fully_idle=True, cid="c2")
                    await h.wait_until(
                        lambda: (h.app.manager.tasks[other_id].state == "completed"
                                 and h.app.manager.slots.get("c2") is None),
                        "另一会话未正常完成")
                    other_done = await h.status(other_id)
                    self.assertEqual(other_done["state"], "completed")
                    self.assertEqual(other_done["result"]["text"], "另一会话完成")
                    failed = await h.status(task_id)
                    self.assertEqual((failed["state"], failed["reason"]),
                                     ("uncertain", "internal_error"))
                    self.assertIn("c1", h.app.manager.slots)
                    self.assertIsNone(h.app.manager.slots.get("c2"))
                    self.assertEqual(h.app.manager.active_task_count(), 1)
                    self.assertEqual(h.app.manager.result_bytes_used,
                                     len("另一会话完成".encode("utf-8")))
                    self.assertEqual(h.app.manager.reserved_result_bytes(), 0)

    async def test_activity_source_exception_is_scrubbed_and_wakes_waiter(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            fail = asyncio.Event()

            class BrokenSource:
                async def next_activity(self):
                    await fail.wait()
                    raise RuntimeError("secret-source-detail")

            with isolated_env(home), self.assertLogs("observer", level="ERROR") as logs:
                async with ReplayHarness(
                        home,
                        activity_source_factory=lambda _r, _s, _i: BrokenSource()) as h:
                    task_id = await start_task(h, "异常源任务")
                    append_main_rows(home, "c1", [make_user_input(0, "异常源任务")])
                    append_full_rows(home, "c1", [make_user_input(0, "异常源任务")])
                    await h.sync(task_id)
                    waiter = asyncio.create_task(
                        tasks.wait_task(h.app.manager, task_id, 30))
                    await h.wait_until(
                        lambda: bool(h.app.manager.slots["c1"].waiters),
                        "异常源等待者未登记")
                    fail.set()
                    result = await asyncio.wait_for(waiter, 2.0)
                    self.assertEqual(result["wait_outcome"], "uncertain")
                    self.assertEqual((result["state"], result["reason"]),
                                     ("uncertain", "internal_error"))
                    self.assertNotIn("result", result)
                    output = "\n".join(logs.output)
                    self.assertIn("internal_error", output)
                    self.assertNotIn("secret-source-detail", output)
                    self.assertIn("c1", h.app.manager.slots)
                    self.assertEqual(h.app.manager.reserved_result_bytes(), 0)


if __name__ == "__main__":
    unittest.main()
