"""活动信号、停止收件箱与每会话异步观察循环。"""

from __future__ import annotations

import asyncio
import inspect
import logging
import time
from collections import deque
from dataclasses import dataclass, field, replace
from typing import Protocol

import limits
from hook import Stop, conversation_id
from observation.decision import Activity, Decision, EVENT_GAP, Evidence, decide
from observation.evidence import EvidenceState, StepTransition
from observation.scheduling import ObservationSchedule
from runtime.tasks import (
    KEEP,
    ObservationCommit,
    TERMINAL_TASK_STATES,
    wait_for_deadline,
)
from storage.records import needs_full_row
from storage.transcript import (
    Baseline,
    ClearWitness,
    TranscriptCursor,
    TranscriptError,
    cursor_from_baseline,
)

LOGGER = logging.getLogger("observer")

MAX_PENDING_EVENTS = limits.MAX_PENDING_EVENTS
MAX_SEEN_EVENTS = limits.MAX_SEEN_EVENTS


class ActivitySource(Protocol):
    async def next_activity(self) -> Activity: ...


class StopInbox:
    """每个观察窗口一个有界 FIFO；按到达顺序保留所有未消费信号，超限或时钟冲突报告 event_gap。"""

    def __init__(self, cid: str, *, started_ns: int | None = None,
                 clock=None):
        self.cid = conversation_id(cid)
        self._clock = time.monotonic_ns if clock is None else clock
        start = self._clock() if started_ns is None else started_ns
        if type(start) is not int or start < 0:
            raise ValueError("invalid window start time")
        self.started_ns = start
        self._pending: deque[Activity] = deque()
        self._seen: set[str] = set()
        self._last_ns = start
        self._gap = False
        self._ready = asyncio.Event()
        self.probe = None

    def report_gap(self) -> None:
        """外部创建窗口或本地收件箱出现缺口，丢弃不完整的一批信号。"""
        self._gap = True
        self._pending.clear()
        self._ready.set()

    def receive(self, stop: Stop) -> bool:
        """同步校验并放入一个窗口内的信号；返回是否入队。"""
        if (not isinstance(stop, Stop) or stop.conversation != self.cid
                or stop.event_id in self._seen):
            return False
        now = self._clock()
        if type(now) is not int or not self.started_ns < stop.started_ns <= now:
            return False
        if len(self._seen) >= MAX_SEEN_EVENTS:
            self.report_gap()
            return False
        self._seen.add(stop.event_id)
        if stop.started_ns <= self._last_ns or len(self._pending) >= MAX_PENDING_EVENTS:
            self.report_gap()
            return False
        self._last_ns = stop.started_ns
        snapshot = None
        probe = self.probe
        if callable(probe):
            try:
                snapshot = probe()
            except Exception:
                snapshot = None
        if not (isinstance(snapshot, tuple) and len(snapshot) == 4
                and all(type(part) is int for part in snapshot)):
            snapshot = None
        self._pending.append(Activity(stop.fully_idle, stop.reason,
                                      file_state=snapshot))
        self._ready.set()
        return True

    def has_signal(self) -> bool:
        return self._gap or bool(self._pending)

    def pop_nowait(self) -> Activity | None:
        if self._gap:
            self._gap = False
            self._pending.clear()
            self._ready.clear()
            return Activity(False, EVENT_GAP)
        if not self._pending:
            return None
        activity = self._pending.popleft()
        if not self._pending:
            self._ready.clear()
        return activity

    async def next_activity(self) -> Activity:
        """按顺序消费一次；等待被取消时不清空已排队的信号。"""
        while True:
            item = self.pop_nowait()
            if item is not None:
                return item
            self._ready.clear()
            await self._ready.wait()


@dataclass
class ObservationState:
    evidence: EvidenceState
    cursor: TranscriptCursor | None = None
    stops: list[Activity] = field(default_factory=list)
    observed_idle: bool = False
    tool_after_stop: bool = False
    execution_generation: int = 0
    target_mismatch: bool = False
    history_changed: bool = False
    transcript_missing: bool = False
    partial_line: bool = False
    full_witnesses: tuple = ()
    canceled_background: frozenset[str] = frozenset()
    cancel_boundary: int | None = None

    @property
    def pending(self) -> set[str]:
        # 保留 transcript 原始集合，取消消息失效或全文重算时可恢复占位。
        return self.evidence.pending - self.canceled_background

    @property
    def canceled_at_tail(self) -> bool:
        if not self.canceled_background or self.cancel_boundary != self.last_step:
            return False
        facts = self.evidence
        return (facts.reply_step == self.last_step
                or facts.last_notice_step == self.last_step
                or f"{facts.cid}/task-{self.last_step}" in self.canceled_background)

    def keep_after_cancel(self, stop: Activity) -> bool:
        if self.cancel_boundary is None or (
                stop.step is not None and stop.step > self.cancel_boundary):
            return True
        if not stop.fully_idle:
            return stop.reason not in (None, "NO_TOOL_CALL")
        # 人工插话已禁止交付，保留末轮 Stop 供 whole_session_clear 校验。
        return self.evidence.ambiguous_input or stop.reason != "NO_TOOL_CALL"

    def copy(self) -> "ObservationState":
        return replace(
            self,
            evidence=self.evidence.copy(),
            stops=list(self.stops),
        )

    @property
    def last_step(self) -> int:
        return self.cursor.last_step if self.cursor is not None else -1


@dataclass
class ReadCycle:
    """一次候选读取。只有占位版本仍匹配时才可提交。"""

    candidate: ObservationState
    version: int
    index_snapshot: tuple
    rows_new: bool = False
    invalid_rows: bool = False
    invalidate_at: int | None = None
    checked: bool = False
    stale: bool = False
    run_state: str | None = None
    target_error: str | None = None
    verified_target: tuple[str, str | None] | None = None

    @property
    def fresh_idle(self) -> bool:
        return self.checked and self.run_state == "RUN_STATE_IDLE"


class Observation:
    def __init__(self, manager, record, slot, source: ActivitySource, reader,
                 get_conversation, *, clock=None, backoff=None,
                 read_semaphore=None):
        self.manager = manager
        self.record = record
        self.slot = slot
        self.source = source
        self.reader = reader
        self.get_conversation = get_conversation
        self.read_semaphore = read_semaphore
        self.clock = manager.clock if clock is None else clock
        self.schedule = ObservationSchedule(self.clock, backoff)
        baseline = record.baseline if isinstance(record.baseline, Baseline) else None
        cursor = (cursor_from_baseline(baseline) if baseline is not None
                  else TranscriptCursor(record.conversation_id))
        last_step = baseline.last_step if baseline is not None else cursor.last_step
        initial_pending = frozenset(baseline.pending) if baseline is not None else frozenset()
        evidence = EvidenceState(
            record.conversation_id,
            input_matcher=lambda raw: self.manager.input_matches(self.record, raw),
            initial_pending=initial_pending,
            last_step=last_step,
        )
        self.state = ObservationState(evidence=evidence, cursor=cursor)
        # 与任务记录/占位身份绑定的不可逆目标冲突证据，不随候选游标或版本变化丢弃。
        self._target_conflict = False
        self._staged_stops: list[tuple[Activity, int | None]] = []
        # 仅 StopInbox 暴露该可选具名扩展点；只实现 next_activity 的来源不依赖它。
        if hasattr(source, "probe"):
            try:
                setattr(source, "probe", getattr(reader, "probe_identity", None))
            except Exception:
                pass
        self.event_gap = False
        self._source_error = False

    # ---------- 异步读取封装 ----------

    async def _reader_call(self, method, *args):
        if self.read_semaphore is None:
            return await asyncio.to_thread(method, *args)
        async with self.read_semaphore:
            return await asyncio.to_thread(method, *args)

    async def _getter_call(self):
        value = self.get_conversation(self.record.conversation_id)
        if inspect.isawaitable(value):
            return await value
        return value

    async def _read_full_row(self, row: dict):
        try:
            full = await self._reader_call(
                self.reader.read_full, row.get("step_index"), row)
        except TranscriptError as exc:
            code = "resource_limit" if exc.code == "resource_limit" else "result_incomplete"
            return None, code
        except Exception:
            return None, "result_incomplete"
        return full, None

    async def _verify_full_witnesses(self, exact: tuple, stored: tuple) -> bool:
        for witness in exact:
            try:
                value = await self._reader_call(
                    self.reader.verify_full_witness, witness)
            except Exception:
                return False
            if value is not True:
                return False
        pending = [witness for witness in stored if witness not in exact]
        if not pending:
            return True
        trusted: dict[int, str] = {}
        for witness in stored:
            pairs = witness.step_digests
            if not isinstance(pairs, tuple):
                continue
            for item in pairs:
                if (isinstance(item, tuple) and len(item) == 2
                        and type(item[0]) is int and isinstance(item[1], str)):
                    trusted[item[0]] = item[1]
        try:
            value = await self._reader_call(
                self.reader.verify_full_prefixes, pending, trusted)
        except Exception:
            return False
        return value is True

    def _discard_full_candidate(self, cand: ObservationState) -> None:
        """全文文件指纹失效时撤销全文推导事实并恢复原步骤待补项。"""
        cand.full_witnesses = ()
        cand.evidence.invalidate_full_events()

    def _drain_activities(self, *, explicit_boundary: int | None = None) -> None:
        for item in self.manager.take_activities(self.slot):
            if item.reason == EVENT_GAP:
                self.event_gap = True
            else:
                self._staged_stops.append((item, explicit_boundary))

    @staticmethod
    def _invalidate_stops(cand: ObservationState, *,
                          before_step: int | None = None) -> None:
        if before_step is None:
            cand.execution_generation += 1
            cand.stops.clear()
            cand.tool_after_stop = False
            return
        kept = [item for item in cand.stops
                if isinstance(item.step, int) and item.step >= before_step]
        if len(kept) == len(cand.stops):
            return
        cand.execution_generation += 1
        cand.stops = [replace(item, generation=cand.execution_generation)
                      for item in kept]
        if not kept:
            cand.tool_after_stop = False

    def _incorporate_staged_stops(self, cycle: ReadCycle, *, explicit: bool,
                                  after_rows: bool = False) -> None:
        cand = cycle.candidate
        for item, boundary in self._staged_stops:
            if (boundary is not None) != explicit:
                continue
            if explicit and (item.file_state is not None) != after_rows:
                continue
            step = boundary if explicit else cand.last_step
            if item.file_state is not None:
                step = cand.last_step
                cursor = cand.cursor
                matches = (isinstance(cursor, TranscriptCursor)
                           and item.file_state == (cursor.dev, cursor.ino,
                                                   cursor.size, cursor.mtime_ns))
                if not matches:
                    # 旧文件上的普通 Stop 不能跨过取消、新工具或新输入。
                    if cand.cancel_boundary is not None and item.reason == "NO_TOOL_CALL":
                        continue
                    if cycle.invalid_rows or (cycle.invalidate_at is not None
                                              and cycle.invalidate_at > self.state.last_step):
                        continue
            if not item.fully_idle:
                self._invalidate_stops(cand)
            elif item.reason == "NO_TOOL_CALL":
                cand.tool_after_stop = False
            cand.stops.append(replace(item, step=step, generation=cand.execution_generation))

    def _apply_transition(self, cycle: ReadCycle, transition: StepTransition) -> None:
        """新行和迟到全文共用同一条失效规则，保留跨版本重放所需的最晚边界。"""
        step = transition.invalidate_at
        if step is None:
            return
        if cycle.invalidate_at is None or step > cycle.invalidate_at:
            cycle.invalidate_at = step
        cand = cycle.candidate
        if transition.cause == "cancel":
            # 取消仅阻止旧文件上的 Stop 迁移，已收到的信号仍交给决策层。
            return
        if transition.cause == "tool":
            if not cand.stops:
                return
            boundary = cand.stops[-1].step
            if boundary is not None and step <= boundary:
                return
            self._invalidate_stops(cand, before_step=step)
            if not cand.stops:
                cand.tool_after_stop = True
        else:
            self._invalidate_stops(cand, before_step=step)

    async def _apply_rows(self, cycle: ReadCycle, rows: list[dict]) -> None:
        cand = cycle.candidate
        facts = cand.evidence
        cycle.rows_new = bool(rows)
        for row in rows:
            step = row.get("step_index") if isinstance(row, dict) else None
            if type(step) is not int or step != facts.last_step + 1:
                cand.history_changed = cycle.invalid_rows = True
                break
            full, error = (await self._read_full_row(row) if needs_full_row(row)
                           else (None, None))
            self._apply_transition(cycle, facts.apply_row(row, resolved=full, error=error))

        facts.advance_boundary(cand.last_step)
        for item in facts.pending_reads():
            full, error = await self._read_full_row(item.row)
            transition = facts.resolve_pending(item, full, error)
            self._apply_transition(cycle, transition)
            cycle.rows_new |= transition.changed

    async def _check_conversation(self, cycle: ReadCycle) -> None:
        cand = cycle.candidate
        cycle.checked = self.schedule.needs_conversation(
            self.state, cand, cycle.version, self.record.state)
        if not cycle.checked:
            cycle.run_state = self.record.run_state
            return
        try:
            conversation = await self._getter_call()
        except Exception as exc:
            code = getattr(exc, "code", None)
            if code in ("target_unavailable", "target_unverified"):
                cycle.target_error = code
            else:
                cycle.stale = True
            return
        if conversation is None:
            return
        cycle.run_state = getattr(conversation, "run_state", None)
        conv_cid = getattr(conversation, "conversation_id", None)
        conv_project = getattr(conversation, "project_id", None)
        conv_env = getattr(conversation, "environment_id", None)
        expected_project = self.record.project_id
        expected_env = self.record.environment_id
        unverified_start = self.record.project_id is None and self.record.op == "start"
        if unverified_start:
            expected_project = self.record.requested_project_id
            expected_env = self.record.requested_environment_id
        mismatch = (conv_cid != self.record.conversation_id
                    or (expected_project is not None
                        and (conv_project != expected_project
                             or conv_env != expected_env)))
        if mismatch:
            cand.target_mismatch = True
            self._target_conflict = True
        elif unverified_start:
            cycle.verified_target = (conv_project, conv_env)
        if cycle.run_state in ("RUN_STATE_RUNNING", "RUN_STATE_CANCELLING"):
            if cand.observed_idle and cand.tool_after_stop and cand.stops:
                self._invalidate_stops(cand)
        if cycle.fresh_idle:
            cand.observed_idle = True

    async def _cursor_stable(self, cand: ObservationState) -> bool:
        try:
            return await self._reader_call(self.reader.verify_cursor, cand.cursor)
        except Exception:
            return False

    async def _read_cycle(self, version: int) -> ReadCycle | None:
        fulltext = self.reader.fulltext
        cand = self.state.copy()
        cycle = ReadCycle(cand, version, fulltext.capture_full_index())
        fulltext.reset_full_witnesses()
        self._incorporate_staged_stops(cycle, explicit=True)
        try:
            result = await self._reader_call(self.reader.refresh, self.state.cursor)
        except TranscriptError as exc:
            if exc.code == "resource_limit":
                cand.evidence.sticky_resource_limit = True
            else:
                cand.history_changed = True
            result = None
        except Exception:
            cand.history_changed = True
            result = None
        has_cursor = result is not None and not result.missing
        if result is not None:
            cand.transcript_missing = result.missing
        cand.partial_line = has_cursor and not result.complete
        if has_cursor:
            cand.cursor = result.cursor
            await self._apply_rows(cycle, result.rows)
            if not await self._cursor_stable(cand):
                fulltext.restore_full_index(cycle.index_snapshot)
                return None

        pending = cand.evidence.pending
        cand.canceled_background = (
            await self._reader_call(self.reader.background_cancellations, pending)
            if pending else frozenset())
        new_cancel = cand.canceled_background - self.state.canceled_background
        await self._check_conversation(cycle)
        for explicit in (False, True):
            self._incorporate_staged_stops(cycle, explicit=explicit, after_rows=True)
        if new_cancel:
            # 同批读到的回复也可能是取消前的进度，迟到的普通 Stop 同样受此边界约束。
            cand.cancel_boundary = cand.last_step
        if cand.cancel_boundary is not None:
            cand.stops = [s for s in cand.stops if cand.keep_after_cancel(s)]
        current_witnesses = fulltext.full_witnesses()
        if current_witnesses:
            cand.full_witnesses = tuple(dict.fromkeys(cand.full_witnesses + current_witnesses))
        if not await self._verify_full_witnesses(current_witnesses, cand.full_witnesses):
            self._discard_full_candidate(cand)
            fulltext.restore_full_index(cycle.index_snapshot)
        if cycle.checked and cand.canceled_background:
            confirmed = await self._reader_call(
                self.reader.background_cancellations, cand.evidence.pending)
            if confirmed != cand.canceled_background:
                fulltext.restore_full_index(cycle.index_snapshot)
                return None
        if has_cursor and not await self._cursor_stable(cand):
            fulltext.restore_full_index(cycle.index_snapshot)
            return None
        return cycle

    # ---------- 决策输入与同步提交 ----------

    def _observed_models(self, cand: ObservationState) -> list[str]:
        facts = cand.evidence
        if facts.input_step is None:
            return []
        return [model for step, model in facts.model_steps if step >= facts.input_step]

    def _evidence(self, cycle: ReadCycle, *, budget_failed: bool,
                  observed_mismatch: bool) -> Evidence:
        cand = cycle.candidate
        record = self.record
        facts = cand.evidence
        terminal = record.state in TERMINAL_TASK_STATES
        stops = [item for item in cand.stops
                 if item.generation is None
                 or item.generation == cand.execution_generation]
        reply_nonempty = (facts.reply_step is not None
                          and (facts.reply_text is not None
                               or facts.sensitive_result))
        return Evidence(
            terminal_state=record.state if terminal else None,
            terminal_reason=record.reason if terminal else None,
            current_state=record.state,
            delivery=record.delivery,
            reason=record.reason,
            target_mismatch=observed_mismatch or record.reason == "target_mismatch",
            target_error=cycle.target_error,
            stale=cycle.stale,
            ambiguous_input=facts.ambiguous_input,
            ambiguous_closed=(
                not facts.ambiguous_input
                or (facts.last_ambiguous_step is not None
                    and cand.last_step > facts.last_ambiguous_step)),
            history_changed=cand.history_changed or facts.history_changed,
            event_gap=self.event_gap,
            input_step=facts.input_step,
            input_unverified=facts.input_unverified,
            run_state=cycle.run_state,
            fresh_idle=cycle.fresh_idle,
            pending_background=len(cand.pending),
            background_canceled=cand.canceled_at_tail,
            background_unknown=facts.background_unknown,
            stops=tuple(stops),
            reply_step=facts.reply_step,
            reply_nonempty=reply_nonempty,
            reply_has_tools=False,
            last_step=cand.last_step,
            last_notice_step=facts.last_notice_step,
            canceled_step=facts.last_canceled_step,
            canceled_continued=facts.after_canceled_activity,
            partial_line=cand.partial_line,
            transcript_missing=cand.transcript_missing,
            result_incomplete=facts.result_incomplete,
            resource_limit=bool(facts.resource_limit or budget_failed),
            sensitive_result=facts.sensitive_result,
        )

    def _model_fields(self, cand: ObservationState, *, allowed: bool, stale: bool):
        facts = cand.evidence
        if stale:
            observed_models = list(self.record.observed_models)
        else:
            observed_models = (
                self._observed_models(cand) if allowed else [])
        actual_model = self.record.actual_model if stale else None
        if (allowed and not stale
                and facts.reply_step is not None
                and facts.input_step is not None
                and facts.reply_step == cand.last_step
                and not facts.ambiguous_input):
            actual_model = facts.reply_model
        warnings = [w for w in self.record.warnings if w != "model_mismatch"]
        if (actual_model is not None and self.record.requested_model
                and actual_model != self.record.requested_model):
            warnings.append("model_mismatch")

        return actual_model, observed_models, warnings

    def _build_commit(self, cycle: ReadCycle, evidence: Evidence,
                      decision: Decision) -> ObservationCommit | None:
        cand = cycle.candidate
        facts = cand.evidence
        terminal = evidence.terminal_state is not None
        receipt_pending = evidence.delivery is None and not terminal
        target_blocked = evidence.target_mismatch or bool(
            cycle.target_error and not receipt_pending and not cycle.stale and not terminal)
        actual_model, observed_models, warnings = self._model_fields(
            cand, allowed=not (receipt_pending or target_blocked or evidence.history_changed),
            stale=cycle.stale)
        verified_target = None if cycle.stale else cycle.verified_target
        deliver = (decision.state == "completed" and facts.reply_text is not None
                   and facts.reply_step is not None
                   and decision.candidate_reply_step == facts.reply_step)
        release = decision.release_slot
        pending = cand.pending
        # 目标冲突清空已发布的步骤。其他缺失或歧义保留已核实的边界。
        input_step = KEEP
        if target_blocked:
            input_step = None
        elif not (facts.ambiguous_input or evidence.history_changed) and facts.input_step is not None:
            input_step = facts.input_step
        needs_commit = (
            release
            or decision.state != self.record.state
            or decision.reason != self.record.reason
            or decision.delivery != self.record.delivery
            or (input_step is not KEEP and self.record.input_step != input_step
                and not (target_blocked and terminal))
            or actual_model != self.record.actual_model
            or observed_models != self.record.observed_models
            or warnings != self.record.warnings
            or self.record.pending_background != len(pending)
            or (verified_target is not None and self.record.project_id is None)
            or self.slot.background != pending
            or self.slot.last_notice_step != facts.last_notice_step
            or self.slot.activity != decision.activity
            or self.record.run_state != cycle.run_state
            or self.record.stale != cycle.stale
            or self.state.execution_generation != cand.execution_generation
            or self.state.stops != cand.stops
            or cycle.rows_new
        )
        if not needs_commit:
            return None
        clear_boundary = KEEP
        if (release and decision.activity == "clear"
                and isinstance(cand.cursor, TranscriptCursor)):
            clear_boundary = ClearWitness(
                conversation_id=self.record.conversation_id,
                project_id=self.record.project_id,
                environment_id=self.record.environment_id,
                cursor=cand.cursor,
                full_witnesses=cand.full_witnesses,
                ending=decision.reason or decision.state,
            )
        if (actual_model is None and decision.state != "uncertain"
                and decision.state not in TERMINAL_TASK_STATES):
            actual_model = KEEP
        return ObservationCommit(
            state=decision.state,
            reason=decision.reason,
            activity=decision.activity,
            delivery=decision.delivery,
            input_step=input_step,
            reply_step=facts.reply_step if deliver else KEEP,
            result_text=facts.reply_text if deliver else KEEP,
            observed_models=tuple(observed_models),
            actual_model=actual_model,
            warnings=tuple(warnings),
            pending_background=len(pending),
            verified_target=verified_target if verified_target is not None else KEEP,
            background=frozenset(pending),
            last_notice_step=facts.last_notice_step,
            run_state=(cycle.run_state if cycle.run_state is not None else KEEP),
            stale=cycle.stale,
            release=release,
            clear_witness=clear_boundary,
            slot_version=cycle.version,
        )

    def _discard_superseded(self, cycle: ReadCycle | None) -> None:
        boundary = self.state.last_step
        if cycle is not None:
            self.reader.fulltext.restore_full_index(cycle.index_snapshot)
            boundary = cycle.candidate.last_step
        self._staged_stops = [
            (item, boundary if step is None else step)
            for item, step in self._staged_stops
        ]
        self._drain_activities(explicit_boundary=boundary)

    def _active(self) -> bool:
        return (not self.manager.closing
                and self.manager.slots.get(self.record.conversation_id) is self.slot)

    async def _wait_change(self, deadline_clock: float) -> str:
        if self.slot.wake.is_set():
            return "event"
        return await wait_for_deadline(self.clock, deadline_clock, self.slot.wake)

    async def _pump_source(self) -> None:
        try:
            while True:
                activity = await self.source.next_activity()
                if not isinstance(activity, Activity):
                    activity = Activity(False, EVENT_GAP)
                if not self.manager.record_activity(self.slot, activity):
                    return
        except asyncio.CancelledError:
            raise
        except Exception:
            LOGGER.error("activity source failed code=internal_error")
            self._source_error = True
            self.slot.wake.set()

    async def _loop(self) -> None:
        while self._active():
            self.slot.wake.clear()
            self._drain_activities()
            version = self.slot.version
            cycle = await self._read_cycle(version)
            if not self._active():
                return
            if self._source_error:
                raise RuntimeError("activity source failed")
            if self.slot.version != version:
                self._discard_superseded(cycle)
                continue
            if cycle is None:
                continue

            # 没有新事实时保留原复查期限，绝不用旧 IDLE 重新结算。
            cand = cycle.candidate
            if cycle.checked or cand != self.state:
                facts = cand.evidence
                observed_mismatch = cand.target_mismatch or self._target_conflict
                budget_failed = (
                    facts.reply_step is not None and facts.reply_text is not None
                    and not self.manager.result_budget_ok(
                        self.record.task_id, len(facts.reply_text.encode("utf-8"))))
                evidence = self._evidence(cycle, budget_failed=budget_failed,
                                          observed_mismatch=observed_mismatch)
                policy = self.schedule.policy(
                    cand, evidence, observed_mismatch=observed_mismatch,
                    budget_failed=budget_failed)
                decision = decide(evidence, policy)
                commit = self._build_commit(cycle, evidence, decision)
                self.state = cand
                self._staged_stops = []
                if commit is not None:
                    self.manager.commit_observation(self.record, self.slot, commit)
                if decision.release_slot:
                    return
                self.schedule.update(decision, version=self.slot.version,
                                     checked=cycle.checked, stale=cycle.stale)

            outcome = await self._wait_change(self.schedule.deadline())
            self.schedule.on_wake(outcome)

    async def run(self) -> None:
        pump = asyncio.create_task(
            self._pump_source(), name=f"activity-{self.record.conversation_id}")
        try:
            await self._loop()
        except asyncio.CancelledError:
            raise
        except Exception:
            LOGGER.error("observation failed code=internal_error")
            try:
                self.manager.fail_observation(self.record, self.slot)
            except Exception:
                LOGGER.error("observation failure commit code=internal_error")
        finally:
            if not pump.done():
                pump.cancel()
            await asyncio.gather(pump, return_exceptions=True)
