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
from decision import (
    EVENT_GAP,
    RECHECK_CANCEL,
    RECHECK_MISSING,
    RECHECK_UNKNOWN,
    Activity,
    DecisionPolicy,
    Evidence,
    decide,
)
from evidence import EvidenceState
from records import needs_full_row
from hook import Stop
from tasks import (
    KEEP,
    ObservationCommit,
    TERMINAL_TASK_STATES,
    wait_for_deadline,
)
from transcript import (
    Baseline,
    ClearWitness,
    TranscriptCursor,
    TranscriptError,
    cursor_from_baseline,
)

LOGGER = logging.getLogger(__name__)
MAX_MISSING_CHECKS = len(limits.VERIFY_BACKOFF)

MAX_PENDING_EVENTS = limits.MAX_PENDING_EVENTS
MAX_SEEN_EVENTS = limits.MAX_SEEN_EVENTS


class ActivitySource(Protocol):
    async def next_activity(self) -> Activity: ...


class StopInbox:
    """每个观察窗口一个有界 FIFO；按到达顺序保留所有未消费信号，超限或时钟冲突报告 event_gap。"""

    def __init__(self, cid: str, *, started_ns: int | None = None,
                 clock=None):
        from hook import conversation_id
        self.cid = conversation_id(cid)
        self._clock = (lambda: time.monotonic_ns()) if clock is None else clock
        start = self._clock() if started_ns is None else started_ns
        if type(start) is not int or start < 0:
            raise ValueError("invalid window start time")
        self.started_ns = start
        self._pending: deque[Activity] = deque()
        self._seen: set[str] = set()
        self._last_ns: int | None = None
        self._gap = False
        self._ready = asyncio.Event()
        self.probe = None

    def _mark_gap(self) -> None:
        self._gap = True
        self._pending.clear()
        self._ready.set()

    def report_gap(self) -> None:
        """由创建窗口溢出等外部原因显式报告事件缺口。"""
        self._mark_gap()

    def receive(self, stop: Stop) -> bool:
        """同步校验并放入一个窗口内的信号；返回是否入队。"""
        if not isinstance(stop, Stop):
            return False
        if stop.conversation != self.cid:
            return False
        if stop.root and stop.root != stop.conversation:
            return False
        if stop.event_id in self._seen:
            return False
        now = self._clock()
        if type(now) is not int:
            return False
        if stop.started_ns > now or stop.started_ns <= self.started_ns:
            return False
        if len(self._seen) >= MAX_SEEN_EVENTS:
            self._mark_gap()
            return False
        self._seen.add(stop.event_id)
        if self._last_ns is not None and stop.started_ns <= self._last_ns:
            self._mark_gap()
            return False
        if len(self._pending) >= MAX_PENDING_EVENTS:
            self._mark_gap()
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
        if not self._pending and not self._gap:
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
            full_witnesses=tuple(self.full_witnesses),
        )

    @property
    def last_step(self) -> int:
        return self.cursor.last_step if self.cursor is not None else -1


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
        self.poll_backoff = limits.POLL_BACKOFF if backoff is None else tuple(backoff)
        self.verify_backoff = limits.VERIFY_BACKOFF if backoff is None else tuple(backoff)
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
        self.retries_done = 0
        self.retry_at: float | None = None
        self.last_stamp = None
        self.poll_count = 0
        self.observed_version = None
        self.check_at = self.clock()
        self.recheck = None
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
        witnesses = tuple(stored)
        witnesses += tuple(witness for witness in exact if witness not in witnesses)
        trusted: dict[int, str] = {}
        for witness in witnesses:
            pairs = witness.step_digests
            if not isinstance(pairs, tuple):
                continue
            for item in pairs:
                if (isinstance(item, tuple) and len(item) == 2
                        and type(item[0]) is int and isinstance(item[1], str)):
                    trusted[item[0]] = item[1]
        pending = [witness for witness in stored if witness not in exact]
        if not pending:
            return True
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

    @staticmethod
    def _rows_invalidate_stop_after(rows: list[dict], boundary: int | None,
                                    row_invalidation: tuple[int | None, bool] | None) -> bool:
        # (最大失效步骤, 是否因行结构异常无条件失效)
        max_step, always_invalidate = row_invalidation or (None, False)
        if always_invalidate:
            return True
        if not isinstance(boundary, int):
            return bool(rows)
        return max_step is not None and max_step > boundary

    def _incorporate_staged_stops(self, cand: ObservationState, *,
                                  explicit: bool,
                                  after_rows: bool = False,
                                  rows: list[dict] | None = None,
                                  base_step: int | None = None,
                                  row_invalidation: tuple[int | None, bool] | None = None) -> None:
        for item, boundary in self._staged_stops:
            if (boundary is not None) != explicit:
                continue
            if explicit:
                deferred = item.file_state is not None
                if deferred != after_rows:
                    continue
            if item.file_state is not None:
                cursor = cand.cursor
                matches = (isinstance(cursor, TranscriptCursor)
                           and item.file_state == (cursor.dev, cursor.ino,
                                                   cursor.size, cursor.mtime_ns))
                step = cand.last_step
                if not matches:
                    # 取消后不能把旧文件上的普通 Stop 移到新回复所在的步骤。
                    if cand.cancel_boundary is not None and item.reason == "NO_TOOL_CALL":
                        continue
                    old_step = (base_step if base_step is not None
                                else (boundary if explicit else cand.last_step))
                    if self._rows_invalidate_stop_after(
                            rows or [], old_step, row_invalidation):
                        continue
            else:
                step = boundary if explicit else cand.last_step
            if not item.fully_idle:
                self._invalidate_stops(cand)
                item = replace(
                    item, step=step,
                    generation=cand.execution_generation)
            else:
                item = replace(
                    item, step=step,
                    generation=cand.execution_generation)
                if item.reason == "NO_TOOL_CALL":
                    cand.tool_after_stop = False
            cand.stops.append(item)

    def _apply_transition(self, cand: ObservationState,
                          transition) -> None:
        if transition is None:
            return
        if transition.stop_invalidation_step is not None:
            self._invalidate_stops(
                cand, before_step=transition.stop_invalidation_step)
        event = transition.event
        if event is None:
            return
        if event.kind == "reply_tool":
            if cand.stops:
                boundary = cand.stops[-1].step
                if boundary is None or event.step > boundary:
                    self._invalidate_stops(cand, before_step=event.step)
                    if not cand.stops:
                        cand.tool_after_stop = True

    async def _apply_rows(self, cand: ObservationState,
                          rows: list[dict]) -> tuple[int | None, bool]:
        previous = self.state.last_step
        max_invalidation: int | None = None

        def mark(step: int) -> None:
            nonlocal max_invalidation
            if max_invalidation is None or step > max_invalidation:
                max_invalidation = step

        for row in rows:
            if not isinstance(row, dict):
                cand.history_changed = True
                return max_invalidation, True
            idx = row.get("step_index")
            if type(idx) is not int or idx != previous + 1:
                cand.history_changed = True
                return max_invalidation, True
            previous = idx
            if needs_full_row(row):
                full, error = await self._read_full_row(row)
                if error is not None:
                    transition = cand.evidence.apply_full_error(row, error)
                else:
                    transition = cand.evidence.apply_row(row, resolved=full)
            else:
                transition = cand.evidence.apply_row(row)
            if transition.stop_invalidation_step is not None:
                mark(transition.stop_invalidation_step)
            event = transition.event
            if event is not None and event.kind in ("reply_tool", "canceled"):
                mark(idx)
            self._apply_transition(cand, transition)
        return max_invalidation, False

    @staticmethod
    def _pending_still(evidence: EvidenceState, kind: str, step: int) -> bool:
        mapping = {
            "input": evidence.input_unresolved,
            "reply": evidence.reply_unresolved,
            "background": evidence.background_unresolved,
            "notice": evidence.notice_unresolved,
        }
        return step in mapping.get(kind, {})

    async def _resolve_pending(self, cand: ObservationState) -> tuple[bool, int | None]:
        changed = False
        max_invalidation: int | None = None
        for item in cand.evidence.pending_reads():
            if not self._pending_still(cand.evidence, item.kind, item.step):
                continue
            full, error = await self._read_full_row(item.row)
            if error is not None:
                transition = cand.evidence.apply_pending_error(
                    item.kind, item.step, error)
            else:
                transition = cand.evidence.apply_resolved_pending(
                    item.kind, item.step, full)
            if transition.stop_invalidation_step is not None:
                if (max_invalidation is None
                        or transition.stop_invalidation_step > max_invalidation):
                    max_invalidation = transition.stop_invalidation_step
            event = transition.event
            if event is not None and event.kind == "reply_tool":
                if max_invalidation is None or item.step > max_invalidation:
                    max_invalidation = item.step
            self._apply_transition(cand, transition)
            changed = changed or transition.changed
        return changed, max_invalidation

    def _needs_conversation(self, cand: ObservationState, version: int) -> bool:
        now = self.clock()
        # 外部回执和活动都会改变版本，普通 status / wait 只唤醒。
        if (version != self.observed_version
                or now >= self.check_at
                or (self.retry_at is not None and now >= self.retry_at)):
            return True
        if self.record.state != "running":
            return cand != self.state
        before, after = self.state.evidence, cand.evidence
        # 已确认运行中的普通工具进展只更新本地事实。
        return (after.latest_input_step != before.latest_input_step
                or cand.canceled_background != self.state.canceled_background
                or after.last_notice_step != before.last_notice_step
                or after.last_canceled_step != before.last_canceled_step
                or (after.reply_step is not None and after.reply_step != before.reply_step)
                or after.result_incomplete != before.result_incomplete
                or cand.partial_line != self.state.partial_line
                or cand.transcript_missing != self.state.transcript_missing)

    async def _read_cycle(self, version: int):
        index_snapshot = self.reader.fulltext.capture_full_index()
        self.reader.fulltext.reset_full_witnesses()
        cand = self.state.copy()
        base_step = self.state.last_step
        self._incorporate_staged_stops(cand, explicit=True)
        rows_new = False
        cycle_rows: list[dict] = []
        row_invalidation: tuple[int | None, bool] = (None, False)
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
        if result is not None:
            cand.transcript_missing = result.missing
            complete = result.complete
            cand.partial_line = not complete and not cand.transcript_missing
            if not cand.transcript_missing:
                cand.cursor = result.cursor
                rows = list(result.rows)
                cycle_rows = rows
                rows_new = bool(rows)
                row_invalidation = await self._apply_rows(cand, rows)
                cand.evidence.advance_boundary(cand.cursor.last_step)
                resolved, resolved_invalidation = await self._resolve_pending(cand)
                rows_new = rows_new or resolved
                if resolved_invalidation is not None:
                    max_invalidation, unbounded = row_invalidation
                    if max_invalidation is None or resolved_invalidation > max_invalidation:
                        max_invalidation = resolved_invalidation
                    row_invalidation = (max_invalidation, unbounded)
                try:
                    verified = await self._reader_call(
                        self.reader.verify_cursor, cand.cursor)
                except Exception:
                    verified = False
                if not verified:
                    self.reader.fulltext.restore_full_index(index_snapshot)
                    return None
        else:
            cand.partial_line = False

        pending = cand.evidence.pending
        cand.canceled_background = (
            await self._reader_call(self.reader.background_cancellations, pending)
            if pending else frozenset())
        new_cancel = cand.canceled_background - self.state.canceled_background
        conversation = None
        stale = False
        target_error = None
        checked = self._needs_conversation(cand, version)
        run_state = None if checked else self.record.run_state
        fresh_idle = False
        verified_target = None
        if checked:
            try:
                conversation = await self._getter_call()
            except Exception as exc:
                code = getattr(exc, "code", None)
                if code in ("target_unavailable", "target_unverified"):
                    target_error = code
                else:
                    stale = True
        if conversation is not None:
            run_state = getattr(conversation, "run_state", None)
            fresh_idle = run_state == "RUN_STATE_IDLE"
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
                verified_target = (conv_project, conv_env)
        if checked and run_state in ("RUN_STATE_RUNNING", "RUN_STATE_CANCELLING"):
            if cand.observed_idle and cand.tool_after_stop and cand.stops:
                self._invalidate_stops(cand)
        if fresh_idle:
            cand.observed_idle = True
        self._incorporate_staged_stops(
            cand, explicit=False, after_rows=True,
            rows=cycle_rows, base_step=base_step,
            row_invalidation=row_invalidation)
        self._incorporate_staged_stops(
            cand, explicit=True, after_rows=True,
            rows=cycle_rows, base_step=base_step,
            row_invalidation=row_invalidation)
        if new_cancel:
            # 同批读到的回复也可能是取消前的进度，迟到的普通 Stop 同样受此边界约束。
            cand.cancel_boundary = cand.last_step
        if cand.cancel_boundary is not None:
            cand.stops = [s for s in cand.stops if cand.keep_after_cancel(s)]
        current_witnesses = tuple(self.reader.fulltext.full_witnesses())
        if current_witnesses:
            merged = list(cand.full_witnesses)
            for witness in current_witnesses:
                if witness not in merged:
                    merged.append(witness)
            cand.full_witnesses = tuple(merged)
        if not await self._verify_full_witnesses(
                current_witnesses, tuple(cand.full_witnesses)):
            self._discard_full_candidate(cand)
            self.reader.fulltext.restore_full_index(index_snapshot)
        if checked and cand.canceled_background:
            confirmed = await self._reader_call(
                self.reader.background_cancellations, cand.evidence.pending)
            if confirmed != cand.canceled_background:
                self.reader.fulltext.restore_full_index(index_snapshot)
                return None
        if result is not None and not cand.transcript_missing:
            try:
                verified = await self._reader_call(
                    self.reader.verify_cursor, cand.cursor)
            except Exception:
                verified = False
            if not verified:
                self.reader.fulltext.restore_full_index(index_snapshot)
                return None
        return {
            "candidate": cand,
            "run_state": run_state,
            "fresh_idle": fresh_idle,
            "stale": stale,
            "target_error": target_error,
            "rows_new": rows_new,
            "checked": checked,
            "verified_target": verified_target,
            "version": version,
            "full_witnesses": tuple(cand.full_witnesses),
            "index_snapshot": index_snapshot,
        }

    # ---------- 证据与调度 ----------

    def _observed_models(self, cand: ObservationState) -> list[str]:
        facts = cand.evidence
        if facts.input_step is None:
            return []
        models: list[str] = []
        for step, model in facts.model_steps:
            if step >= facts.input_step and model not in models:
                models.append(model)
        return models

    def _evidence(self, cand: ObservationState, *, run_state: str | None,
                  fresh_idle: bool, budget_failed: bool,
                  target_error: str | None, stale: bool,
                  target_mismatch: bool, history_changed: bool) -> Evidence:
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
            target_mismatch=target_mismatch,
            target_error=target_error,
            stale=stale,
            ambiguous_input=facts.ambiguous_input,
            ambiguous_closed=(
                not facts.ambiguous_input
                or (facts.last_ambiguous_step is not None
                    and cand.last_step > facts.last_ambiguous_step)),
            history_changed=history_changed,
            event_gap=self.event_gap,
            input_step=facts.input_step,
            input_unverified=facts.input_unverified,
            run_state=run_state,
            fresh_idle=fresh_idle,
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

    def _stamp(self, cand: ObservationState, run_state: str | None,
               budget_failed: bool, *,
               observed_mismatch: bool, history_invalid: bool) -> tuple:
        facts = cand.evidence
        return (
            cand.last_step,
            tuple((item.fully_idle, item.reason, item.step, item.generation)
                  for item in cand.stops),
            cand.execution_generation,
            cand.observed_idle,
            cand.tool_after_stop,
            self.event_gap,
            facts.input_step,
            facts.input_first_seen,
            facts.input_unverified,
            facts.ambiguous_input,
            facts.last_ambiguous_step,
            facts.first_input_mismatch,
            observed_mismatch,
            history_invalid,
            cand.transcript_missing,
            cand.partial_line,
            facts.background_unknown,
            tuple(sorted(facts.pending)),
            cand.canceled_background,
            cand.cancel_boundary,
            facts.last_notice_step,
            tuple(sorted(facts.notice_unresolved)),
            tuple(sorted(facts.background_unresolved)),
            tuple(sorted(facts.input_unresolved)),
            tuple(sorted(facts.reply_unresolved)),
            facts.reply_step,
            facts.reply_model,
            facts.sensitive_result,
            facts.resource_limit,
            facts.notice_limit,
            facts.result_incomplete,
            facts.last_canceled_step,
            facts.after_canceled_activity,
            run_state,
            budget_failed,
            facts.history_changed,
        )

    async def _wait_change(self, deadline_clock: float) -> str:
        if self.slot.wake.is_set():
            return "event"
        return await wait_for_deadline(self.clock, deadline_clock, self.slot.wake)

    async def _wait_next(self) -> None:
        index = (-1 if self.recheck == RECHECK_UNKNOWN
                 else min(self.poll_count, len(self.poll_backoff) - 1))
        deadline = (self.retry_at if self.retry_at is not None
                    else self.clock() + self.poll_backoff[index])
        # 连续本地进展也不能推迟上游状态核验。
        outcome = await self._wait_change(min(deadline, self.check_at))
        if outcome == "time" and self.retry_at is None:
            self.poll_count += 1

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
        while True:
            if self.manager.closing:
                return
            if self.manager.slots.get(self.record.conversation_id) is not self.slot:
                return
            self.slot.wake.clear()
            self._drain_activities()
            version = self.slot.version
            result = await self._read_cycle(version)
            if self.manager.closing:
                return
            if self.manager.slots.get(self.record.conversation_id) is not self.slot:
                return
            if self._source_error:
                raise RuntimeError("activity source failed")
            if self.slot.version != version:
                if isinstance(result, dict):
                    snapshot = result.get("index_snapshot")
                    if snapshot is not None:
                        self.reader.fulltext.restore_full_index(snapshot)
                boundary = self.state.last_step
                if isinstance(result, dict):
                    candidate = result.get("candidate")
                    if isinstance(candidate, ObservationState):
                        boundary = candidate.last_step
                if self._staged_stops:
                    self._staged_stops = [
                        (item, boundary if item_boundary is None else item_boundary)
                        for item, item_boundary in self._staged_stops
                    ]
                self._drain_activities(explicit_boundary=boundary)
                continue
            if result is None:
                continue
            cand: ObservationState = result["candidate"]
            if not result["checked"] and cand == self.state:
                # 没有新事实，保留上次决策和原复查期限，绝不用旧 IDLE 重新结算。
                await self._wait_next()
                continue
            run_state = result["run_state"]
            fresh_idle = result["fresh_idle"]
            stale = result["stale"]
            target_error = result.get("target_error")
            rows_new = result["rows_new"]
            verified_target = result.get("verified_target")
            witness_snapshot = result.get("full_witnesses", ())
            if stale:
                verified_target = None

            facts = cand.evidence
            receipt_pending = (self.record.delivery is None
                               and self.record.state not in TERMINAL_TASK_STATES)
            history_invalid = bool(cand.history_changed or facts.history_changed)
            observed_mismatch = bool(cand.target_mismatch or self._target_conflict)
            target_mismatch = bool(
                observed_mismatch or self.record.reason == "target_mismatch")
            confirmed_target_failure = bool(
                target_error and not receipt_pending and not stale
                and self.record.state not in TERMINAL_TASK_STATES)
            target_blocked = bool(target_mismatch or confirmed_target_failure)
            budget_failed = bool(
                facts.reply_step is not None and facts.reply_text is not None
                and not self.manager.result_budget_ok(
                    self.record.task_id,
                    len(facts.reply_text.encode("utf-8"))))
            stamp = self._stamp(
                cand, run_state, budget_failed,
                observed_mismatch=observed_mismatch,
                history_invalid=history_invalid)
            if (stamp, self.record.delivery) != self.last_stamp:
                self.retries_done = 0
                self.retry_at = None
                self.poll_count = 0
            if self.retry_at is not None and self.clock() >= self.retry_at:
                self.retries_done += 1
                self.retry_at = None

            policy = DecisionPolicy(
                retry_budget_exhausted=self.retries_done >= MAX_MISSING_CHECKS,
                cancel_confirmed=self.retries_done >= 1,
                needs_input=False,
            )
            base_evidence = self._evidence(
                cand, run_state=run_state, fresh_idle=fresh_idle,
                budget_failed=budget_failed, target_error=target_error,
                stale=stale, target_mismatch=target_mismatch,
                history_changed=history_invalid)
            decision = decide(base_evidence, policy)
            # 本轮确认输入也会更新 delivery，只有外部回执应重置下一轮计时。
            self.last_stamp = (stamp, decision.delivery)

            models_allowed = not (
                receipt_pending or target_blocked or history_invalid)
            if stale:
                observed_models = list(self.record.observed_models)
            else:
                observed_models = (
                    self._observed_models(cand) if models_allowed else [])
            actual_model = self.record.actual_model if stale else None
            if (models_allowed and not stale
                    and facts.reply_step is not None
                    and facts.input_step is not None
                    and facts.reply_step == cand.last_step
                    and not facts.ambiguous_input):
                actual_model = facts.reply_model
            warnings = [w for w in self.record.warnings if w != "model_mismatch"]
            if (actual_model is not None and self.record.requested_model
                    and actual_model != self.record.requested_model):
                warnings.append("model_mismatch")

            result_text = None
            reply_step = None
            if decision.state == "completed":
                if (decision.candidate_reply_step is not None
                        and decision.candidate_reply_step == facts.reply_step
                        and facts.reply_text is not None):
                    result_text = facts.reply_text
                    reply_step = decision.candidate_reply_step
            release = bool(decision.release_slot)
            pending = cand.pending
            published_input_step = (None if (
                target_blocked or facts.ambiguous_input or history_invalid)
                else facts.input_step)
            needs_commit = (
                release
                or decision.state != self.record.state
                or decision.reason != self.record.reason
                or decision.delivery != self.record.delivery
                or (published_input_step is not None
                    and self.record.input_step != published_input_step)
                or (target_blocked
                    and self.record.state not in TERMINAL_TASK_STATES
                    and self.record.input_step is not None)
                or actual_model != self.record.actual_model
                or observed_models != self.record.observed_models
                or warnings != self.record.warnings
                or self.record.pending_background != len(pending)
                or (verified_target is not None and self.record.project_id is None)
                or self.slot.background != pending
                or self.slot.last_notice_step != facts.last_notice_step
                or self.slot.activity != decision.activity
                or self.record.run_state != run_state
                or self.record.stale != stale
                or self.state.execution_generation != cand.execution_generation
                or tuple(self.state.stops) != tuple(cand.stops)
                or rows_new
            )
            self.state = cand
            self._staged_stops = []
            clear_boundary = None
            if (release and decision.activity == "clear"
                    and isinstance(cand.cursor, TranscriptCursor)):
                clear_boundary = ClearWitness(
                    conversation_id=self.record.conversation_id,
                    project_id=self.record.project_id,
                    environment_id=self.record.environment_id,
                    cursor=cand.cursor,
                    full_witnesses=tuple(witness_snapshot or ()),
                    ending=decision.reason or decision.state,
                )
            if needs_commit:
                actual_field = (
                    actual_model if (
                        actual_model is not None
                        or decision.state in ("completed", "canceled", "failed",
                                              "uncertain"))
                    else KEEP)
                if target_blocked:
                    commit_input_step = None
                elif published_input_step is not None:
                    commit_input_step = published_input_step
                else:
                    commit_input_step = KEEP
                commit = ObservationCommit(
                    state=decision.state,
                    reason=decision.reason,
                    activity=decision.activity,
                    delivery=decision.delivery,
                    input_step=commit_input_step,
                    reply_step=reply_step if reply_step is not None else KEEP,
                    result_text=result_text if result_text is not None else KEEP,
                    observed_models=tuple(observed_models),
                    actual_model=actual_field,
                    warnings=tuple(warnings),
                    pending_background=len(pending),
                    verified_target=(verified_target
                                     if verified_target is not None else KEEP),
                    background=frozenset(pending),
                    last_notice_step=facts.last_notice_step,
                    run_state=(run_state if run_state is not None else KEEP),
                    stale=bool(stale),
                    release=release,
                    clear_witness=(clear_boundary
                                   if clear_boundary is not None else KEEP),
                    slot_version=version,
                )
                self.manager.commit_observation(self.record, self.slot, commit)
            if release:
                return

            now = self.clock()
            # 终态快照冻结后占位仍可能存活，失联轮次不能视为已核验。
            self.observed_version = None if stale else self.slot.version
            if result["checked"]:
                self.check_at = now + self.poll_backoff[-1]
            self.recheck = decision.recheck
            if decision.recheck == RECHECK_MISSING:
                if self.retry_at is None:
                    index = min(self.retries_done, len(self.verify_backoff) - 1)
                    self.retry_at = now + self.verify_backoff[index]
            elif decision.recheck == RECHECK_CANCEL:
                if self.retry_at is None:
                    self.retry_at = now + self.verify_backoff[0]
            else:
                self.retry_at = None
            await self._wait_next()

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
