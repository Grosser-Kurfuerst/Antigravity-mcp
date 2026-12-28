"""每会话观察协程、证据汇合提交与等待实现。"""

from __future__ import annotations

import asyncio
import inspect
import logging
import os
from dataclasses import dataclass, field, replace

import limits
import privacy
from observer import (
    Activity,
    Decision,
    EVENT_GAP,
    Evidence,
    MISSING_REASONS,
    NEEDS_INPUT_REASONS,
    StopInbox,
    decide,
    newer_evidence_after_stop,
    unresolved_notice_with_closed_tail,
)
from tasks import TERMINAL_TASK_STATES, TaskError, snapshot
from transcript import (
    Baseline,
    ClearWitness,
    TranscriptCursor,
    TranscriptError,
    cursor_from_baseline,
    extract_user_request,
)

LOGGER = logging.getLogger(__name__)
BACKOFF = limits.BACKOFF
MAX_MISSING_CHECKS = 5
MAX_PENDING_NOTICES = limits.MAX_PENDING_EVENTS
MAX_PENDING_NOTICE_BYTES = limits.MAX_RESULT_BYTES
CLOCK_POLL = 0.05
WAIT_POLL = 0.05


@dataclass
class ObservationState:
    cursor: TranscriptCursor | None = None
    pending: set[str] = field(default_factory=set)
    last_notice_step: int | None = None
    model_steps: list[tuple[int, str]] = field(default_factory=list)
    input_step: int | None = None
    input_first_seen: bool = False
    input_unverified: bool = False
    input_main_row: dict | None = None
    input_source_row: dict | None = None
    first_input_mismatch: bool = False
    ambiguous_input: bool = False
    last_ambiguous_step: int | None = None
    target_mismatch: bool = False
    history_changed: bool = False
    transcript_missing: bool = False
    partial_line: bool = False
    background_unknown: bool = False
    result_incomplete: bool = False
    resource_limit: bool = False
    notice_limit: bool = False
    sensitive_result: bool = False
    last_canceled_step: int | None = None
    after_canceled_activity: bool = False
    reply_step: int | None = None
    reply_model: str | None = None
    reply_text: str | None = None
    reply_unresolved_row: dict | None = None
    reply_source_row: dict | None = None
    notice_unresolved: dict[int, dict] = field(default_factory=dict)
    background_unresolved: dict[int, dict] = field(default_factory=dict)
    full_undo: list[dict] = field(default_factory=list)
    stops: list[Activity] = field(default_factory=list)
    observed_idle: bool = False
    tool_after_stop: bool = False
    execution_generation: int = 0
    full_witnesses: tuple = ()

    def copy(self) -> "ObservationState":
        return replace(
            self,
            pending=set(self.pending),
            model_steps=list(self.model_steps),
            stops=list(self.stops),
            notice_unresolved={key: dict(value)
                               for key, value in self.notice_unresolved.items()},
            background_unresolved={key: dict(value)
                                   for key, value in self.background_unresolved.items()},
            full_undo=[
                {key: (dict(value) if key == "row" and isinstance(value, dict)
                       else value)
                 for key, value in operation.items()}
                for operation in self.full_undo
            ],
            input_source_row=(dict(self.input_source_row)
                              if self.input_source_row is not None else None),
            reply_source_row=(dict(self.reply_source_row)
                              if self.reply_source_row is not None else None),
            full_witnesses=tuple(self.full_witnesses),
        )

    @property
    def last_step(self) -> int:
        return self.cursor.last_step if self.cursor is not None else -1


class Observation:
    def __init__(self, manager, record, slot, inbox: StopInbox, reader,
                 get_conversation, *, clock=None, backoff=None,
                 read_semaphore=None):
        self.manager = manager
        self.record = record
        self.slot = slot
        self.inbox = inbox
        self.reader = reader
        self.get_conversation = get_conversation
        self.read_semaphore = read_semaphore
        self.clock = manager.clock if clock is None else clock
        self.backoff = tuple(BACKOFF if backoff is None else backoff)
        baseline = record.baseline if isinstance(record.baseline, Baseline) else None
        cursor = (cursor_from_baseline(baseline) if baseline is not None
                  else TranscriptCursor(record.conversation_id))
        self.state = ObservationState(
            cursor=cursor,
            pending=set(baseline.pending) if baseline is not None else set(),
        )
        self._staged_stops: list[tuple[Activity, int | None]] = []
        probe = getattr(reader, "probe_identity", None)
        if callable(probe):
            inbox.probe = probe
        self.event_gap = False
        self.needs_input = False
        self.retries_done = 0
        self.retry_at: float | None = None
        self.last_stamp = None
        self.poll_count = 0

    # ---------- 异步读取封装 ----------

    async def _reader_call(self, name: str, *args):
        method = getattr(self.reader, name, None)
        if method is None:
            raise TranscriptError("activity_unknown", "记录适配器不支持该操作。")
        semaphore = self.read_semaphore
        if semaphore is None:
            if inspect.iscoroutinefunction(method):
                return await method(*args)
            return await asyncio.to_thread(method, *args)
        async with semaphore:
            if inspect.iscoroutinefunction(method):
                return await method(*args)
            return await asyncio.to_thread(method, *args)

    async def _getter_call(self):
        value = self.get_conversation(self.record.conversation_id)
        if inspect.isawaitable(value):
            return await value
        return value

    @staticmethod
    def _sensitive(text: str) -> bool:
        token = os.environ.get("ANTIGRAVITY_CSRF_TOKEN")
        return bool(isinstance(token, str) and token and token in text)

    async def _resolve_content(self, row: dict) -> tuple[dict | None, str | None]:
        truncated = row.get("truncated_fields", [])
        if (not isinstance(truncated, list)
                or not all(isinstance(item, str) for item in truncated)):
            return None, "result_incomplete"
        if "content" not in truncated:
            if row.get("truncated_fields"):
                return None, "result_incomplete"
            return row, None
        try:
            full = await self._reader_call("read_full", row.get("step_index"), row)
        except TranscriptError as exc:
            if exc.code == "resource_limit":
                return None, "resource_limit"
            return None, "result_incomplete"
        except Exception:
            return None, "result_incomplete"
        if not isinstance(full, dict) or not isinstance(full.get("content"), str):
            return None, "result_incomplete"
        return full, None

    def _reset_full_witnesses(self) -> None:
        reset = getattr(self.reader, "reset_full_witnesses", None)
        if callable(reset):
            try:
                reset()
            except Exception:
                pass

    async def _verify_full_witnesses(self, exact: tuple,
                                    stored: tuple) -> bool:
        verifier = getattr(self.reader, "verify_full_witness", None)
        if not callable(verifier):
            return True
        for witness in exact:
            try:
                value = await self._reader_call("verify_full_witness", witness)
            except Exception:
                return False
            if value is not True:
                return False
        prefix = getattr(self.reader, "verify_full_prefix", None)
        if not callable(prefix):
            return True
        trusted: dict[int, str] = {}
        for witness in stored:
            pairs = getattr(witness, "step_digests", ()) or ()
            if not isinstance(pairs, tuple):
                continue
            for item in pairs:
                if (isinstance(item, tuple) and len(item) == 2
                        and type(item[0]) is int and isinstance(item[1], str)):
                    trusted[item[0]] = item[1]
        accepts_trusted = True
        try:
            params = list(inspect.signature(prefix).parameters.values())
            accepts_trusted = len(params) >= 2
        except (TypeError, ValueError):
            accepts_trusted = True
        for witness in stored:
            if witness in exact:
                continue
            try:
                if accepts_trusted:
                    value = await self._reader_call(
                        "verify_full_prefix", witness, trusted)
                else:
                    value = await self._reader_call("verify_full_prefix", witness)
            except Exception:
                return False
            if value is not True:
                return False
        return True

    @staticmethod
    def _discard_full_candidate(cand: ObservationState) -> None:
        """全文文件指纹失效时丢弃本轮基于全文的输入/回复/通知/后台候选，等待重新核实。"""
        cand.full_witnesses = ()
        for operation in reversed(cand.full_undo):
            if not isinstance(operation, dict):
                continue
            kind = operation.get("kind")
            step = operation.get("step")
            row = operation.get("row")
            if kind == "notice":
                if type(step) is int and isinstance(row, dict):
                    cand.notice_unresolved[step] = dict(row)
                if operation.get("removed"):
                    task_id = operation.get("task_id")
                    if isinstance(task_id, str):
                        cand.pending.add(task_id)
                if cand.last_notice_step == step:
                    cand.last_notice_step = operation.get("previous_last_notice_step")
            elif kind == "background_added":
                task_id = operation.get("task_id")
                if isinstance(task_id, str):
                    cand.pending.discard(task_id)
                if type(step) is int and isinstance(row, dict):
                    cand.background_unresolved[step] = dict(row)
            elif kind == "background_unknown":
                cand.background_unknown = bool(operation.get("previous_unknown", False))
                if type(step) is int and isinstance(row, dict):
                    cand.background_unresolved[step] = dict(row)
        cand.full_undo = []
        if cand.reply_source_row is not None:
            cand.reply_unresolved_row = dict(cand.reply_source_row)
            cand.reply_source_row = None
            cand.reply_step = None
            cand.reply_model = None
            cand.reply_text = None
            cand.sensitive_result = False
            cand.resource_limit = False
            cand.result_incomplete = True
        if cand.input_source_row is not None and cand.input_step is not None:
            cand.input_main_row = dict(cand.input_source_row)
            cand.input_source_row = None
            cand.input_step = None
            cand.input_unverified = True
            cand.input_first_seen = True

    def _current_full_witnesses(self) -> tuple:
        getter = getattr(self.reader, "full_witnesses", None)
        if not callable(getter):
            return ()
        try:
            return tuple(getter() or ())
        except Exception:
            return ()

    @staticmethod
    def _trusted_model(value) -> str | None:
        if (isinstance(value, str) and value
                and not privacy.contains_secret(value)):
            return value
        return None

    @staticmethod
    def _record_model(cand: ObservationState, idx: int, model: str | None) -> None:
        if model and not any(m == model for _, m in cand.model_steps):
            cand.model_steps.append((idx, model))

    @staticmethod
    def _store_unresolved_notice(cand: ObservationState, row: dict) -> None:
        idx = row.get("step_index")
        if type(idx) is not int or idx < 0 or idx in cand.notice_unresolved:
            return
        content = row.get("content", "")
        cost = len(content.encode("utf-8", "replace")) if isinstance(content, str) else 0
        used = sum(
            len(item.get("content", "").encode("utf-8", "replace"))
            if isinstance(item.get("content", ""), str) else 0
            for item in cand.notice_unresolved.values()
        )
        if (len(cand.notice_unresolved) >= MAX_PENDING_NOTICES
                or used + cost > MAX_PENDING_NOTICE_BYTES):
            cand.notice_limit = True
            return
        cand.notice_unresolved[idx] = dict(row)

    def _drain_inbox(self, *, explicit_boundary: int | None = None) -> list[Activity]:
        drained: list[Activity] = []
        while True:
            item = self.inbox.pop_nowait()
            if item is None:
                return drained
            drained.append(item)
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
                                    *, input_step: int | None = None) -> bool:
        if not isinstance(boundary, int):
            return bool(rows)
        for row in rows:
            if not isinstance(row, dict):
                return True
            idx = row.get("step_index")
            if type(idx) is not int or idx <= boundary:
                continue
            kind = row.get("type")
            status = row.get("status")
            if kind == "USER_INPUT":
                # 首个同轮匹配输入的迟写不撤销同轮早到的 Stop；后续输入仍使 Stop 失效。
                if (input_step is not None and idx == input_step
                        and row.get("source") == "USER_EXPLICIT"
                        and status == "DONE"):
                    continue
                return True
            if status == "CANCELED":
                return True
            if kind == "GENERIC" and status == "RUNNING":
                return True
            if kind == "PLANNER_RESPONSE" and row.get("tool_calls"):
                return True
        return False

    def _incorporate_staged_stops(self, cand: ObservationState, *,
                                  explicit: bool,
                                  after_rows: bool = False,
                                  rows: list[dict] | None = None,
                                  base_step: int | None = None) -> None:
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
                    # 收到 Stop 后主记录又变化：仅当变化包含工具/插话/后台/取消等
                    # 新活动时才失效旧 Stop；同轮迟到正文仍可由真实 Stop 结算。
                    # 冲突重放时不能把校验边界抬到候选末步骤，否则同一轮读取到的
                    # 新记录无法使更早的 Stop 失效。
                    old_step = (base_step if base_step is not None
                                else (boundary if explicit else cand.last_step))
                    if self._rows_invalidate_stop_after(
                            rows or [], old_step, input_step=cand.input_step):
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

    @staticmethod
    def _record_background_start(cand: ObservationState, row: dict, idx: int,
                                 content: str, *, cid: str,
                                 from_full: bool) -> bool:
        starts = list(__import__("transcript").START.finditer(content))
        expected = f"{cid}/task-{idx}"
        if len(starts) != 1 or starts[0].group(1) != expected:
            previous = cand.background_unknown
            cand.background_unknown = True
            if from_full:
                cand.full_undo.append({
                    "kind": "background_unknown",
                    "step": idx,
                    "row": dict(row),
                    "previous_unknown": previous,
                })
            return False
        cand.pending.add(expected)
        if from_full:
            cand.full_undo.append({
                "kind": "background_added",
                "step": idx,
                "row": dict(row),
                "task_id": expected,
            })
        return True

    async def _process_row(self, cand: ObservationState, row: dict, idx: int) -> None:
        if cand.reply_step is not None and idx > cand.reply_step:
            cand.reply_step = None
            cand.reply_model = None
            cand.reply_text = None
            cand.reply_unresolved_row = None
            cand.reply_source_row = None
            cand.sensitive_result = False
            cand.resource_limit = False
            cand.result_incomplete = False
        if (cand.reply_unresolved_row is not None
                and idx > cand.reply_unresolved_row.get("step_index", -1)):
            cand.reply_unresolved_row = None
            cand.reply_source_row = None
            cand.result_incomplete = False
            cand.resource_limit = False
        kind = row.get("type")
        if (cand.last_canceled_step is not None and idx > cand.last_canceled_step
                and kind in ("PLANNER_RESPONSE", "GENERIC", "USER_INPUT")):
            cand.after_canceled_activity = True
        source = row.get("source")
        status = row.get("status")
        if not all(isinstance(value, str) for value in (kind, source, status)):
            cand.history_changed = True
            return
        truncated = row.get("truncated_fields", [])
        if (not isinstance(truncated, list)
                or not all(isinstance(item, str) for item in truncated)):
            cand.history_changed = True
            return
        content = row.get("content", "")
        if not isinstance(content, str):
            cand.history_changed = True
            return
        tool_calls = row.get("tool_calls")
        if tool_calls is not None and not isinstance(tool_calls, list):
            cand.history_changed = True
            return
        model = self._trusted_model(row.get("model"))
        self._record_model(cand, idx, model)

        if kind == "USER_INPUT":
            if cand.last_canceled_step is not None and idx > cand.last_canceled_step:
                cand.after_canceled_activity = True
            if source != "USER_EXPLICIT" or status != "DONE":
                cand.ambiguous_input = True
                cand.last_ambiguous_step = idx
                self._invalidate_stops(cand, before_step=idx)
                return
            if not cand.input_first_seen:
                cand.input_first_seen = True
                resolved, error = await self._resolve_content(row)
                if error is not None:
                    if error == "resource_limit":
                        cand.resource_limit = True
                    cand.input_unverified = True
                    cand.input_main_row = row
                    return
                raw = extract_user_request(resolved.get("content", ""))
                if raw is None:
                    cand.ambiguous_input = True
                    cand.last_ambiguous_step = idx
                    cand.input_main_row = None
                    self._invalidate_stops(cand, before_step=idx)
                    return
                if self.manager.input_matches(self.record, raw):
                    cand.input_step = idx
                    cand.input_unverified = False
                    cand.input_main_row = None
                    cand.input_source_row = (dict(row)
                                             if "content" in truncated else None)
                else:
                    cand.first_input_mismatch = True
                    cand.ambiguous_input = True
                    cand.last_ambiguous_step = idx
                    cand.input_main_row = None
                    self._invalidate_stops(cand, before_step=idx)
            else:
                cand.ambiguous_input = True
                cand.last_ambiguous_step = idx
                self._invalidate_stops(cand, before_step=idx)
            return

        if kind == "GENERIC" and status == "RUNNING":
            resolved_via_full = False
            starts = list(__import__("transcript").START.finditer(content))
            if not starts and "content" in truncated:
                resolved, error = await self._resolve_content(row)
                if error is None:
                    content = resolved.get("content", "")
                    resolved_via_full = True
                    starts = list(__import__("transcript").START.finditer(content))
            expected = f"{self.record.conversation_id}/task-{idx}"
            if len(starts) != 1 or starts[0].group(1) != expected:
                self._record_background_start(
                    cand, row, idx, "", cid=self.record.conversation_id,
                    from_full=resolved_via_full)
            else:
                if self._record_background_start(
                        cand, row, idx, content,
                        cid=self.record.conversation_id,
                        from_full=resolved_via_full):
                    self._invalidate_stops(cand, before_step=idx)
            return

        if kind == "SYSTEM_MESSAGE" and source == "SYSTEM" and status == "DONE":
            from_full = "content" in truncated
            resolved, error = await self._resolve_content(row)
            if error is not None:
                if error == "resource_limit":
                    cand.resource_limit = True
                self._store_unresolved_notice(cand, row)
                return
            from transcript import _finished_task_id
            task_id = _finished_task_id(resolved.get("content", ""))
            previous_last = cand.last_notice_step
            removed = False
            if task_id is not None and task_id in cand.pending:
                cand.pending.discard(task_id)
                removed = True
                if cand.last_notice_step is None or idx > cand.last_notice_step:
                    cand.last_notice_step = idx
            if from_full:
                cand.full_undo.append({
                    "kind": "notice",
                    "step": idx,
                    "row": dict(row),
                    "task_id": task_id if removed else None,
                    "removed": removed,
                    "previous_last_notice_step": previous_last,
                })
            return

        if kind == "PLANNER_RESPONSE" and source == "MODEL" and status == "DONE":
            resolved, error = await self._resolve_content(row)
            if error is not None:
                cand.reply_source_row = None
                if error == "resource_limit":
                    cand.resource_limit = True
                    cand.reply_step = None
                    cand.reply_text = None
                    cand.reply_model = None
                else:
                    cand.result_incomplete = True
                    cand.reply_step = None
                    cand.reply_text = None
                    cand.reply_model = None
                    cand.reply_unresolved_row = row
                return
            text = resolved.get("content", "")
            resolved_model = self._trusted_model(resolved.get("model"))
            if resolved_model is not None:
                self._record_model(cand, idx, resolved_model)
            model = resolved_model or model
            tools = resolved.get("tool_calls")
            if tools is not None and not isinstance(tools, list):
                cand.result_incomplete = True
                cand.reply_step = None
                cand.reply_text = None
                cand.reply_model = None
                cand.reply_source_row = None
                return
            if tools and cand.stops:
                boundary = cand.stops[-1].step
                if boundary is None or idx > boundary:
                    self._invalidate_stops(cand, before_step=idx)
                    if not cand.stops:
                        cand.tool_after_stop = True
            if not tools and text.strip():
                cand.reply_step = idx
                cand.reply_model = model if isinstance(model, str) else None
                cand.result_incomplete = False
                cand.reply_unresolved_row = None
                cand.reply_source_row = (dict(row)
                                         if "content" in truncated else None)
                if self._sensitive(text):
                    cand.sensitive_result = True
                    cand.reply_text = None
                else:
                    cand.sensitive_result = False
                    size = len(text.encode("utf-8"))
                    if not self.manager.result_budget_ok(self.record.task_id, size):
                        cand.resource_limit = True
                        cand.reply_text = None
                    else:
                        cand.resource_limit = False
                        cand.reply_text = text
            else:
                cand.reply_step = None
                cand.reply_model = None
                cand.reply_text = None
                cand.reply_unresolved_row = None
                cand.reply_source_row = None
                cand.sensitive_result = False
                cand.resource_limit = False
                cand.result_incomplete = False
            return

        if status == "CANCELED":
            cand.last_canceled_step = idx
            cand.after_canceled_activity = False
            cand.reply_step = None
            cand.reply_model = None
            cand.reply_text = None
            cand.reply_unresolved_row = None
            cand.reply_source_row = None
            cand.sensitive_result = False
            cand.resource_limit = False
            cand.result_incomplete = False
            return

        if (cand.last_canceled_step is not None and idx > cand.last_canceled_step
                and kind in ("PLANNER_RESPONSE", "GENERIC")):
            cand.after_canceled_activity = True

    async def _apply_rows(self, cand: ObservationState, rows: list[dict]) -> None:
        previous = self.state.last_step
        for row in rows:
            if not isinstance(row, dict):
                cand.history_changed = True
                return
            idx = row.get("step_index")
            if type(idx) is not int or idx != previous + 1:
                cand.history_changed = True
                return
            previous = idx
            await self._process_row(cand, row, idx)

    async def _resolve_pending(self, cand: ObservationState) -> bool:
        changed = False
        if cand.input_unverified and cand.input_main_row is not None:
            row = cand.input_main_row
            resolved, error = await self._resolve_content(row)
            if error is None:
                raw = extract_user_request(resolved.get("content", ""))
                cand.input_unverified = False
                idx = row.get("step_index")
                if raw is None:
                    cand.ambiguous_input = True
                    cand.last_ambiguous_step = idx
                    cand.input_main_row = None
                    self._invalidate_stops(cand, before_step=idx)
                elif self.manager.input_matches(self.record, raw):
                    cand.input_step = idx
                    cand.input_main_row = None
                    cand.input_source_row = (
                        dict(row)
                        if "content" in row.get("truncated_fields", []) else None)
                else:
                    cand.first_input_mismatch = True
                    cand.ambiguous_input = True
                    cand.last_ambiguous_step = idx
                    cand.input_main_row = None
                    self._invalidate_stops(cand, before_step=idx)
                changed = True
            elif error == "resource_limit":
                cand.resource_limit = True
        if cand.reply_unresolved_row is not None:
            row = cand.reply_unresolved_row
            resolved, error = await self._resolve_content(row)
            if error is None:
                text = resolved.get("content", "")
                tools = resolved.get("tool_calls")
                if not tools and text.strip():
                    idx = row.get("step_index")
                    cand.reply_step = idx
                    resolved_model = self._trusted_model(resolved.get("model"))
                    if resolved_model is not None:
                        self._record_model(cand, idx, resolved_model)
                    row_model = resolved_model or self._trusted_model(row.get("model"))
                    cand.reply_model = row_model
                    cand.result_incomplete = False
                    cand.reply_unresolved_row = None
                    cand.reply_source_row = (
                        dict(row)
                        if "content" in row.get("truncated_fields", []) else None)
                    if self._sensitive(text):
                        cand.sensitive_result = True
                        cand.reply_text = None
                    else:
                        cand.sensitive_result = False
                        size = len(text.encode("utf-8"))
                        if not self.manager.result_budget_ok(self.record.task_id, size):
                            cand.resource_limit = True
                            cand.reply_text = None
                        else:
                            cand.resource_limit = False
                            cand.reply_text = text
                    changed = True
            elif error == "resource_limit":
                cand.resource_limit = True
                cand.result_incomplete = False
                cand.reply_unresolved_row = None
                cand.reply_source_row = None
                changed = True
            else:
                cand.result_incomplete = True
                cand.reply_step = None
                cand.reply_model = None
                cand.reply_text = None
                cand.sensitive_result = False
                cand.resource_limit = False
                changed = True
        if cand.background_unresolved:
            for idx, row in sorted(list(cand.background_unresolved.items())):
                resolved, error = await self._resolve_content(row)
                if error is not None:
                    if error == "resource_limit":
                        cand.resource_limit = True
                    continue
                cand.background_unresolved.pop(idx, None)
                content = resolved.get("content", "")
                if self._record_background_start(
                        cand, row, idx, content,
                        cid=self.record.conversation_id, from_full=True):
                    self._invalidate_stops(cand, before_step=idx)
                changed = True
        if cand.notice_unresolved:
            for idx, row in sorted(list(cand.notice_unresolved.items())):
                resolved, error = await self._resolve_content(row)
                if error is not None:
                    if error == "resource_limit":
                        cand.resource_limit = True
                    continue
                from transcript import _finished_task_id
                task_id = _finished_task_id(resolved.get("content", ""))
                cand.notice_unresolved.pop(idx, None)
                previous_last = cand.last_notice_step
                removed = False
                if task_id is not None and task_id in cand.pending:
                    cand.pending.discard(task_id)
                    removed = True
                    if cand.last_notice_step is None or idx > cand.last_notice_step:
                        cand.last_notice_step = idx
                cand.full_undo.append({
                    "kind": "notice",
                    "step": idx,
                    "row": dict(row),
                    "task_id": task_id if removed else None,
                    "removed": removed,
                    "previous_last_notice_step": previous_last,
                })
                changed = True
        return changed

    async def _read_cycle(self, version: int):
        self._reset_full_witnesses()
        cand = self.state.copy()
        base_step = self.state.last_step
        # 读取期间冲突后重放的 Stop 只对冲突轮已核实的边界有效。
        self._incorporate_staged_stops(cand, explicit=True)
        rows_new = False
        cycle_rows: list[dict] = []
        # 1. 主记录增量刷新与局部解析。
        try:
            result = await self._reader_call("refresh", self.state.cursor)
        except TranscriptError as exc:
            if exc.code == "resource_limit":
                cand.resource_limit = True
            else:
                cand.history_changed = True
            result = None
        except Exception:
            cand.history_changed = True
            result = None
        if result is not None:
            cand.transcript_missing = bool(getattr(result, "missing", False))
            complete = bool(getattr(result, "complete", True))
            cand.partial_line = not complete and not cand.transcript_missing
            if not cand.transcript_missing:
                new_cursor = getattr(result, "cursor", None)
                if isinstance(new_cursor, TranscriptCursor):
                    cand.cursor = new_cursor
                rows = list(getattr(result, "rows", getattr(result, "steps", [])) or [])
                cycle_rows = rows
                rows_new = bool(rows)
                await self._apply_rows(cand, rows)
                resolved = await self._resolve_pending(cand)
                rows_new = rows_new or resolved
                if (isinstance(cand.cursor, TranscriptCursor)
                        and getattr(self.reader, "verify_cursor", None) is not None):
                    try:
                        verified = await self._reader_call("verify_cursor", cand.cursor)
                    except Exception:
                        verified = False
                    if not verified:
                        return None
        else:
            cand.partial_line = False

        # 2. 异步读取当前会话元数据。
        conversation = None
        stale = False
        target_error = None
        run_state = None
        fresh_idle = False
        getter_error = None
        verified_target = None
        try:
            conversation = await self._getter_call()
        except Exception as exc:
            getter_error = getattr(exc, "code", None)
            if getter_error in ("target_unavailable", "target_unverified"):
                # 单一目标失效/无法核实不是 Server 整体失联，不设置全局 stale。
                target_error = getter_error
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
            elif unverified_start:
                verified_target = (conv_project, conv_env)
        if run_state in ("RUN_STATE_RUNNING", "RUN_STATE_CANCELLING"):
            if cand.observed_idle and cand.tool_after_stop and cand.stops:
                self._invalidate_stops(cand)
        if run_state == "RUN_STATE_IDLE":
            cand.observed_idle = True
        # 正常 Stop 与带文件身份快照的冲突 Stop 在本轮记录之后并入；
        # 记录中的新事件按步骤边界失效更早的 Stop。
        self._incorporate_staged_stops(
            cand, explicit=False, after_rows=True,
            rows=cycle_rows, base_step=base_step)
        self._incorporate_staged_stops(
            cand, explicit=True, after_rows=True,
            rows=cycle_rows, base_step=base_step)
        current_witnesses = tuple(self._current_full_witnesses())
        if current_witnesses:
            merged = list(cand.full_witnesses)
            for witness in current_witnesses:
                if witness not in merged:
                    merged.append(witness)
            cand.full_witnesses = tuple(merged)
        if not await self._verify_full_witnesses(
                current_witnesses, tuple(cand.full_witnesses)):
            self._discard_full_candidate(cand)
        # 全文复核完成后再做最后一次主记录末端校验；其后到提交之间不再 await。
        if (result is not None and not cand.transcript_missing
                and isinstance(cand.cursor, TranscriptCursor)
                and getattr(self.reader, "verify_cursor", None) is not None):
            try:
                verified = await self._reader_call("verify_cursor", cand.cursor)
            except Exception:
                verified = False
            if not verified:
                return None
        return {
            "candidate": cand,
            "run_state": run_state,
            "fresh_idle": fresh_idle,
            "stale": stale,
            "target_error": target_error,
            "rows_new": rows_new,
            "getter_error": getter_error,
            "verified_target": verified_target,
            "version": version,
            "full_witnesses": tuple(cand.full_witnesses),
        }

    # ---------- 证据与调度 ----------

    def _observed_models(self, cand: ObservationState) -> list[str]:
        if cand.input_step is None:
            return []
        models: list[str] = []
        for step, model in cand.model_steps:
            if step >= cand.input_step and model not in models:
                models.append(model)
        return models

    def _evidence(self, cand: ObservationState, *, run_state: str | None,
                  fresh_idle: bool, retry_exhausted: bool,
                  cancel_confirmed: bool) -> Evidence:
        record = self.record
        terminal = record.state in TERMINAL_TASK_STATES
        stops = [item for item in cand.stops
                 if item.generation is None
                 or item.generation == cand.execution_generation]
        return Evidence(
            terminal_state=record.state if terminal else None,
            terminal_reason=record.reason if terminal else None,
            delivery=record.delivery,
            reason=record.reason,
            target_mismatch=(cand.target_mismatch or record.reason == "target_mismatch"),
            ambiguous_input=cand.ambiguous_input,
            ambiguous_closed=(
                not cand.ambiguous_input
                or (cand.last_ambiguous_step is not None
                    and cand.last_step > cand.last_ambiguous_step)),
            history_changed=cand.history_changed,
            event_gap=self.event_gap,
            input_step=cand.input_step,
            input_unverified=cand.input_unverified,
            run_state=run_state,
            fresh_idle=fresh_idle,
            pending_background=len(cand.pending),
            background_unknown=cand.background_unknown,
            stops=tuple(stops),
            reply_step=cand.reply_step,
            reply_nonempty=cand.reply_step is not None,
            reply_has_tools=False,
            last_step=cand.last_step,
            last_notice_step=cand.last_notice_step,
            canceled_step=cand.last_canceled_step,
            canceled_continued=cand.after_canceled_activity,
            cancel_confirmed=cancel_confirmed,
            partial_line=cand.partial_line,
            transcript_missing=cand.transcript_missing,
            result_incomplete=(cand.result_incomplete
                               or bool(cand.notice_unresolved)
                               or bool(cand.background_unresolved)),
            resource_limit=(cand.resource_limit or cand.notice_limit),
            sensitive_result=cand.sensitive_result,
            retry_budget_exhausted=retry_exhausted,
            needs_input=self.needs_input,
        )

    def _stamp(self, cand: ObservationState, run_state: str | None,
               fresh_idle: bool) -> tuple:
        record = self.record
        return (
            cand.last_step,
            tuple((item.fully_idle, item.reason, item.step, item.generation)
                  for item in cand.stops),
            cand.execution_generation,
            cand.observed_idle,
            cand.tool_after_stop,
            self.event_gap,
            record.delivery,
            cand.input_step,
            cand.input_first_seen,
            cand.input_unverified,
            cand.ambiguous_input,
            cand.last_ambiguous_step,
            cand.first_input_mismatch,
            cand.target_mismatch,
            cand.history_changed,
            cand.transcript_missing,
            cand.partial_line,
            cand.background_unknown,
            tuple(sorted(cand.pending)),
            cand.last_notice_step,
            tuple(sorted(cand.notice_unresolved)),
            tuple(sorted(cand.background_unresolved)),
            cand.reply_step,
            cand.reply_model,
            cand.sensitive_result,
            cand.resource_limit,
            cand.notice_limit,
            cand.result_incomplete,
            cand.last_canceled_step,
            cand.after_canceled_activity,
            run_state,
            fresh_idle,
        )

    @staticmethod
    def _end_candidate(cand: ObservationState, evidence: Evidence,
                       run_state: str | None, fresh_idle: bool) -> bool:
        if (evidence.target_mismatch or evidence.event_gap
                or evidence.history_changed or evidence.ambiguous_input):
            return False
        if evidence.terminal_state is not None:
            return False
        if evidence.input_step is None:
            if evidence.delivery not in ("accepted", "created_only", "unknown"):
                return False
            if evidence.input_unverified:
                return True
            return bool(fresh_idle or evidence.transcript_missing)
        if evidence.background_unknown:
            return False
        stops = list(evidence.stops)
        if stops and not stops[-1].fully_idle:
            if not newer_evidence_after_stop(evidence, stops[-1]):
                return False
            stops = []
        latest = stops[-1] if stops else None
        if latest is not None and latest.fully_idle:
            if latest.reason in ("USER_CANCELED",) or latest.reason in NEEDS_INPUT_REASONS:
                return True
            if latest.reason in (
                    "ERROR", "MAX_INVOCATIONS", "MAX_FORCED_INVOCATIONS",
                    "MAX_TOKEN_BUDGET_EXCEEDED"):
                return True
            if latest.reason != "NO_TOOL_CALL":
                return True
            if (evidence.pending_background > 0
                    and not unresolved_notice_with_closed_tail(evidence)):
                return False
            return True
        if evidence.pending_background > 0:
            return False
        if (evidence.canceled_step is not None
                and not evidence.canceled_continued
                and evidence.canceled_step > evidence.input_step):
            return bool(fresh_idle or evidence.partial_line or evidence.transcript_missing)
        return bool(fresh_idle or evidence.partial_line or evidence.transcript_missing)

    async def _wait_change(self, deadline_clock: float) -> str:
        wake_task = None
        inbox_task = None
        try:
            while True:
                if self.slot.wake.is_set() or self.inbox.has_signal():
                    return "event"
                remaining = deadline_clock - self.clock()
                if remaining <= 0:
                    return "time"
                slice_time = min(remaining, CLOCK_POLL)
                wake_task = asyncio.create_task(self.slot.wake.wait())
                inbox_task = asyncio.create_task(self.inbox.wait_ready())
                done, pending = await asyncio.wait(
                    {wake_task, inbox_task}, timeout=slice_time,
                    return_when=asyncio.FIRST_COMPLETED)
                for task in pending:
                    task.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)
                wake_task = None
                inbox_task = None
                if done:
                    if self.slot.wake.is_set() or self.inbox.has_signal():
                        return "event"
        finally:
            for task in (wake_task, inbox_task):
                if task is not None and not task.done():
                    task.cancel()
                    try:
                        await task
                    except (asyncio.CancelledError, Exception):
                        pass

    async def _loop(self) -> None:
        while True:
            if self.manager.closing:
                return
            if self.manager.slots.get(self.record.conversation_id) is not self.slot:
                return
            self.slot.wake.clear()
            drained_items = self._drain_inbox()
            drained = bool(drained_items)
            version = self.slot.version
            result = await self._read_cycle(version)
            if self.manager.closing:
                return
            if self.manager.slots.get(self.record.conversation_id) is not self.slot:
                return
            if self.slot.version != version:
                # 版本冲突时按已读取候选的步骤边界重放 Stop；本轮顶部已 drain 但
                # 尚未提交的 Stop 按到达顺序一起标记，避免丢失或颠倒通知。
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
                self._drain_inbox(explicit_boundary=boundary)
                continue
            if result is None:
                continue
            cand: ObservationState = result["candidate"]
            run_state = result["run_state"]
            fresh_idle = result["fresh_idle"]
            stale = result["stale"]
            target_error = result.get("target_error")
            rows_new = result["rows_new"]
            verified_target = result.get("verified_target")
            full_witnesses = result.get("full_witnesses", ())
            if stale:
                verified_target = None

            # 版本已在读取后核对；刷新期间的新事件由下一轮合并。
            if (cand.reply_step is not None and cand.reply_text is not None
                    and not self.manager.result_budget_ok(
                        self.record.task_id,
                        len(cand.reply_text.encode("utf-8")))):
                cand.resource_limit = True
                cand.reply_text = None
            stamp = self._stamp(cand, run_state, fresh_idle)
            if stamp != self.last_stamp:
                self.last_stamp = stamp
                self.retries_done = 0
                self.retry_at = None
                self.poll_count = 0
                if drained:
                    self.poll_count = 0
            receipt_pending = (self.record.delivery is None
                               and self.record.state not in TERMINAL_TASK_STATES)
            if self.retry_at is not None and self.clock() >= self.retry_at:
                self.retries_done += 1
                self.retry_at = None

            target_failed = bool(
                target_error and not receipt_pending and not stale
                and self.record.state not in TERMINAL_TASK_STATES)
            pending_missing = False
            pending_cancel = False
            cancel_confirmed = self.retries_done >= 1
            base_evidence = self._evidence(
                cand, run_state=run_state, fresh_idle=fresh_idle,
                retry_exhausted=False, cancel_confirmed=cancel_confirmed)
            if receipt_pending:
                # 写回执在途：继续增量读取并保留局部证据，但不确认投递、不发布终态、不释放占位。
                decision = Decision("dispatching", self.record.reason, "busy", None)
                self.retry_at = None
            elif target_failed:
                # 单一目标已失效：只冻结本任务为保守未知并释放占位，不影响其它会话写入。
                decision = Decision("uncertain", target_error, "unknown", None)
            elif stale:
                # Server 失联：保留在途状态与已有快照，标记 stale，暂停升级、结算与释放。
                if self.record.state in TERMINAL_TASK_STATES:
                    decision = decide(base_evidence)
                else:
                    activity = "busy" if self.record.state == "dispatching" else "unknown"
                    decision = Decision(self.record.state, self.record.reason,
                                        activity, None)
                self.retry_at = None
            else:
                decision = decide(base_evidence)
                if (decision.state == "uncertain" and decision.reason in MISSING_REASONS):
                    pass
                elif self._end_candidate(cand, base_evidence, run_state, fresh_idle):
                    exhausted_evidence = replace(base_evidence, retry_budget_exhausted=True)
                    exhausted_decision = decide(exhausted_evidence)
                    if (exhausted_decision.state == "uncertain"
                            and exhausted_decision.reason in MISSING_REASONS
                            and decision.state in ("verifying", "accepted", "uncertain")):
                        pending_missing = True
                        if self.retries_done >= MAX_MISSING_CHECKS:
                            decision = exhausted_decision
                        else:
                            pending_missing = True
                    elif (decision.state == "verifying"
                          and not cancel_confirmed
                          and base_evidence.canceled_step is not None):
                        pending_cancel = True
                    elif decision.state == "verifying":
                        pending_missing = True

                if pending_missing and self.retries_done < MAX_MISSING_CHECKS:
                    if self.retry_at is None:
                        index = min(self.retries_done, len(self.backoff) - 1)
                        self.retry_at = self.clock() + self.backoff[index]
                elif pending_cancel:
                    if self.retry_at is None:
                        self.retry_at = self.clock() + self.backoff[0]
                elif not pending_missing:
                    self.retry_at = None

            conflict_target = bool(base_evidence.target_mismatch) or target_failed
            # 输入已唯一匹配时确认投递事实；回执在途或目标冲突时禁止自动确认。
            upgrade_delivery = None
            if (not receipt_pending and not stale and not conflict_target
                    and cand.input_step is not None
                    and self.record.delivery in (None, "created_only", "unknown")):
                upgrade_delivery = "accepted"

            history_invalid = bool(cand.history_changed)
            if stale:
                observed_models = list(self.record.observed_models)
            else:
                observed_models = ([] if (receipt_pending or conflict_target or history_invalid)
                                   else self._observed_models(cand))
            actual_model = self.record.actual_model if stale else None
            if (not receipt_pending and not stale and not conflict_target and not history_invalid
                    and cand.reply_step is not None and cand.input_step is not None
                    and cand.reply_step == cand.last_step
                    and not cand.ambiguous_input):
                actual_model = cand.reply_model
            warnings = [w for w in self.record.warnings if w != "model_mismatch"]
            if (actual_model is not None and self.record.requested_model
                    and actual_model != self.record.requested_model):
                warnings.append("model_mismatch")

            result_text = None
            reply_step = None
            if (not receipt_pending and not stale
                    and decision.state == "completed"
                    and decision.candidate_reply_step is not None
                    and cand.reply_text is not None):
                result_text = cand.reply_text
                reply_step = decision.candidate_reply_step
            elif not receipt_pending and not stale and decision.state == "completed":
                decision = replace(decision, state="uncertain",
                                   reason="result_incomplete", activity="unknown",
                                   candidate_reply_step=None)

            release = (not receipt_pending and not stale and (
                (target_failed and decision.state == "uncertain")
                or (decision.activity == "clear" and (
                    decision.state in TERMINAL_TASK_STATES
                    or decision.reason in ("ambiguous_input", "sensitive_result")))))
            if (not receipt_pending and not stale
                    and self.record.state in TERMINAL_TASK_STATES
                    and self.record.state == "failed"
                    and self.record.reason in ("initial_rejected", "first_input_rejected",
                                               "rejected")
                    and fresh_idle and not cand.pending and not cand.background_unknown
                    and not cand.partial_line and not cand.transcript_missing):
                release = True
                decision = replace(decision, activity="clear")

            published_input_step = (None if (
                conflict_target or cand.ambiguous_input or cand.history_changed)
                else cand.input_step)
            needs_commit = (
                release
                or decision.state != self.record.state
                or decision.reason != self.record.reason
                or upgrade_delivery is not None
                or (published_input_step is not None
                    and self.record.input_step != published_input_step)
                or actual_model != self.record.actual_model
                or observed_models != self.record.observed_models
                or warnings != self.record.warnings
                or self.record.pending_background != len(cand.pending)
                or (verified_target is not None and self.record.project_id is None)
                or self.slot.background != set(cand.pending)
                or self.slot.last_notice_step != cand.last_notice_step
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
            if release and decision.activity == "clear" and isinstance(cand.cursor, TranscriptCursor):
                clear_boundary = ClearWitness(
                    conversation_id=self.record.conversation_id,
                    project_id=self.record.project_id,
                    environment_id=self.record.environment_id,
                    cursor=cand.cursor,
                    full_witnesses=tuple(full_witnesses or ()),
                    ending=decision.reason or decision.state,
                )
            if needs_commit:
                self.manager.commit_observation(
                    self.record, self.slot,
                    state=decision.state,
                    reason=decision.reason,
                    activity=decision.activity,
                    input_step=published_input_step,
                    reply_step=reply_step,
                    reply_model=cand.reply_model if not conflict_target else None,
                    result_text=result_text,
                    observed_models=observed_models,
                    actual_model=actual_model,
                    warnings=warnings,
                    pending_background=len(cand.pending),
                    verified_target=verified_target,
                    background=set(cand.pending),
                    last_notice_step=cand.last_notice_step,
                    run_state=run_state,
                    stale=stale,
                    delivery=upgrade_delivery,
                    release=release,
                    clear_witness=clear_boundary,
                )
            if release:
                return

            # 决定下一轮等待期限。
            now = self.clock()
            if self.retry_at is not None:
                deadline = self.retry_at
            elif stale:
                index = min(self.poll_count, len(self.backoff) - 1)
                deadline = now + self.backoff[index]
            elif (decision.state == "uncertain"
                  and decision.reason in MISSING_REASONS):
                deadline = now + self.backoff[-1]
            elif decision.state in ("dispatching", "accepted", "running",
                                    "verifying", "needs_input"):
                index = min(self.poll_count, len(self.backoff) - 1)
                deadline = now + self.backoff[index]
            elif self.record.state in TERMINAL_TASK_STATES:
                index = min(self.poll_count, len(self.backoff) - 1)
                deadline = now + self.backoff[index]
            else:
                deadline = now + self.backoff[-1]
            outcome = await self._wait_change(deadline)
            if outcome == "time":
                if self.retry_at is None:
                    self.poll_count += 1
            else:
                self.poll_count = 0

    async def run(self) -> None:
        try:
            await self._loop()
        except asyncio.CancelledError:
            raise
        except Exception:
            LOGGER.error("observation failed code=internal_error")


async def wait_task(manager, task_id: str, timeout_seconds: int) -> dict:
    if manager.closing:
        raise TaskError("unavailable", "本机服务不可用。")
    record = manager.get_task(task_id)
    deadline = manager.clock() + timeout_seconds
    manager.request_recheck(task_id)
    first = True
    while True:
        if manager.closing:
            raise TaskError("unavailable", "本机服务不可用。")
        record = manager.get_task(task_id)
        state = record.state
        if state == "completed":
            data = snapshot(record, offset=0, limit=4096)
            data["wait_outcome"] = "finished"
            return data
        if state in TERMINAL_TASK_STATES:
            data = snapshot(record)
            data["wait_outcome"] = "finished"
            return data
        if state == "needs_input":
            data = snapshot(record)
            data["wait_outcome"] = "attention"
            return data
        if state == "uncertain":
            data = snapshot(record)
            data["wait_outcome"] = "uncertain"
            return data
        remaining = deadline - manager.clock()
        if remaining <= 0:
            data = snapshot(record)
            data["wait_outcome"] = "timeout"
            return data
        event = asyncio.Event()
        handle = manager.attach_waiter(record, event)
        try:
            if first:
                first = False
                manager.request_recheck(task_id)
            try:
                await asyncio.wait_for(event.wait(),
                                       timeout=min(remaining, WAIT_POLL))
            except TimeoutError:
                pass
        finally:
            manager.detach_waiter(handle, event)
