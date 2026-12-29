"""累积会话事实。普通步骤只更新当前状态，迟到全文仅回放受影响的输入或后台事件。"""

from __future__ import annotations

from copy import copy
from dataclasses import dataclass, field
from typing import Callable, Literal

import limits
import privacy
from storage.records import (
    background_task_id, extract_user_request, finished_task_id,
    resolved_shape, row_shape, trusted_model,
)

MAX_PENDING_NOTICES = limits.MAX_PENDING_EVENTS
MAX_PENDING_NOTICE_BYTES = limits.MAX_RESULT_BYTES
READ_ORDER = ("input", "reply", "background", "notice")


@dataclass(frozen=True)
class StepTransition:
    """使旧 Stop 失效的步骤。工具调用和取消对已接收的 Stop 有单独规则。"""

    invalidate_at: int | None = None
    cause: Literal["activity", "tool", "cancel"] = "activity"
    changed: bool = True


@dataclass(frozen=True)
class PendingRead:
    kind: str
    step: int
    row: dict


@dataclass
class EvidenceState:
    """历史接管与实时观察共用解析逻辑。仅实时观察需要匹配派发输入。"""

    cid: str
    input_matcher: Callable[[str], bool] | None = None
    initial_pending: frozenset[str] = frozenset()
    last_step: int = -1
    history_changed: bool = False
    notice_limit: bool = False
    sticky_resource_limit: bool = False

    # 只有这些事实可能被迟到的全文改写。原始行只在待补或可撤销时保留。
    unresolved: dict[str, dict[int, dict]] = field(
        default_factory=lambda: {kind: {} for kind in READ_ORDER})
    _full: dict[int, PendingRead] = field(default_factory=dict)
    _inputs: dict[int, str] = field(default_factory=dict)
    _background: dict[int, tuple[str, str | None]] = field(default_factory=dict)
    _model_first: dict[str, int] = field(default_factory=dict)
    _after_cancel: set[int] = field(default_factory=set)

    pending: set[str] = field(init=False)
    last_notice_step: int | None = None
    background_unknown: bool = False
    input_first_seen: bool = False
    input_unverified: bool = False
    _matched_step: int | None = None
    latest_input_step: int | None = None
    last_ambiguous_step: int | None = None
    first_input_mismatch: bool = False
    last_canceled_step: int | None = None
    reply_step: int | None = None
    reply_model: str | None = None
    reply_text: str | None = None
    sensitive_result: bool = False

    def __post_init__(self) -> None:
        self.pending = set(self.initial_pending)

    def copy(self) -> EvidenceState:
        """每轮只复制可写容器。已保存的主记录只读，交给读取器时另取副本。"""
        clone = copy(self)
        clone.unresolved = {kind: rows.copy() for kind, rows in self.unresolved.items()}
        clone._full = self._full.copy()
        clone._inputs = self._inputs.copy()
        clone._background = self._background.copy()
        clone._model_first = self._model_first.copy()
        clone._after_cancel = self._after_cancel.copy()
        clone.pending = self.pending.copy()
        return clone

    @property
    def input_step(self) -> int | None:
        if self.input_matcher is not None:
            return self._matched_step
        if (self.reply_step is not None and self.latest_input_step is not None
                and self.latest_input_step < self.reply_step):
            return self.latest_input_step
        return None

    @property
    def ambiguous_input(self) -> bool:
        return self.last_ambiguous_step is not None

    @property
    def after_canceled_activity(self) -> bool:
        return bool(self._after_cancel)

    @property
    def reply_incomplete(self) -> bool:
        return self.last_step in self.unresolved["reply"]

    @property
    def result_incomplete(self) -> bool:
        return self.reply_incomplete or bool(
            self.unresolved["notice"] or self.unresolved["background"])

    @property
    def resource_limit(self) -> bool:
        return self.sticky_resource_limit or self.notice_limit

    @property
    def model_steps(self) -> list[tuple[int, str]]:
        # 仅末步回复允许补记模型，插入次序即首次观察次序。
        return [(step, model) for model, step in self._model_first.items()]

    def _append_input_event(self, step: int, status: str) -> None:
        if self.input_matcher is None:
            if status != "valid":
                self.history_changed = True
                return
            self.latest_input_step = step
            self.input_first_seen = True
            return
        self.latest_input_step = step
        if status == "shape_invalid" or self.input_first_seen:
            self.last_ambiguous_step = step
            return
        self.input_first_seen = True
        if status == "pending":
            self.input_unverified = True
        elif status == "matched":
            self._matched_step = step
        else:
            self.first_input_mismatch = status == "mismatch"
            self.last_ambiguous_step = step

    def _recompute_inputs(self) -> None:
        self.input_first_seen = self.input_unverified = self.first_input_mismatch = False
        self._matched_step = self.latest_input_step = self.last_ambiguous_step = None
        for step, status in self._inputs.items():
            self._append_input_event(step, status)

    def _input(self, step: int, status: str) -> StepTransition:
        # 输入占位在首次读取时建立，替换其值不会改变顺序。
        late = step in self._inputs
        seen = self.input_first_seen
        if late:
            seen = any(i < step and s != "shape_invalid" for i, s in self._inputs.items())
        self._inputs[step] = status
        if late:
            self._recompute_inputs()
        else:
            self._append_input_event(step, status)
        if status in ("shape_invalid", "content_invalid", "mismatch") or (
                status == "matched" and seen):
            return StepTransition(step)
        return StepTransition()

    def _apply_background_event(self, step: int, kind: str, task_id: str | None) -> None:
        if kind == "background":
            if task_id is None:
                self.background_unknown = True
            else:
                self.pending.add(task_id)
        elif task_id is not None and task_id in self.pending:
            self.pending.remove(task_id)
            self.last_notice_step = step

    def _recompute_background(self) -> None:
        self.pending = set(self.initial_pending)
        self.last_notice_step = None
        self.background_unknown = False
        for step in sorted(self._background):
            self._apply_background_event(step, *self._background[step])

    def _record_background(self, step: int, kind: str, task_id: str | None) -> StepTransition:
        late = step < self.last_step or step in self._background
        self._background[step] = (kind, task_id)
        if late:
            self._recompute_background()
        else:
            self._apply_background_event(step, kind, task_id)
        # 未知任务 ID 的启动同样使旧 Stop 失效，通知则只清除匹配的后台 ID。
        return StepTransition(step if kind == "background" else None)

    def _mark_activity(self, step: int) -> None:
        if self.last_canceled_step is not None and step > self.last_canceled_step:
            self._after_cancel.add(step)

    def _clear_reply(self) -> None:
        self.reply_step = self.reply_model = self.reply_text = None
        self.sensitive_result = False

    def advance_boundary(self, step: int) -> None:
        if type(step) is int and step > self.last_step:
            # 仅末步可交付。前一条回复的正文、补读和撤销信息都不再需要。
            if self.reply_step is not None:
                self._full.pop(self.reply_step, None)
                self._clear_reply()
            self.unresolved["reply"].clear()
            self.last_step = step

    def _invalid_input(self, step: int, status: str) -> StepTransition:
        if self.input_matcher is None:
            self.history_changed = True
            return StepTransition()
        self._mark_activity(step)
        return self._input(step, status)

    def _apply_content(self, kind: str, step: int, content: str, tools: list | None,
                       model: str | None, main: dict | None) -> StepTransition:
        """主行、同步全文和迟到全文共用。同一主行的结构在首次读取时已核实。"""
        if kind == "input":
            raw = extract_user_request(content)
            if raw is None:
                return self._invalid_input(step, "content_invalid")
            self._mark_activity(step)
            if self.input_matcher is None:
                return self._input(step, "valid")
            try:
                matched = bool(self.input_matcher(raw))
            except Exception:
                matched = False
            if not matched:
                return self._input(step, "mismatch")
            transition = self._input(step, "matched")
        elif kind == "background":
            self._mark_activity(step)
            task_id = background_task_id(content, self.cid, step)
            transition = self._record_background(step, kind, task_id)
        elif kind == "notice":
            transition = self._record_background(step, kind, finished_task_id(content))
        elif kind == "reply":
            self._mark_activity(step)
            if model is not None:
                self._model_first.setdefault(model, step)
            if tools:
                return StepTransition(step, "tool")
            if not content.strip():
                return StepTransition()
            self.reply_step = step
            self.reply_model = model
            self.sensitive_result = privacy.contains_secret(content)
            self.reply_text = None if self.sensitive_result else content
            transition = StepTransition()
        else:
            raise ValueError("unknown row kind")

        if main is not None:
            self._full[step] = PendingRead(kind, step, main)
        return transition

    def _store_pending(self, kind: str, step: int, row: dict, code: str) -> StepTransition:
        if code == "resource_limit":
            self.sticky_resource_limit = True
            if kind == "reply":
                return StepTransition()
        if kind == "input" and self.input_first_seen:
            self._mark_activity(step)
            return self._input(step, "content_invalid")
        rows = self.unresolved[kind]
        if kind == "notice":
            used = sum(len(r.get("content", "").encode("utf-8", "replace"))
                       for r in rows.values())
            cost = len(row.get("content", "").encode("utf-8", "replace"))
            if len(rows) >= MAX_PENDING_NOTICES or used + cost > MAX_PENDING_NOTICE_BYTES:
                self.notice_limit = True
                return StepTransition()
        rows[step] = row.copy()
        if kind == "input":
            self._mark_activity(step)
            return self._input(step, "pending")
        if kind == "background":
            self._mark_activity(step)
            self._full[step] = PendingRead(kind, step, rows[step])
            return self._record_background(step, kind, None)
        return StepTransition()

    def apply_row(self, row: dict, *, resolved: dict | None = None,
                  error: str | None = None) -> StepTransition:
        step = row.get("step_index") if isinstance(row, dict) else None
        if type(step) is not int or step != self.last_step + 1:
            self.history_changed = True
            return StepTransition()
        self.advance_boundary(step)
        shape = row_shape(row)
        truncated = row.get("truncated_fields", [])
        if shape is None or any(field != "content" for field in truncated):
            self.history_changed = True
            return StepTransition()
        typ, source, status, content, tools, model = shape
        if model is not None:
            self._model_first.setdefault(model, step)
        full = resolved_shape(resolved) if resolved is not None else None
        if (truncated or resolved is not None) and full is None:
            error = error or "result_incomplete"

        if typ == "USER_INPUT":
            if source != "USER_EXPLICIT" or status != "DONE":
                return self._invalid_input(step, "shape_invalid")
            kind = "input"
        elif typ == "GENERIC" and status == "RUNNING":
            kind = "background"
        elif typ == "SYSTEM_MESSAGE" and source == "SYSTEM" and status == "DONE":
            kind = "notice"
        elif typ == "PLANNER_RESPONSE" and source == "MODEL" and status == "DONE":
            kind = "reply"
        else:
            if error is not None:
                self.history_changed = True
            elif status == "CANCELED":
                self.last_canceled_step = step
                self._after_cancel.clear()
                return StepTransition(step, "cancel")
            elif typ in ("GENERIC", "PLANNER_RESPONSE"):
                self._mark_activity(step)
                if typ == "PLANNER_RESPONSE" and tools:
                    return StepTransition(step)
            return StepTransition()

        if error is not None:
            return self._store_pending(kind, step, row, error)
        if truncated and full is not None:
            content, tools, full_model = full
            model = full_model or model
        return self._apply_content(kind, step, content, tools, model,
                                   row.copy() if truncated else None)

    def pending_reads(self) -> list[PendingRead]:
        return [PendingRead(kind, step, row.copy()) for kind in READ_ORDER
                for step, row in sorted(self.unresolved[kind].items())]

    def resolve_pending(self, item: PendingRead, resolved: dict | None,
                        error: str | None = None) -> StepTransition:
        kind, step = item.kind, item.step
        rows = self.unresolved[kind]
        if step not in rows:
            return StepTransition(changed=False)
        full = resolved_shape(resolved) if resolved is not None else None
        if error is not None or full is None:
            limited = error == "resource_limit"
            if limited:
                self.sticky_resource_limit = True
                if kind == "reply":
                    del rows[step]
                    self._mark_activity(step)
            return StepTransition(changed=limited or kind == "reply")

        main = rows.pop(step)
        content, tools, model = full
        return self._apply_content(kind, step, content, tools,
                                   model or trusted_model(main.get("model")), main)

    def invalidate_full_events(self) -> StepTransition:
        """全文指纹失效时按原步骤恢复待补项。每类受影响的事实只重算一次。"""
        if not self._full:
            return StepTransition(changed=False)
        affected = set()
        for step, item in self._full.items():
            affected.add(item.kind)
            self.unresolved[item.kind][step] = item.row
            if item.kind == "input":
                self._inputs[step] = "pending"
            else:
                self._after_cancel.discard(step)
                if item.kind == "reply":
                    self._clear_reply()
                    self.sticky_resource_limit = False
                else:
                    self._background.pop(step)
        self._full.clear()
        if "input" in affected:
            self._recompute_inputs()
        if affected & {"background", "notice"}:
            self._recompute_background()
        return StepTransition()
