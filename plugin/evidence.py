"""会话记录的统一纯解析与事实累积；不访问文件、网络或任务表。"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Callable

import limits
import privacy

MAX_PENDING_NOTICES = limits.MAX_PENDING_EVENTS
MAX_PENDING_NOTICE_BYTES = limits.MAX_RESULT_BYTES

START = re.compile(
    r"(?:^|\n)Tool is running as a background task with task id: ([A-Za-z0-9_-]+/task-[0-9]+)\r?(?=\n|$)"
)
ENVELOPE_TOKEN = re.compile(r"(?m)^<SYSTEM_MESSAGE>")
NOTICE_HEADER = re.compile(
    r'^\[Message\] timestamp=\S+ sender=([A-Za-z0-9_-]+/task-[0-9]+) '
    r'priority=\w+ content=Task id "([A-Za-z0-9_-]+/task-[0-9]+)" finished with result:'
)
USER_REQUEST_OPEN = "<USER_REQUEST>\n"
USER_REQUEST_CLOSE = "\n</USER_REQUEST>"
EXTERNAL_BLOCKS = ("ADDITIONAL_METADATA", "USER_SETTINGS_CHANGE")


def finished_task_id(text: str) -> str | None:
    """只解析行首完整系统信封内的首个完成通知。"""
    opening = ENVELOPE_TOKEN.search(text)
    if opening is None:
        return None
    line_end = text.find("\n", opening.end())
    if line_end < 0:
        return None
    if text[opening.start():line_end].rstrip("\r") != "<SYSTEM_MESSAGE>":
        return None
    header = text[line_end + 1:].split("\n", 1)[0]
    if header.endswith("\r"):
        header = header[:-1]
    notice = NOTICE_HEADER.match(header)
    if notice is None or notice.group(1) != notice.group(2):
        return None
    return notice.group(1)


def _valid_user_tail(tail: str) -> bool:
    pos = 0
    size = len(tail)
    while True:
        while pos < size and tail[pos] in " \t\r\n":
            pos += 1
        if pos == size:
            return True
        matched = False
        for tag in EXTERNAL_BLOCKS:
            open_tag = f"<{tag}>"
            if not tail.startswith(open_tag, pos):
                continue
            end = tail.find(f"</{tag}>", pos + len(open_tag))
            if end < 0:
                return False
            pos = end + len(f"</{tag}>")
            matched = True
            break
        if not matched:
            return False


def extract_user_request(content: str) -> str | None:
    """精确取出 <USER_REQUEST> 单层外框内的原始正文；尾随允许已识别元数据块。"""
    if not isinstance(content, str) or not content.startswith(USER_REQUEST_OPEN):
        return None
    start = len(USER_REQUEST_OPEN)
    index = content.find(USER_REQUEST_CLOSE, start)
    if index < 0:
        return None
    tail = content[index + len(USER_REQUEST_CLOSE):]
    if not _valid_user_tail(tail):
        return None
    return content[start:index]


def trusted_model(value) -> str | None:
    if isinstance(value, str) and value and not privacy.contains_secret(value):
        return value
    return None


def background_task_id(content: str, cid: str, idx: int) -> str | None:
    starts = list(START.finditer(content))
    expected = f"{cid}/task-{idx}"
    if len(starts) != 1 or starts[0].group(1) != expected:
        return None
    return expected


def needs_full_row(row: dict) -> bool:
    """主行是否需要补齐完整正文；只检查结构，不解释记录语义。"""
    if not isinstance(row, dict):
        return False
    truncated = row.get("truncated_fields", [])
    if (not isinstance(truncated, list)
            or not all(isinstance(item, str) for item in truncated)):
        return False
    if any(item != "content" for item in truncated):
        return False
    return "content" in truncated


@dataclass(frozen=True)
class RowEvent:
    step: int
    kind: str
    model_values: tuple[str, ...] = ()
    input_status: str | None = None
    task_id: str | None = None
    reply_text: str | None = None
    reply_model: str | None = None
    sensitive: bool = False
    from_full: bool = False
    main_row: dict | None = None
    activity_kind: bool = False


@dataclass(frozen=True)
class StepTransition:
    event: RowEvent | None = None
    stop_invalidation_step: int | None = None
    changed: bool = True


@dataclass(frozen=True)
class PendingRead:
    kind: str
    step: int
    row: dict


@dataclass
class EvidenceState:
    """按步骤累积的会话事实，历史基线与实时观察共用同一套解析。"""

    cid: str
    input_matcher: Callable[[str], bool] | None = None
    initial_pending: frozenset[str] = frozenset()
    last_step: int = -1
    events: dict[int, RowEvent] = field(default_factory=dict)
    model_by_step: dict[int, list[str]] = field(default_factory=dict)
    input_unresolved: dict[int, dict] = field(default_factory=dict)
    reply_unresolved: dict[int, dict] = field(default_factory=dict)
    notice_unresolved: dict[int, dict] = field(default_factory=dict)
    background_unresolved: dict[int, dict] = field(default_factory=dict)
    history_changed: bool = False
    notice_limit: bool = False
    sticky_resource_limit: bool = False

    # 事件索引与增量维护状态；copy 时浅拷贝容器并共享不可变事件对象。
    _input_steps: set[int] = field(default_factory=set, init=False, repr=False)
    _input_steps_list: list[int] = field(default_factory=list, init=False, repr=False)
    _background_steps: set[int] = field(default_factory=set, init=False, repr=False)
    _canceled_steps: set[int] = field(default_factory=set, init=False, repr=False)
    _activity_steps: set[int] = field(default_factory=set, init=False, repr=False)
    _full_steps: set[int] = field(default_factory=set, init=False, repr=False)
    _model_first: dict[str, tuple[int, int]] = field(default_factory=dict, init=False, repr=False)
    _max_event_step: int | None = field(default=None, init=False, repr=False)
    _max_activity_step: int | None = field(default=None, init=False, repr=False)

    # 派生事实
    pending: set[str] = field(default_factory=set)
    last_notice_step: int | None = None
    background_unknown: bool = False
    model_steps: list[tuple[int, str]] = field(default_factory=list)
    input_first_seen: bool = False
    input_unverified: bool = False
    input_step: int | None = None
    latest_input_step: int | None = None
    ambiguous_input: bool = False
    last_ambiguous_step: int | None = None
    first_input_mismatch: bool = False
    last_canceled_step: int | None = None
    after_canceled_activity: bool = False
    reply_step: int | None = None
    reply_model: str | None = None
    reply_text: str | None = None
    sensitive_result: bool = False
    reply_incomplete: bool = False
    reply_source_row: dict | None = None
    resource_limit: bool = False

    def __post_init__(self) -> None:
        self._recompute()

    @property
    def ownership(self) -> bool:
        return self.input_matcher is not None

    @property
    def result_incomplete(self) -> bool:
        return (self.reply_incomplete
                or bool(self.notice_unresolved)
                or bool(self.background_unresolved))

    @property
    def input_steps(self) -> tuple[int, ...]:
        return tuple(self._input_steps_list)

    @property
    def input_main_row(self) -> dict | None:
        if not self.input_unresolved:
            return None
        step = min(self.input_unresolved)
        row = self.input_unresolved[step]
        return dict(row) if isinstance(row, dict) else None

    def copy(self) -> "EvidenceState":
        clone = EvidenceState.__new__(EvidenceState)
        for name, value in self.__dict__.items():
            if name == "events":
                clone.events = dict(value)
            elif name == "model_by_step":
                clone.model_by_step = dict(value)
            elif name in ("input_unresolved", "reply_unresolved",
                          "notice_unresolved", "background_unresolved"):
                clone.__dict__[name] = dict(value)
            elif name in ("pending", "_input_steps", "_background_steps",
                          "_canceled_steps", "_activity_steps", "_full_steps"):
                clone.__dict__[name] = set(value)
            elif name == "model_steps":
                clone.model_steps = list(value)
            elif name == "_input_steps_list":
                clone._input_steps_list = list(value)
            elif name == "_model_first":
                clone._model_first = dict(value)
            elif name == "reply_source_row" and isinstance(value, dict):
                clone.reply_source_row = dict(value)
            else:
                clone.__dict__[name] = value
        return clone

    # ---------- 事件索引与派生事实增量更新 ----------

    @staticmethod
    def _is_background_event(event: RowEvent) -> bool:
        return event.kind in ("background_start", "background_unknown", "notice")

    def _index_event(self, step: int, event: RowEvent) -> None:
        if event.kind == "input":
            self._input_steps.add(step)
        if self._is_background_event(event):
            self._background_steps.add(step)
        if event.kind == "canceled":
            self._canceled_steps.add(step)
        if event.activity_kind:
            self._activity_steps.add(step)
            if self._max_activity_step is None or step > self._max_activity_step:
                self._max_activity_step = step
        if event.from_full:
            self._full_steps.add(step)
        if self._max_event_step is None or step > self._max_event_step:
            self._max_event_step = step

    def _unindex_event(self, step: int, event: RowEvent) -> None:
        if event.kind == "input":
            self._input_steps.discard(step)
        if self._is_background_event(event):
            self._background_steps.discard(step)
        if event.kind == "canceled":
            self._canceled_steps.discard(step)
        if event.activity_kind:
            self._activity_steps.discard(step)
            if step == self._max_activity_step:
                self._max_activity_step = None
        self._full_steps.discard(step)

    def _rebuild_indexes(self) -> None:
        self._input_steps.clear()
        self._background_steps.clear()
        self._canceled_steps.clear()
        self._activity_steps.clear()
        self._full_steps.clear()
        self._max_event_step = None
        self._max_activity_step = None
        for step, event in self.events.items():
            self._index_event(step, event)

    def _set_event(self, step: int, event: RowEvent, *, refresh: bool = True) -> None:
        old = self.events.get(step)
        if old is not None:
            self._unindex_event(step, old)
        append = (old is None and step == self.last_step
                  and (self._max_event_step is None
                       or step > self._max_event_step))
        self.events[step] = event
        self._index_event(step, event)
        if not refresh:
            return
        if append:
            self._apply_appended_event(step, event)
        else:
            self._refresh_event_sections(old, event)

    def _pop_event(self, step: int) -> RowEvent | None:
        old = self.events.pop(step, None)
        if old is not None:
            self._unindex_event(step, old)
        return old

    def _apply_appended_event(self, step: int, event: RowEvent) -> None:
        kind = event.kind
        if kind == "input":
            self._append_input_event(step, event)
        elif kind == "background_start":
            if event.task_id is not None:
                self.pending.add(event.task_id)
        elif kind == "background_unknown":
            self.background_unknown = True
        elif kind == "notice":
            task_id = event.task_id
            if task_id is not None and task_id in self.pending:
                self.pending.discard(task_id)
                if self.last_notice_step is None or step > self.last_notice_step:
                    self.last_notice_step = step
        if kind == "canceled":
            self.last_canceled_step = step
            self.after_canceled_activity = False
        elif (self.last_canceled_step is not None
              and step > self.last_canceled_step and event.activity_kind):
            self.after_canceled_activity = True
        self._refresh_reply()

    def _append_input_event(self, step: int, event: RowEvent) -> None:
        status = event.input_status
        if not self.ownership:
            if status != "valid":
                self.history_changed = True
                return
            self._input_steps_list.append(step)
            self.latest_input_step = step
            self.input_first_seen = True
            return
        self._input_steps_list.append(step)
        self.latest_input_step = step
        if status == "shape_invalid":
            self.ambiguous_input = True
            self.last_ambiguous_step = step
            return
        if self.input_first_seen:
            self.ambiguous_input = True
            self.last_ambiguous_step = step
            return
        self.input_first_seen = True
        if status == "pending":
            self.input_unverified = True
        elif status == "matched":
            self.input_step = step
        elif status == "mismatch":
            self.first_input_mismatch = True
            self.ambiguous_input = True
            self.last_ambiguous_step = step
        elif status == "content_invalid":
            self.ambiguous_input = True
            self.last_ambiguous_step = step

    def _refresh_event_sections(self, old: RowEvent | None, new: RowEvent) -> None:
        if ((old is not None and old.kind == "input")
                or new.kind == "input"):
            self._recompute_inputs()
        if ((old is not None and self._is_background_event(old))
                or self._is_background_event(new)):
            self._recompute_background()
        self._refresh_canceled()
        self._refresh_reply()

    def _recompute_inputs(self) -> None:
        self.input_first_seen = False
        self.input_unverified = False
        self.input_step = None
        self.latest_input_step = None
        self._input_steps_list = []
        self.ambiguous_input = False
        self.last_ambiguous_step = None
        self.first_input_mismatch = False
        input_steps: list[int] = []
        steps = sorted(self._input_steps)
        if self.ownership:
            seen = False
            for step in steps:
                event = self.events.get(step)
                if event is None or event.kind != "input":
                    continue
                status = event.input_status
                input_steps.append(step)
                self.latest_input_step = step
                if status == "shape_invalid":
                    self.ambiguous_input = True
                    self.last_ambiguous_step = step
                    continue
                if seen:
                    self.ambiguous_input = True
                    self.last_ambiguous_step = step
                    continue
                seen = True
                self.input_first_seen = True
                if status == "pending":
                    self.input_unverified = True
                elif status == "matched":
                    self.input_step = step
                elif status == "mismatch":
                    self.first_input_mismatch = True
                    self.ambiguous_input = True
                    self.last_ambiguous_step = step
                elif status == "content_invalid":
                    self.ambiguous_input = True
                    self.last_ambiguous_step = step
            self._input_steps_list = input_steps
        else:
            for step in steps:
                event = self.events.get(step)
                if event is None or event.kind != "input":
                    continue
                if event.input_status != "valid":
                    self.history_changed = True
                    continue
                input_steps.append(step)
                self.latest_input_step = step
            self._input_steps_list = input_steps
            self.input_first_seen = bool(input_steps)

    def _recompute_background(self) -> None:
        pending = set(self.initial_pending)
        last_notice: int | None = None
        background_unknown = False
        for step in sorted(self._background_steps):
            event = self.events.get(step)
            if event is None:
                continue
            if event.kind == "background_start" and event.task_id is not None:
                pending.add(event.task_id)
            elif event.kind == "background_unknown":
                background_unknown = True
            elif event.kind == "notice":
                task_id = event.task_id
                if task_id is not None and task_id in pending:
                    pending.discard(task_id)
                    if last_notice is None or step > last_notice:
                        last_notice = step
        self.pending = pending
        self.last_notice_step = last_notice
        self.background_unknown = background_unknown

    def _refresh_canceled(self) -> None:
        last_canceled = max(self._canceled_steps) if self._canceled_steps else None
        self.last_canceled_step = last_canceled
        if self._max_activity_step is None and self._activity_steps:
            self._max_activity_step = max(self._activity_steps)
        self.after_canceled_activity = bool(
            last_canceled is not None
            and self._max_activity_step is not None
            and self._max_activity_step > last_canceled)

    def _refresh_reply(self) -> None:
        self.reply_step = None
        self.reply_model = None
        self.reply_text = None
        self.sensitive_result = False
        self.reply_incomplete = False
        self.reply_source_row = None
        last_event = self.events.get(self.last_step)
        if last_event is not None and last_event.kind == "reply":
            self.reply_step = self.last_step
            self.reply_model = last_event.reply_model
            self.reply_text = last_event.reply_text
            self.sensitive_result = last_event.sensitive
            if last_event.from_full and isinstance(last_event.main_row, dict):
                self.reply_source_row = dict(last_event.main_row)
        elif last_event is not None and last_event.kind == "reply_invalid":
            self.reply_incomplete = True
        if self.last_step in self.reply_unresolved:
            self.reply_incomplete = True
            self.reply_step = None
            self.reply_model = None
            self.reply_text = None
            self.sensitive_result = False
            self.reply_source_row = None
        self.resource_limit = bool(self.sticky_resource_limit or self.notice_limit)
        if last_event is not None and last_event.kind == "reply_resource":
            self.resource_limit = True
        if not self.ownership:
            self.input_step = None
            if (self.reply_step is not None
                    and self.latest_input_step is not None
                    and self.latest_input_step < self.reply_step):
                self.input_step = self.latest_input_step

    def _refresh_model_steps(self) -> None:
        self.model_steps = [
            (step, model)
            for model, (step, _index) in sorted(
                self._model_first.items(), key=lambda item: item[1])
        ]

    # ---------- 派生事实重算 ----------

    def _recompute(self) -> None:
        """完整重建派生事实；仅用于初始化或异常回退，正常追加走增量更新。"""
        self._rebuild_indexes()
        self._model_first = {}
        models: list[tuple[int, str]] = []
        for step in sorted(self.model_by_step):
            for index, model in enumerate(self.model_by_step[step]):
                if model not in self._model_first:
                    self._model_first[model] = (step, index)
                    models.append((step, model))
        self.model_steps = models
        self._recompute_inputs()
        self._recompute_background()
        self._refresh_canceled()
        self._refresh_reply()

    # ---------- 结构校验与事件写入 ----------

    @staticmethod
    def _shape(row: dict) -> tuple[str, str, str, str, list | None, str | None] | None:
        if not isinstance(row, dict):
            return None
        kind = row.get("type")
        source = row.get("source")
        status = row.get("status")
        if not all(isinstance(value, str) for value in (kind, source, status)):
            return None
        truncated = row.get("truncated_fields", [])
        if (not isinstance(truncated, list)
                or not all(isinstance(item, str) for item in truncated)):
            return None
        content = row.get("content", "")
        if not isinstance(content, str):
            return None
        tool_calls = row.get("tool_calls")
        if tool_calls is not None and not isinstance(tool_calls, list):
            return None
        model = trusted_model(row.get("model"))
        return kind, source, status, content, tool_calls, model

    def advance_boundary(self, step: int) -> None:
        if type(step) is int and step > self.last_step:
            self.last_step = step
            self._refresh_reply()

    def _add_model(self, step: int, model: str | None) -> None:
        if model is None:
            return
        values = self.model_by_step.get(step)
        if values is None:
            new_values = [model]
        else:
            if model in values:
                return
            new_values = list(values)
            new_values.append(model)
        self.model_by_step[step] = new_values
        if model not in self._model_first:
            self._model_first[model] = (step, len(new_values) - 1)
            self._refresh_model_steps()

    def _prune_before_new_step(self, step: int) -> None:
        previous = self.events.get(self.last_step)
        if (self.last_step >= 0 and previous is not None
                and previous.kind == "reply"):
            self._set_event(self.last_step, RowEvent(
                step=previous.step, kind="reply_old",
                model_values=previous.model_values,
                reply_model=previous.reply_model,
                activity_kind=previous.activity_kind), refresh=False)
        # 旧步骤的未决回复在后续步骤到达后不再作为候选，保留其他待补项。
        for key in [key for key in self.reply_unresolved if key < step]:
            self.reply_unresolved.pop(key, None)
        self._pop_event(step)

    def _store_notice_unresolved(self, row: dict, idx: int) -> bool:
        if idx in self.notice_unresolved:
            return True
        content = row.get("content", "")
        cost = len(content.encode("utf-8", "replace")) if isinstance(content, str) else 0
        used = sum(
            len(item.get("content", "").encode("utf-8", "replace"))
            if isinstance(item.get("content", ""), str) else 0
            for item in self.notice_unresolved.values()
        )
        if (len(self.notice_unresolved) >= MAX_PENDING_NOTICES
                or used + cost > MAX_PENDING_NOTICE_BYTES):
            self.notice_limit = True
            return False
        self.notice_unresolved[idx] = dict(row)
        return True

    @staticmethod
    def _resolved_shape(resolved: dict) -> tuple[str, list | None, str | None] | None:
        if not isinstance(resolved, dict):
            return None
        content = resolved.get("content")
        truncated = resolved.get("truncated_fields", [])
        tools = resolved.get("tool_calls")
        if (not isinstance(content, str)
                or not isinstance(truncated, list)
                or not all(isinstance(item, str) for item in truncated)
                or truncated
                or (tools is not None and not isinstance(tools, list))):
            return None
        return content, tools, trusted_model(resolved.get("model"))

    def _input_event(self, idx: int, content: str, *, seen_before: bool,
                     from_full: bool = False,
                     main_row: dict | None = None) -> StepTransition:
        raw = extract_user_request(content)
        if raw is None:
            if self.ownership:
                event = RowEvent(idx, "input", input_status="content_invalid",
                                 activity_kind=True)
                self._set_event(idx, event)
                return StepTransition(event=event, stop_invalidation_step=idx)
            self.history_changed = True
            self._refresh_reply()
            return StepTransition()
        if not self.ownership:
            event = RowEvent(
                idx, "input", input_status="valid",
                model_values=tuple(self.model_by_step.get(idx, ())),
                activity_kind=True)
            self._set_event(idx, event)
            return StepTransition(event=event)
        try:
            matched = bool(self.input_matcher(raw))
        except Exception:
            matched = False
        status = "matched" if matched else "mismatch"
        event = RowEvent(
            idx, "input", input_status=status,
            model_values=tuple(self.model_by_step.get(idx, ())),
            from_full=from_full and matched,
            main_row=dict(main_row) if matched and from_full and main_row is not None else None,
            activity_kind=True)
        self._set_event(idx, event)
        stop_invalidation = idx if (not matched or seen_before) else None
        return StepTransition(event=event, stop_invalidation_step=stop_invalidation)

    def _background_event(self, idx: int, content: str | None, *,
                          from_full: bool = False,
                          main_row: dict | None = None) -> StepTransition:
        task_id = background_task_id(content, self.cid, idx) if content is not None else None
        if task_id is None:
            event = RowEvent(
                idx, "background_unknown",
                model_values=tuple(self.model_by_step.get(idx, ())),
                from_full=from_full, main_row=main_row,
                activity_kind=True)
            self._set_event(idx, event)
            # 无法核实任务 ID 的后台启动同样属于新执行证据，保守使旧 Stop 失效。
            return StepTransition(event=event, stop_invalidation_step=idx)
        event = RowEvent(
            idx, "background_start", task_id=task_id,
            model_values=tuple(self.model_by_step.get(idx, ())),
            from_full=from_full, main_row=main_row,
            activity_kind=True)
        self._set_event(idx, event)
        return StepTransition(event=event, stop_invalidation_step=idx)

    def _notice_event(self, idx: int, content: str | None, *,
                      from_full: bool = False,
                      main_row: dict | None = None) -> StepTransition:
        task_id = finished_task_id(content) if content is not None else None
        event = RowEvent(
            idx, "notice" if content is not None else "other", task_id=task_id,
            model_values=tuple(self.model_by_step.get(idx, ())),
            from_full=from_full, main_row=main_row)
        self._set_event(idx, event)
        return StepTransition(event=event)

    def _reply_event(self, idx: int, content: str | None, tool_calls,
                     *, main_model: str | None, resolved_model: str | None = None,
                     from_full: bool = False,
                     main_row: dict | None = None) -> StepTransition:
        if content is None:
            event = RowEvent(idx, "other",
                             model_values=tuple(self.model_by_step.get(idx, ())),
                             activity_kind=True)
            self._set_event(idx, event)
            return StepTransition(changed=True)
        reply_model = resolved_model or main_model
        if tool_calls is not None and not isinstance(tool_calls, list):
            event = RowEvent(
                idx, "reply_invalid",
                model_values=tuple(self.model_by_step.get(idx, ())),
                activity_kind=True)
        elif tool_calls:
            event = RowEvent(
                idx, "reply_tool",
                model_values=tuple(self.model_by_step.get(idx, ())),
                reply_model=reply_model, activity_kind=True)
        elif content.strip():
            sensitive = privacy.contains_secret(content)
            event = RowEvent(
                idx, "reply",
                model_values=tuple(self.model_by_step.get(idx, ())),
                reply_text=None if sensitive else content,
                reply_model=reply_model, sensitive=sensitive,
                from_full=from_full, main_row=main_row,
                activity_kind=True)
        else:
            event = RowEvent(
                idx, "reply_empty",
                model_values=tuple(self.model_by_step.get(idx, ())),
                activity_kind=True)
        self._set_event(idx, event)
        return StepTransition(event=event)

    def _store_pending(self, idx: int, row: dict, code: str) -> StepTransition:
        kind = row.get("type")
        source = row.get("source")
        status = row.get("status")
        self._prune_before_new_step(idx)
        self.last_step = idx
        if kind == "USER_INPUT":
            if source != "USER_EXPLICIT" or status != "DONE":
                if self.ownership:
                    event = RowEvent(idx, "input", input_status="shape_invalid",
                                     activity_kind=True)
                    self._set_event(idx, event)
                    return StepTransition(event=event, stop_invalidation_step=idx)
                self.history_changed = True
                self._refresh_reply()
                return StepTransition()
            seen_before = self.input_first_seen
            if seen_before:
                if code == "resource_limit":
                    self.sticky_resource_limit = True
                event = RowEvent(idx, "input", input_status="content_invalid",
                                 activity_kind=True)
                self._set_event(idx, event)
                return StepTransition(event=event, stop_invalidation_step=idx)
            self.input_unresolved[idx] = dict(row)
            if code == "resource_limit":
                self.sticky_resource_limit = True
            event = RowEvent(idx, "input", input_status="pending",
                             activity_kind=True)
            self._set_event(idx, event)
            return StepTransition(event=event)
        if kind == "GENERIC" and status == "RUNNING":
            if code == "resource_limit":
                self.sticky_resource_limit = True
            self.background_unresolved[idx] = dict(row)
            return self._background_event(
                idx, None, from_full=True, main_row=dict(row))
        if kind == "SYSTEM_MESSAGE" and source == "SYSTEM" and status == "DONE":
            if code == "resource_limit":
                self.sticky_resource_limit = True
            if not self._store_notice_unresolved(row, idx):
                self._set_event(idx, RowEvent(idx, "other"))
                return StepTransition()
            self._set_event(idx, RowEvent(idx, "other"))
            return StepTransition()
        if kind == "PLANNER_RESPONSE" and source == "MODEL" and status == "DONE":
            if code == "resource_limit":
                self.sticky_resource_limit = True
                event = RowEvent(idx, "reply_resource")
                self._set_event(idx, event)
                return StepTransition(event=event)
            self.reply_unresolved[idx] = dict(row)
            self._set_event(idx, RowEvent(idx, "other"))
            return StepTransition(changed=True)
        # 其他行不依赖正文，但截断内容无法核实正文时保守视为历史异常。
        self.history_changed = True
        self._refresh_reply()
        return StepTransition(changed=True)

    def apply_full_error(self, row: dict, code: str) -> StepTransition:
        if not isinstance(row, dict):
            self.history_changed = True
            return StepTransition()
        idx = row.get("step_index")
        if type(idx) is not int or idx != self.last_step + 1:
            self.history_changed = True
            return StepTransition()
        shape = self._shape(row)
        if shape is None:
            self.last_step = idx
            self.history_changed = True
            self._refresh_reply()
            return StepTransition()
        self._add_model(idx, shape[5])
        return self._store_pending(idx, row, code)

    def apply_row(self, row: dict, *, resolved: dict | None = None) -> StepTransition:
        if not isinstance(row, dict):
            self.history_changed = True
            return StepTransition()
        idx = row.get("step_index")
        if type(idx) is not int or idx != self.last_step + 1:
            self.history_changed = True
            return StepTransition()
        main_shape = self._shape(row)
        if main_shape is None:
            self.last_step = idx
            self.history_changed = True
            self._refresh_reply()
            return StepTransition()
        kind, source, status, main_content, tool_calls, main_model = main_shape
        truncated = row.get("truncated_fields", [])
        if any(field != "content" for field in truncated):
            self.last_step = idx
            self.history_changed = True
            self._refresh_reply()
            return StepTransition()
        from_full = False
        main_row: dict | None = None
        resolved_model: str | None = None
        content = main_content
        if "content" in truncated:
            full = self._resolved_shape(resolved) if resolved is not None else None
            if full is None:
                return self.apply_full_error(row, "result_incomplete")
            content, tool_calls, resolved_model = full
            model = resolved_model or main_model
            from_full = True
            main_row = dict(row)
        else:
            if resolved is not None:
                full = self._resolved_shape(resolved)
                if full is None:
                    return self.apply_full_error(row, "result_incomplete")
            model = main_model
        self._prune_before_new_step(idx)
        self.last_step = idx
        self._add_model(idx, main_model)
        if kind == "PLANNER_RESPONSE" and source == "MODEL" and status == "DONE":
            self._add_model(idx, resolved_model)

        activity_kind = kind in ("USER_INPUT", "GENERIC", "PLANNER_RESPONSE")
        if kind == "USER_INPUT":
            if source != "USER_EXPLICIT" or status != "DONE":
                if self.ownership:
                    event = RowEvent(idx, "input", input_status="shape_invalid",
                                     activity_kind=True)
                    self._set_event(idx, event)
                    return StepTransition(event=event, stop_invalidation_step=idx)
                self.history_changed = True
                self._refresh_reply()
                return StepTransition()
            seen_before = self.input_first_seen
            return self._input_event(
                idx, content, seen_before=seen_before, from_full=from_full,
                main_row=main_row)
        if kind == "GENERIC" and status == "RUNNING":
            return self._background_event(
                idx, content, from_full=from_full, main_row=main_row)
        if kind == "SYSTEM_MESSAGE" and source == "SYSTEM" and status == "DONE":
            return self._notice_event(idx, content, from_full=from_full,
                                      main_row=main_row)
        if kind == "PLANNER_RESPONSE" and source == "MODEL" and status == "DONE":
            return self._reply_event(
                idx, content, tool_calls, main_model=main_model,
                resolved_model=resolved_model, from_full=from_full,
                main_row=main_row)
        stop_invalidation: int | None = None
        if status == "CANCELED":
            event = RowEvent(
                idx, "canceled",
                model_values=tuple(self.model_by_step.get(idx, ())),
                activity_kind=activity_kind)
        else:
            event = RowEvent(
                idx, "other",
                model_values=tuple(self.model_by_step.get(idx, ())),
                activity_kind=activity_kind)
            if kind == "PLANNER_RESPONSE" and tool_calls:
                stop_invalidation = idx
        self._set_event(idx, event)
        return StepTransition(event=event, stop_invalidation_step=stop_invalidation)

    def pending_reads(self) -> list[PendingRead]:
        reads: list[PendingRead] = []
        for idx in sorted(self.input_unresolved):
            reads.append(PendingRead("input", idx, dict(self.input_unresolved[idx])))
        for idx in sorted(self.reply_unresolved):
            reads.append(PendingRead("reply", idx, dict(self.reply_unresolved[idx])))
        for idx in sorted(self.background_unresolved):
            reads.append(PendingRead("background", idx,
                                     dict(self.background_unresolved[idx])))
        for idx in sorted(self.notice_unresolved):
            reads.append(PendingRead("notice", idx, dict(self.notice_unresolved[idx])))
        return reads

    def apply_pending_error(self, kind: str, step: int, code: str) -> StepTransition:
        changed = False
        if kind == "input":
            if code == "resource_limit":
                self.sticky_resource_limit = True
                changed = True
            self._refresh_reply()
            return StepTransition(changed=changed)
        if kind == "reply":
            if code == "resource_limit":
                self.reply_unresolved.pop(step, None)
                self.sticky_resource_limit = True
                self._set_event(step, RowEvent(step, "reply_resource",
                                               activity_kind=True))
                changed = True
            else:
                self.reply_unresolved[step] = dict(self.reply_unresolved[step])
                changed = True
            self._refresh_reply()
            return StepTransition(changed=changed)
        if kind == "background":
            if code == "resource_limit":
                self.sticky_resource_limit = True
                changed = True
            self._refresh_reply()
            return StepTransition(changed=changed)
        if kind == "notice":
            if code == "resource_limit":
                self.sticky_resource_limit = True
                changed = True
            self._refresh_reply()
            return StepTransition(changed=changed)
        return StepTransition(changed=False)

    def apply_resolved_pending(self, kind: str, step: int,
                               resolved: dict) -> StepTransition:
        full = self._resolved_shape(resolved)
        if full is None:
            return self.apply_pending_error(kind, step, "result_incomplete")
        content, tools, resolved_model = full
        if kind == "input":
            main = self.input_unresolved.pop(step, None)
            if not isinstance(main, dict):
                return StepTransition(changed=True)
            seen_before = False
            for input_step in sorted(self._input_steps):
                if input_step >= step:
                    break
                earlier = self.events.get(input_step)
                if (earlier is not None and earlier.kind == "input"
                        and earlier.input_status != "shape_invalid"):
                    seen_before = True
                    break
            return self._input_event(
                step, content, seen_before=seen_before, from_full=True,
                main_row=main)
        if kind == "reply":
            main = self.reply_unresolved.pop(step, None)
            if not isinstance(main, dict):
                return StepTransition(changed=True)
            main_model = trusted_model(main.get("model"))
            if resolved_model is not None:
                self._add_model(step, resolved_model)
            return self._reply_event(
                step, content, tools, main_model=main_model,
                resolved_model=resolved_model, from_full=True, main_row=main)
        if kind == "background":
            main = self.background_unresolved.pop(step, None)
            if not isinstance(main, dict):
                return StepTransition(changed=True)
            return self._background_event(
                step, content, from_full=True, main_row=main)
        if kind == "notice":
            main = self.notice_unresolved.pop(step, None)
            if not isinstance(main, dict):
                return StepTransition(changed=True)
            return self._notice_event(step, content, from_full=True,
                                      main_row=main)
        return StepTransition(changed=False)

    def invalidate_full_events(self) -> StepTransition:
        """全文指纹失效时按原步骤撤销全文推导事实并恢复待补项。"""
        changed = False
        input_changed = False
        background_changed = False
        activity_changed = False
        for step in sorted(list(self._full_steps)):
            event = self.events.get(step)
            if event is None or not event.from_full:
                continue
            main = event.main_row if isinstance(event.main_row, dict) else None
            if event.kind == "input" and event.input_status == "matched":
                if main is not None:
                    self.input_unresolved[step] = dict(main)
                self._set_event(step, RowEvent(
                    step, "input", input_status="pending",
                    model_values=event.model_values, activity_kind=True),
                    refresh=False)
                input_changed = True
                changed = True
            elif event.kind in ("background_start", "background_unknown"):
                if event.activity_kind:
                    activity_changed = True
                self._pop_event(step)
                if main is not None:
                    self.background_unresolved[step] = dict(main)
                background_changed = True
                changed = True
            elif event.kind == "notice":
                if event.activity_kind:
                    activity_changed = True
                self._pop_event(step)
                if main is not None:
                    self.notice_unresolved[step] = dict(main)
                background_changed = True
                changed = True
            elif event.kind == "reply":
                if event.activity_kind:
                    activity_changed = True
                self._pop_event(step)
                if main is not None:
                    self.reply_unresolved[step] = dict(main)
                self.sticky_resource_limit = False
                changed = True
        if changed:
            if input_changed:
                self._recompute_inputs()
            if background_changed:
                self._recompute_background()
            if activity_changed:
                self._refresh_canceled()
            self._refresh_reply()
        return StepTransition(changed=changed)
