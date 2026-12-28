"""活动信号、停止收件箱与任务状态决策纯函数。"""

from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass, field
from typing import Protocol

from hook import Stop
import limits

EVENT_GAP = "event_gap"
MAX_PENDING_EVENTS = limits.MAX_PENDING_EVENTS
MAX_SEEN_EVENTS = limits.MAX_SEEN_EVENTS

TERMINAL_STATES = frozenset({"completed", "canceled", "failed"})
FAILURE_REASONS = frozenset({
    "ERROR",
    "MAX_INVOCATIONS",
    "MAX_FORCED_INVOCATIONS",
    "MAX_TOKEN_BUDGET_EXCEEDED",
})
NEEDS_INPUT_REASONS = frozenset({
    "NEEDS_INPUT",
    "NEED_USER_INPUT",
    "USER_ACTION_REQUIRED",
    "USER_INPUT_REQUIRED",
    "WAITING_FOR_INPUT",
    "WAITING_FOR_USER",
    "WAITING_FOR_APPROVAL",
    "APPROVAL_REQUIRED",
})
KNOWN_STOP_REASONS = frozenset({"NO_TOOL_CALL", "USER_CANCELED"}) | FAILURE_REASONS
MISSING_REASONS = frozenset({
    "missing_stop",
    "result_incomplete",
    "input_unverified",
    "unknown_termination",
})


@dataclass(frozen=True)
class Activity:
    fully_idle: bool
    reason: str | None = None
    step: int | None = None
    generation: int | None = None
    # 收到 Stop 时主记录的文件身份快照，用于区分“记录先于 Stop”与“新记录晚于 Stop”。
    file_state: tuple | None = field(default=None, compare=False, repr=False)


class ActivitySource(Protocol):
    async def next_activity(self) -> Activity: ...


class StopInbox:
    """每个观察窗口一个有界 FIFO；按到达顺序保留所有未消费信号，超限或时钟冲突报告 event_gap。"""

    def __init__(self, cid: str, *, started_ns: int | None = None,
                 clock=None):
        from hook import conversation_id
        self.cid = conversation_id(cid)
        self._clock = (lambda: __import__("time").monotonic_ns()) if clock is None else clock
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

    def pop_ready(self) -> list[Activity]:
        items: list[Activity] = []
        while True:
            item = self.pop_nowait()
            if item is None:
                return items
            items.append(item)

    async def next_activity(self) -> Activity:
        """按顺序消费一次；等待被取消时不清空已排队的信号。"""
        while True:
            item = self.pop_nowait()
            if item is not None:
                return item
            self._ready.clear()
            await self._ready.wait()

    async def wait_ready(self) -> None:
        await self._ready.wait()


@dataclass(frozen=True)
class Decision:
    state: str
    reason: str | None
    activity: str
    candidate_reply_step: int | None


@dataclass(frozen=True)
class Evidence:
    terminal_state: str | None = None
    terminal_reason: str | None = None
    delivery: str | None = None
    reason: str | None = None
    target_mismatch: bool = False
    ambiguous_input: bool = False
    ambiguous_closed: bool = True
    history_changed: bool = False
    event_gap: bool = False
    input_step: int | None = None
    input_unverified: bool = False
    run_state: str | None = None
    fresh_idle: bool = False
    pending_background: int = 0
    background_unknown: bool = False
    stops: tuple[Activity, ...] = ()
    reply_step: int | None = None
    reply_nonempty: bool = True
    reply_has_tools: bool = False
    last_step: int | None = None
    last_notice_step: int | None = None
    canceled_step: int | None = None
    canceled_continued: bool = False
    cancel_confirmed: bool = True
    partial_line: bool = False
    transcript_missing: bool = False
    result_incomplete: bool = False
    resource_limit: bool = False
    sensitive_result: bool = False
    retry_budget_exhausted: bool = False
    needs_input: bool = False


def _value(evidence, name: str, default=None):
    if isinstance(evidence, dict):
        return evidence.get(name, default)
    return getattr(evidence, name, default)


def _activities(evidence) -> list[Activity]:
    raw = _value(evidence, "stops", ())
    if not raw:
        return []
    return list(raw)


def _latest_stop(evidence) -> Activity | None:
    items = _activities(evidence)
    return items[-1] if items else None


def newer_evidence_after_stop(evidence, stop) -> bool:
    """S− 之后是否出现可重新判断的完成通知、最终回复或取消证据。"""
    step = getattr(stop, "step", None)
    if type(step) is not int:
        return False
    for name in ("last_notice_step", "reply_step", "canceled_step"):
        value = _value(evidence, name)
        if type(value) is int and value > step:
            return True
    return False


def whole_session_clear(evidence) -> bool:
    """整个会话已核实无活动且存在可信的完整结束证据。"""
    if (_value(evidence, "pending_background", 0) or 0) > 0:
        return False
    if _value(evidence, "background_unknown", False):
        return False
    if _value(evidence, "partial_line", False) or _value(evidence, "transcript_missing", False):
        return False
    if _value(evidence, "run_state") != "RUN_STATE_IDLE":
        return False
    if not _value(evidence, "fresh_idle", False):
        return False
    latest = _latest_stop(evidence)
    if _value(evidence, "ambiguous_input", False):
        if not _value(evidence, "ambiguous_closed", True):
            return False
        if latest is None:
            return False
        last_step = _value(evidence, "last_step")
        if (isinstance(latest.step, int) and isinstance(last_step, int)
                and latest.step < last_step):
            return False
    if latest is not None:
        if not latest.fully_idle:
            return False
        return isinstance(latest.reason, str) and latest.reason in KNOWN_STOP_REASONS
    if _value(evidence, "canceled_step") is not None:
        return (not _value(evidence, "canceled_continued", False)
                and _value(evidence, "reply_step") is None)
    return False


def _reply_ready(evidence, last_step: int | None) -> bool:
    input_step = _value(evidence, "input_step")
    reply_step = _value(evidence, "reply_step")
    if input_step is None or reply_step is None:
        return False
    if reply_step <= input_step:
        return False
    last_notice = _value(evidence, "last_notice_step")
    if last_notice is not None and reply_step <= last_notice:
        return False
    if last_step is not None and reply_step != last_step:
        return False
    if not _value(evidence, "reply_nonempty", True):
        return False
    if _value(evidence, "reply_has_tools", False):
        return False
    return True


def unresolved_notice_with_closed_tail(evidence) -> bool:
    """S+、IDLE、末尾回复均出现，但有通知补读未决时按缺失记录复查。"""
    if not _value(evidence, "result_incomplete", False):
        return False
    if (_value(evidence, "pending_background", 0) or 0) <= 0:
        return False
    if _value(evidence, "partial_line", False) or _value(evidence, "transcript_missing", False):
        return False
    if _value(evidence, "run_state") != "RUN_STATE_IDLE":
        return False
    if not _value(evidence, "fresh_idle", False):
        return False
    last_step = _value(evidence, "last_step")
    if last_step is None:
        last_step = _value(evidence, "reply_step")
    return _reply_ready(evidence, last_step)


def _activity_for_waiting(evidence) -> str:
    if ((_value(evidence, "pending_background", 0) or 0) > 0
            or _value(evidence, "run_state") in ("RUN_STATE_RUNNING", "RUN_STATE_CANCELLING")):
        return "busy"
    return "unknown"


def decide(evidence) -> Decision:
    """按 P2 契约顺序把汇合证据映射为状态、原因、活动与候选步骤。"""
    terminal_state = _value(evidence, "terminal_state")
    if terminal_state in TERMINAL_STATES:
        if whole_session_clear(evidence):
            activity = "clear"
        elif ((_value(evidence, "pending_background", 0) or 0) > 0
              or _value(evidence, "background_unknown", False)):
            activity = "busy" if (_value(evidence, "pending_background", 0) or 0) > 0 else "unknown"
        else:
            activity = "unknown"
        reason = _value(evidence, "terminal_reason")
        if reason is None:
            reason = _value(evidence, "reason")
        return Decision(terminal_state, reason, activity, None)

    delivery = _value(evidence, "delivery")
    if delivery == "rejected":
        return Decision("failed", _value(evidence, "reason") or "rejected", "unknown", None)

    if _value(evidence, "target_mismatch", False):
        return Decision("uncertain", "target_mismatch", "unknown", None)
    if _value(evidence, "event_gap", False):
        return Decision("uncertain", "event_gap", "unknown", None)
    if _value(evidence, "history_changed", False):
        return Decision("uncertain", "history_changed", "unknown", None)
    if _value(evidence, "ambiguous_input", False):
        clear = whole_session_clear(evidence)
        activity = "clear" if clear else _activity_for_waiting(evidence)
        return Decision("uncertain", "ambiguous_input", activity, None)
    if _value(evidence, "resource_limit", False):
        return Decision("uncertain", "resource_limit", "unknown", None)
    if delivery is None:
        return Decision("dispatching", _value(evidence, "reason"), "busy", None)

    stops = _activities(evidence)
    latest = stops[-1] if stops else None
    input_step = _value(evidence, "input_step")
    exhausted = _value(evidence, "retry_budget_exhausted", False)
    run_state = _value(evidence, "run_state")
    fresh_idle = _value(evidence, "fresh_idle", False)
    partial = _value(evidence, "partial_line", False)
    missing = _value(evidence, "transcript_missing", False)
    background_unknown = _value(evidence, "background_unknown", False)
    pending = _value(evidence, "pending_background", 0) or 0

    if input_step is None:
        if delivery is None:
            return Decision("dispatching", _value(evidence, "reason"), "busy", None)
        if _value(evidence, "input_unverified", False):
            if delivery == "dispatching":
                return Decision("dispatching", _value(evidence, "reason"), "busy", None)
            if exhausted:
                return Decision("uncertain", "input_unverified", "unknown", None)
            return Decision("verifying", None, "unknown", None)
        if delivery == "accepted":
            if exhausted:
                return Decision("uncertain", "input_unverified", "unknown", None)
            return Decision("accepted", None, "busy", None)
        if delivery in ("created_only", "unknown"):
            if exhausted:
                return Decision("uncertain", "input_unverified", "unknown", None)
            return Decision("uncertain", _value(evidence, "reason"), "unknown", None)
        if exhausted:
            return Decision("uncertain", "input_unverified", "unknown", None)
        return Decision("uncertain", _value(evidence, "reason"), "unknown", None)

    latest_reason = latest.reason if latest is not None else None
    if _value(evidence, "needs_input", False) or (
            latest_reason is not None and latest_reason in NEEDS_INPUT_REASONS):
        return Decision("needs_input", None, "busy", None)
    if latest is not None and not latest.fully_idle:
        if not newer_evidence_after_stop(evidence, latest):
            return Decision("running", None, "busy", None)
        # S− 只说明发出当时尚未完全空闲；有后续证据时按无有效 S+ 重新判断。
        stops = ()
        latest = None

    if latest is not None and latest.fully_idle:
        reason = latest.reason
        if reason == "USER_CANCELED":
            if background_unknown:
                return Decision("uncertain", "activity_unknown", "unknown", None)
            if (run_state != "RUN_STATE_IDLE" or not fresh_idle or partial or missing):
                if exhausted:
                    return Decision("uncertain", "result_incomplete", "unknown", None)
                return Decision("verifying", None, "unknown", None)
            activity = "clear" if whole_session_clear(evidence) else ("busy" if pending > 0 else "unknown")
            return Decision("canceled", "USER_CANCELED", activity, None)
        if reason in FAILURE_REASONS:
            if background_unknown:
                return Decision("uncertain", "activity_unknown", "unknown", None)
            if (run_state in ("RUN_STATE_RUNNING", "RUN_STATE_CANCELLING")
                    or not fresh_idle or partial or missing):
                if exhausted:
                    return Decision("uncertain", "result_incomplete", "unknown", None)
                return Decision("verifying", None, "unknown", None)
            activity = "clear" if whole_session_clear(evidence) else ("busy" if pending > 0 else "unknown")
            return Decision("failed", reason, activity, None)
        if reason != "NO_TOOL_CALL":
            if exhausted:
                return Decision("uncertain", "unknown_termination", "unknown", None)
            return Decision("verifying", None, "unknown", None)

        if background_unknown:
            return Decision("uncertain", "activity_unknown", "unknown", None)
        if pending > 0 and not unresolved_notice_with_closed_tail(evidence):
            return Decision("running", None, "busy", None)
        if partial or missing:
            if exhausted:
                return Decision("uncertain", "result_incomplete", "unknown", None)
            return Decision("verifying", None, "unknown", None)
        if not fresh_idle or run_state != "RUN_STATE_IDLE":
            if exhausted:
                return Decision("uncertain", "result_incomplete", "unknown", None)
            return Decision("verifying", None, "unknown", None)

        last_step = _value(evidence, "last_step")
        if last_step is None:
            last_step = _value(evidence, "reply_step")
        reply_ok = _reply_ready(evidence, last_step)
        if _value(evidence, "sensitive_result", False) and reply_ok:
            activity = "clear" if whole_session_clear(evidence) else "unknown"
            return Decision("uncertain", "sensitive_result", activity, None)
        if _value(evidence, "result_incomplete", False) or not reply_ok:
            if exhausted:
                return Decision("uncertain", "result_incomplete", "unknown", None)
            return Decision("verifying", None, "unknown", None)
        activity = "clear" if whole_session_clear(evidence) else "unknown"
        return Decision("completed", "NO_TOOL_CALL", activity,
                        _value(evidence, "reply_step"))

    # 没有完全空闲 Stop：先处理无 Stop 的取消步骤。
    canceled_step = _value(evidence, "canceled_step")
    if (canceled_step is not None and input_step is not None
            and canceled_step > input_step
            and not _value(evidence, "canceled_continued", False)):
        if background_unknown:
            return Decision("uncertain", "activity_unknown", "unknown", None)
        if pending > 0:
            return Decision("running", None, "busy", None)
        if partial or missing:
            if exhausted:
                return Decision("uncertain", "result_incomplete", "unknown", None)
            return Decision("verifying", None, "unknown", None)
        if run_state in ("RUN_STATE_RUNNING", "RUN_STATE_CANCELLING"):
            return Decision("running", None, "busy", None)
        if not fresh_idle or run_state != "RUN_STATE_IDLE":
            if exhausted:
                return Decision("uncertain", "missing_stop", "unknown", None)
            return Decision("verifying", None, "unknown", None)
        if not _value(evidence, "cancel_confirmed", True):
            return Decision("verifying", None, "busy", None)
        return Decision("canceled", "canceled_step", "clear", None)

    if background_unknown:
        return Decision("uncertain", "activity_unknown", "unknown", None)
    if pending > 0:
        return Decision("running", None, "busy", None)
    if run_state in ("RUN_STATE_RUNNING", "RUN_STATE_CANCELLING"):
        return Decision("running", None, "busy", None)

    if fresh_idle and run_state == "RUN_STATE_IDLE":
        last_step = _value(evidence, "last_step")
        if last_step is None:
            last_step = _value(evidence, "reply_step")
        reply_step = _value(evidence, "reply_step")
        if (_value(evidence, "result_incomplete", False)
                or (reply_step is not None and not _reply_ready(evidence, last_step))):
            missing_reason = "result_incomplete"
        else:
            missing_reason = "missing_stop"
        if exhausted:
            return Decision("uncertain", missing_reason, "unknown", None)
        return Decision("verifying", None, "unknown", None)

    if delivery in ("accepted", None, "created_only", "unknown"):
        if delivery == "accepted":
            return Decision("running", None, "busy", None)
        return Decision("running", None, "unknown", None)
    return Decision("running", None, _activity_for_waiting(evidence))
