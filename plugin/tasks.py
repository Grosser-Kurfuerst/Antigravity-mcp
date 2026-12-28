"""任务登记、会话占位、创建窗口、游标与 P1 派发状态机。"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import secrets
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TYPE_CHECKING

import limits
import privacy
from decision import Activity, EVENT_GAP
from hook import Stop
from transcript import Baseline, ClearWitness, TranscriptCursor

if TYPE_CHECKING:
    from observer import StopInbox

LOGGER = logging.getLogger(__name__)

ACTIVE_TASK_STATES = frozenset({
    "dispatching", "accepted", "running", "needs_input", "verifying", "uncertain",
})
TERMINAL_TASK_STATES = frozenset({"completed", "canceled", "failed"})
MAX_CREATE_WINDOW_STOPS = limits.MAX_CREATE_WINDOW_STOPS


class TaskError(Exception):
    def __init__(self, code: str, message: str | None = None, *, extra: dict | None = None):
        text = message or code
        super().__init__(text)
        self.code = code
        self.message = text
        self.extra = dict(extra or {})


@dataclass(frozen=True)
class Limits:
    max_active_tasks: int = limits.MAX_ACTIVE_TASKS
    max_requests: int = limits.MAX_REQUESTS
    max_cursors: int = limits.MAX_CURSORS
    cursor_idle_seconds: float = limits.CURSOR_IDLE_SECONDS
    max_result_bytes: int = limits.MAX_RESULT_BYTES
    max_total_result_bytes: int = limits.MAX_TOTAL_RESULT_BYTES


@dataclass
class CursorEntry:
    op: str
    project_id: str | None
    page_size: int
    data: dict
    extra: dict
    last_used: float


class CursorStore:
    def __init__(self, *, limits: Limits | None = None, clock=None):
        self.limits = limits or Limits()
        self.clock = time.monotonic if clock is None else clock
        self._entries: dict[str, CursorEntry] = {}

    def __len__(self) -> int:
        return len(self._entries)

    def create(self, op: str, project_id: str | None, page_size: int,
               data: dict, *, extra: dict | None = None) -> str:
        now = self.clock()
        self._purge(now)
        while len(self._entries) >= max(1, self.limits.max_cursors):
            oldest = min(self._entries, key=lambda key: self._entries[key].last_used)
            self._entries.pop(oldest, None)
        token = secrets.token_hex(16)
        self._entries[token] = CursorEntry(op, project_id, page_size, dict(data),
                                           dict(extra or {}), now)
        return token

    def _purge(self, now: float) -> None:
        expired = [key for key, entry in self._entries.items()
                   if now - entry.last_used >= self.limits.cursor_idle_seconds]
        for key in expired:
            self._entries.pop(key, None)

    def get(self, token: str, op: str, project_id: str | None, page_size: int) -> CursorEntry:
        message = "游标无效或已失效，请从第一页重新查询。"
        if not isinstance(token, str) or not token:
            raise TaskError("invalid_cursor", message)
        entry = self._entries.get(token)
        if entry is None:
            raise TaskError("invalid_cursor", message)
        now = self.clock()
        if now - entry.last_used >= self.limits.cursor_idle_seconds:
            self._entries.pop(token, None)
            raise TaskError("invalid_cursor", message)
        if entry.op != op or entry.project_id != project_id or entry.page_size != page_size:
            raise TaskError("invalid_cursor", message)
        entry.last_used = now
        return entry


@dataclass
class RequestEntry:
    op: str
    fingerprint: str
    task: asyncio.Task | None = None
    done: bool = False
    result: dict | None = None
    error: tuple[str, str, dict] | None = None


@dataclass
class TaskRecord:
    task_id: str
    op: str
    request_id: str
    requested_project_id: str
    requested_environment_id: str | None
    requested_model: str | None
    input_length: int
    input_digest: str
    submitted_at: str | None = None
    state: str = "dispatching"
    reason: str | None = None
    delivery: str | None = None
    conversation_id: str | None = None
    project_id: str | None = None
    environment_id: str | None = None
    actual_model: str | None = None
    observed_models: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    baseline: Baseline | None = None
    input_step: int | None = None
    reply_step: int | None = None
    result: dict | None = None
    result_text: str | None = None
    run_state: str | None = None
    last_observed_at: str | None = None
    stale: bool = False
    pending_background: int | None = None
    notify_task_id: str | None = None


@dataclass
class Reservation:
    conversation_id: str
    request_id: str
    generation: int


@dataclass
class SessionSlot:
    conversation_id: str
    task_id: str
    version: int
    activity: str
    background: set[str] = field(default_factory=set)
    inbox: StopInbox | None = None
    observe: asyncio.Task | None = None
    waiters: set = field(default_factory=set)
    baseline: Baseline | None = None
    last_notice_step: int | None = None
    activities: deque = field(default_factory=deque)
    wake: asyncio.Event = field(default_factory=asyncio.Event)


@dataclass
class CreateWindow:
    task_id: str
    project_id: str
    opened_ns: int
    stops: list[Stop] = field(default_factory=list)
    overflow: bool = False

    def add_stop(self, stop: Stop) -> None:
        if self.overflow:
            return
        if len(self.stops) >= MAX_CREATE_WINDOW_STOPS:
            self.overflow = True
            self.stops.clear()
            return
        self.stops.append(stop)


def snapshot(record: TaskRecord, *, offset: int = 0, limit: int = 4096) -> dict:
    data = {
        "task_id": record.task_id,
        "state": record.state,
        "reason": record.reason,
        "requested_model": record.requested_model,
        "actual_model": record.actual_model,
        "observed_models": list(record.observed_models),
        "warnings": list(record.warnings),
    }
    if record.delivery is not None:
        data["delivery"] = record.delivery
    if record.conversation_id is not None:
        data["conversation_id"] = record.conversation_id
    if record.project_id is not None:
        data["project_id"] = record.project_id
        data["environment_id"] = record.environment_id
    if record.reason == "target_mismatch" or (record.project_id is None and record.op == "start"):
        data["requested_target"] = {
            "project_id": record.requested_project_id,
            "environment_id": record.requested_environment_id,
        }
    if record.input_step is not None:
        data["input_step"] = record.input_step
    if record.run_state is not None:
        data["run_state"] = record.run_state
    if record.last_observed_at is not None:
        data["last_observed_at"] = record.last_observed_at
        data["stale"] = record.stale
    if record.pending_background is not None:
        data["pending_background"] = record.pending_background
    if record.state == "completed":
        if record.reply_step is not None:
            data["reply_step"] = record.reply_step
        if record.result_text is not None:
            if type(offset) is not int or offset < 0 or type(limit) is not int or limit < 1:
                raise TaskError("invalid_offset", "分页参数无效。")
            text = record.result_text
            if offset > len(text):
                raise TaskError("invalid_offset", "起点超出正文长度。")
            page = text[offset:offset + limit]
            end = offset + len(page)
            truncated = end < len(text)
            data["result"] = {
                "text": page,
                "truncated": truncated,
                "next_offset": end if truncated else None,
            }
        elif record.result is not None:
            data["result"] = record.result
    return data


class _Keep:
    def __repr__(self) -> str:
        return "KEEP"


KEEP = _Keep()


@dataclass(frozen=True)
class ObservationCommit:
    """观察器到管理器的类型化同步提交；KEEP 表示保持原值，显式 None 表示清空。"""

    state: str
    reason: str | None
    activity: str
    delivery: object = KEEP
    input_step: object = KEEP
    reply_step: object = KEEP
    result_text: object = KEEP
    observed_models: object = KEEP
    actual_model: object = KEEP
    warnings: object = KEEP
    pending_background: object = KEEP
    verified_target: object = KEEP
    background: object = KEEP
    last_notice_step: object = KEEP
    run_state: object = KEEP
    stale: object = KEEP
    release: bool = False
    clear_witness: object = KEEP
    slot_version: int | None = None


class TaskManager:
    def __init__(self, instance_id: str, *, inboxes: dict[str, StopInbox],
                 limits: Limits | None = None, clock=None, wall_clock=None,
                 observer_factory=None):
        self.instance_id = instance_id
        self.inboxes = inboxes
        self.limits = limits or Limits()
        self.clock = time.monotonic if clock is None else clock
        self.wall_clock = (lambda: datetime.now(timezone.utc)) if wall_clock is None else wall_clock
        self._observer_factory = observer_factory
        self._secret = secrets.token_bytes(32)
        self.requests: dict[str, RequestEntry] = {}
        self.tasks: dict[str, TaskRecord] = {}
        self.reservations: dict[str, Reservation] = {}
        self.slots: dict[str, SessionSlot] = {}
        self.create_windows: dict[str, CreateWindow] = {}
        self.known_conversations: dict[str, int] = {}
        self.session_activity: dict[str, str] = {}
        self.session_clear_witness: dict[str, object] = {}
        self.result_bytes_used = 0
        self._result_reservations: dict[str, int] = {}
        self._orphan_waiters: dict[str, set] = {}
        self.closing = False
        self._generation = 0
        self._last_slot_version = 0

    def task_id(self, request_id: str) -> str:
        return f"{self.instance_id}.{request_id}"

    def now_ns(self) -> int:
        return time.monotonic_ns()

    def timestamp(self) -> str:
        value = self.wall_clock()
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")

    def digest_args(self, op: str, args: dict) -> str:
        canonical = json.dumps(
            {"op": op, "args": args}, sort_keys=True, ensure_ascii=False,
            allow_nan=False, separators=(",", ":"),
        ).encode("utf-8")
        return hmac.new(self._secret, canonical, hashlib.sha256).hexdigest()

    def digest_input(self, prompt: str) -> tuple[int, str]:
        raw = prompt.encode("utf-8")
        return len(raw), hmac.new(self._secret, raw, hashlib.sha256).hexdigest()

    def input_matches(self, record: TaskRecord, value: str) -> bool:
        raw = value.encode("utf-8")
        expected = hmac.new(self._secret, raw, hashlib.sha256).hexdigest()
        return len(raw) == record.input_length and hmac.compare_digest(expected, record.input_digest)

    def active_task_count(self) -> int:
        active = {slot.task_id for slot in self.slots.values()}
        active.update(self.create_windows.keys())
        for task_id, record in self.tasks.items():
            if (record.state in ACTIVE_TASK_STATES
                    and task_id in self._result_reservations):
                active.add(task_id)
        return len(active)

    def reserved_result_bytes(self) -> int:
        return sum(self._result_reservations.values())

    def _reservation_size(self) -> int:
        return min(self.limits.max_result_bytes, self.limits.max_total_result_bytes)

    def ensure_result_capacity(self) -> None:
        need = self._reservation_size()
        if (self.result_bytes_used + self.reserved_result_bytes() + need
                > self.limits.max_total_result_bytes):
            raise TaskError("resource_limit", "结果快照空间不足，请稍后重试。")

    def _reserve_result(self, task_id: str) -> None:
        self.ensure_result_capacity()
        self._result_reservations[task_id] = self._reservation_size()

    def _release_result(self, task_id: str) -> None:
        self._result_reservations.pop(task_id, None)

    def release_result(self, task_id: str) -> None:
        self._release_result(task_id)

    def result_budget_ok(self, task_id: str, size: int) -> bool:
        if size < 0 or size > self.limits.max_result_bytes:
            return False
        others = sum(value for key, value in self._result_reservations.items()
                     if key != task_id)
        return (self.result_bytes_used + others + size
                <= self.limits.max_total_result_bytes)

    def stale_active(self) -> bool:
        for record in self.tasks.values():
            if record.state in ACTIVE_TASK_STATES and record.stale:
                return True
        for slot in self.slots.values():
            record = self.tasks.get(slot.task_id)
            if record is not None and record.stale:
                return True
        return False

    def shutdown(self) -> None:
        self.closing = True
        for record in list(self.tasks.values()):
            self._wake_waiters(record.task_id)
        for task_id in list(self._orphan_waiters):
            for event in list(self._orphan_waiters.get(task_id, ())):
                event.set()
        for slot in list(self.slots.values()):
            slot.wake.set()

    def _raise_entry_error(self, entry: RequestEntry) -> None:
        if entry.error is not None:
            code, message, extra = entry.error
            raise TaskError(code, message, extra=extra)

    def _entry_result(self, task_id: str, entry: RequestEntry) -> dict:
        self._raise_entry_error(entry)
        if entry.op in ("start", "send"):
            record = self.tasks.get(task_id)
            if record is not None:
                return snapshot(record)
        if entry.result is not None:
            return entry.result
        raise TaskError("task_unavailable", "任务不存在或已不在当前实例。")

    async def execute(self, op: str, args: dict, request_id: str, runner) -> dict:
        task_id = self.task_id(request_id)
        if op not in ("start", "send"):
            return await runner(task_id)
        fingerprint = self.digest_args(op, args)
        existing = self.requests.get(task_id)
        if existing is not None:
            if existing.fingerprint != fingerprint:
                raise TaskError("request_conflict", "相同请求 ID 的参数不一致。")
            if not existing.done and existing.task is not None:
                await asyncio.shield(existing.task)
            return self._entry_result(task_id, existing)
        if len(self.requests) >= self.limits.max_requests:
            raise TaskError("resource_limit", "资源限制已满，请稍后重试。")
        if op in ("start", "send") and self.active_task_count() >= self.limits.max_active_tasks:
            error = TaskError("resource_limit", "资源限制已满，请稍后重试。")
            self.requests[task_id] = RequestEntry(
                op=op, fingerprint=fingerprint, done=True,
                error=(error.code, error.message, {}))
            raise error
        entry = RequestEntry(op=op, fingerprint=fingerprint)
        self.requests[task_id] = entry

        async def wrapper() -> None:
            try:
                entry.result = await runner(task_id)
            except TaskError as exc:
                entry.error = (exc.code, exc.message, dict(exc.extra))
            except Exception:
                LOGGER.error("dispatch failed code=internal_error")
                entry.error = ("internal_error", "内部错误。", {})
            finally:
                entry.done = True

        entry.task = asyncio.create_task(wrapper())
        await asyncio.shield(entry.task)
        return self._entry_result(task_id, entry)

    def cache_request_error(self, request_id: str, error: TaskError) -> None:
        task_id = self.task_id(request_id)
        entry = self.requests.get(task_id)
        if entry is not None:
            entry.error = (error.code, error.message, dict(error.extra))
            entry.result = None
            entry.done = True

    def get_task(self, task_id: str) -> TaskRecord:
        record = self.tasks.get(task_id)
        if record is None:
            raise TaskError("task_unavailable", "任务不存在或已不在当前实例。")
        return record

    def create_task(self, task_id: str, op: str, request_id: str,
                    project_id: str, environment_id: str | None,
                    model: str | None, prompt: str) -> TaskRecord:
        length, digest = self.digest_input(prompt)
        self._reserve_result(task_id)
        record = TaskRecord(
            task_id=task_id,
            op=op,
            request_id=request_id,
            requested_project_id=project_id,
            requested_environment_id=environment_id,
            requested_model=model,
            input_length=length,
            input_digest=digest,
            submitted_at=self.timestamp(),
        )
        self.tasks[task_id] = record
        return record

    def remove_task(self, task_id: str) -> None:
        self._wake_waiters(task_id)
        self.tasks.pop(task_id, None)
        self._release_result(task_id)

    def _task_record_current(self, record: TaskRecord) -> bool:
        return (isinstance(record, TaskRecord)
                and self.tasks.get(record.task_id) is record)

    def _task_slot_current(self, record: TaskRecord, slot: SessionSlot,
                           conversation_id: str | None = None) -> bool:
        if not self._task_record_current(record):
            return False
        cid = record.conversation_id if conversation_id is None else conversation_id
        if cid is None or record.conversation_id != cid:
            return False
        return self.slots.get(cid) is slot and slot.task_id == record.task_id

    @staticmethod
    def _receipt_locked(record: TaskRecord) -> bool:
        return (record.state in TERMINAL_TASK_STATES
                or (record.state == "uncertain"
                    and record.reason in ("internal_error", "target_mismatch")))

    def settle_unbound_start(self, record: TaskRecord, *, receipt_kind: str,
                             reason: str | None) -> dict:
        """创建尚未绑定会话时的回执/传输失败结算；迟到或非当前任务不改写。"""
        if not self._task_record_current(record):
            return snapshot(record)
        if self._receipt_locked(record):
            return snapshot(record)
        if receipt_kind == "rejected":
            record.delivery = "rejected"
            record.state = "failed"
            record.reason = reason or "rejected"
        else:
            record.delivery = "unknown"
            record.state = "uncertain"
            record.reason = reason or "missing_id"
        record.last_observed_at = self.timestamp()
        self._release_result(record.task_id)
        self._wake_waiters(record.task_id)
        return snapshot(record)

    def discard_unbound_start(self, record: TaskRecord) -> bool:
        """未发出创建请求时撤销尚未发布的任务与结果预留。"""
        if not self._task_record_current(record) or self._receipt_locked(record):
            return False
        self.remove_task(record.task_id)
        return True

    def bind_start_conversation(self, record: TaskRecord, conversation_id: str, *,
                                baseline: Baseline, inbox: StopInbox,
                                started_ns: int) -> SessionSlot:
        """为已收到会话 ID 的创建任务建立占位与首轮基线。"""
        if not self._task_record_current(record):
            raise TaskError("task_unavailable", "任务不存在或已不在当前实例。")
        if self._receipt_locked(record):
            raise TaskError("task_unavailable", "任务不存在或已不在当前实例。")
        if record.conversation_id not in (None, conversation_id):
            raise TaskError("binding_conflict", "目标会话已被其他任务占用。",
                            extra={"task_id": record.task_id,
                                   "conversation_id": conversation_id})
        record.conversation_id = conversation_id
        try:
            slot = self.bind_slot(
                conversation_id, record.task_id, started_ns=started_ns,
                baseline=baseline, inbox=inbox, activity="busy")
        except TaskError:
            record.delivery = "created_only"
            record.state = "uncertain"
            record.reason = "binding_conflict"
            record.last_observed_at = self.timestamp()
            self._release_result(record.task_id)
            self._wake_waiters(record.task_id)
            raise TaskError("binding_conflict", "目标会话已被其他任务占用。",
                            extra={"task_id": record.task_id,
                                   "conversation_id": conversation_id}) from None
        record.baseline = baseline
        record.pending_background = len(baseline.pending)
        record.last_observed_at = self.timestamp()
        slot.baseline = baseline
        return slot

    def verify_start_target(self, record: TaskRecord, slot: SessionSlot, *,
                            project_id: str | None,
                            environment_id: str | None,
                            run_state: str | None) -> bool:
        """记录创建结果的真实目标；目标冲突时冻结任务并返回是否匹配。"""
        if not self._task_slot_current(record, slot) or self._receipt_locked(record):
            return False
        record.project_id = project_id
        record.environment_id = environment_id
        record.run_state = run_state
        record.last_observed_at = self.timestamp()
        if (project_id != record.requested_project_id
                or environment_id != record.requested_environment_id):
            record.delivery = "created_only"
            record.state = "uncertain"
            record.reason = "target_mismatch"
            slot.activity = "unknown"
            self._release_result(record.task_id)
            self._wake_waiters(record.task_id)
            return False
        return True

    def settle_start_receipt(self, record: TaskRecord, slot: SessionSlot, *,
                             target_verified: bool, receipt_kind: str,
                             receipt_reason: str | None,
                             verification_error: str | None = None) -> dict:
        """按创建回执与目标核实结果完成初始状态、占位保留与观察启动。"""
        if not self._task_slot_current(record, slot):
            return snapshot(record)
        if self._receipt_locked(record):
            return snapshot(record)
        cid = record.conversation_id
        if not target_verified:
            record.delivery = "created_only"
            record.last_observed_at = self.timestamp()
            slot.activity = "unknown"
            if receipt_kind == "initial_rejected":
                record.state = "failed"
                record.reason = receipt_reason or "initial_rejected"
                self._release_result(record.task_id)
                self._wake_waiters(record.task_id)
                return snapshot(record)
            record.state = "uncertain"
            record.reason = (verification_error or receipt_reason
                             or "target_unverified")
            if verification_error in ("upstream_unavailable", "transport_error"):
                # 已返回会话 ID 但目标核实暂不可用：保留占位与 Hook，只读重试原 ID。
                record.stale = True
                if slot.inbox is not None:
                    self.begin_observation(record, slot, slot.inbox)
            elif verification_error in ("target_unavailable", "target_unverified"):
                # 单一目标已失效/不可核实：冻结为保守未知并释放占位，不影响其它会话。
                self.release_slot(cid, record.task_id, activity="unknown")
            else:
                self._release_result(record.task_id)
            self._wake_waiters(record.task_id)
            return snapshot(record)
        if receipt_kind == "accepted":
            record.delivery = "accepted"
            record.state = "accepted"
            record.reason = None
            slot.activity = "busy"
        elif receipt_kind in ("initial_rejected", "rejected"):
            record.delivery = "created_only"
            record.state = "failed"
            record.reason = receipt_reason or "initial_rejected"
            slot.activity = "unknown"
            self._release_result(record.task_id)
        else:
            record.delivery = "created_only"
            record.state = "uncertain"
            if receipt_reason in (None, "", "target_unverified", "target_unavailable"):
                record.reason = None
            else:
                record.reason = receipt_reason
            slot.activity = "unknown"
        record.last_observed_at = self.timestamp()
        if slot.inbox is not None:
            self.begin_observation(record, slot, slot.inbox)
        self._wake_waiters(record.task_id)
        return snapshot(record)

    def register_send_task(self, task_id: str, request_id: str, *,
                           conversation_id: str, project_id: str,
                           environment_id: str | None, run_state: str | None,
                           model: str | None, prompt: str,
                           baseline: Baseline, inbox: StopInbox,
                           started_ns: int,
                           reservation: Reservation) -> tuple[TaskRecord, SessionSlot]:
        """无 await 同步登记续发任务、写实已发布事实并绑定会话占位。"""
        if (not isinstance(reservation, Reservation)
                or not self.reservation_valid(reservation)
                or reservation.conversation_id != conversation_id
                or reservation.request_id != request_id):
            raise TaskError("busy", "会话仍在执行。")
        record = self.create_task(
            task_id, "send", request_id, project_id, environment_id, model, prompt)
        record.conversation_id = conversation_id
        record.project_id = project_id
        record.environment_id = environment_id
        record.run_state = run_state
        record.last_observed_at = self.timestamp()
        record.pending_background = len(baseline.pending)
        record.stale = False
        record.baseline = baseline
        try:
            slot = self.bind_slot(
                conversation_id, task_id, started_ns=started_ns,
                baseline=baseline, inbox=inbox, activity="busy")
        except TaskError:
            self.remove_task(task_id)
            raise TaskError("busy", "会话仍在执行。") from None
        if slot.inbox is not None:
            self.begin_observation(record, slot, slot.inbox)
        return record, slot

    def rollback_send_not_sent(self, record: TaskRecord, slot: SessionSlot, *,
                               conversation_id: str) -> bool:
        """仅对仍是当前占位的活跃任务回滚 not_sent；迟到回执不改写旧状态。"""
        if not self._task_slot_current(record, slot, conversation_id):
            return False
        if self._receipt_locked(record):
            return False
        self.release_slot(conversation_id, record.task_id)
        self.remove_task(record.task_id)
        return True

    def apply_send_receipt(self, record: TaskRecord, slot: SessionSlot, *,
                           conversation_id: str, receipt_kind: str,
                           receipt_conversation_id: str | None,
                           receipt_reason: str | None,
                           target_verified: bool) -> dict:
        """按续发回执事实更新已发布任务；校验身份并保护迟到回执。"""
        if not self._task_record_current(record):
            return snapshot(record)
        if self._receipt_locked(record):
            return snapshot(record)
        if not self._task_slot_current(record, slot, conversation_id):
            return snapshot(record)
        conflict = (
            receipt_kind != "not_sent" and (
                (receipt_conversation_id is not None
                 and receipt_conversation_id != conversation_id)
                or receipt_reason == "target_mismatch"
                or target_verified is not True))
        if conflict:
            record.delivery = "unknown"
            record.state = "uncertain"
            record.reason = "target_mismatch"
            self._release_result(record.task_id)
            record.actual_model = None
            record.observed_models = []
            record.input_step = None
            record.reply_step = None
            record.result_text = None
            record.result = None
            record.last_observed_at = self.timestamp()
            slot.activity = "unknown"
            self.bump_slot(slot)
            self._wake_waiters(record.task_id)
            return snapshot(record)
        record.last_observed_at = self.timestamp()
        if receipt_kind == "rejected":
            record.delivery = "rejected"
            record.state = "failed"
            record.reason = receipt_reason or "rejected"
            record.actual_model = None
            record.observed_models = []
            record.input_step = None
            record.reply_step = None
            record.result_text = None
            record.result = None
            slot.activity = "unknown"
            self._wake_waiters(record.task_id)
            self.release_slot(conversation_id, record.task_id)
            return snapshot(record)
        if receipt_kind == "accepted" and target_verified:
            if record.state == "dispatching" or record.delivery is None:
                record.delivery = "accepted"
                record.state = "accepted"
                record.reason = None
                slot.activity = "busy"
            elif record.delivery in ("created_only", "unknown"):
                record.delivery = "accepted"
            self.bump_slot(slot)
            return snapshot(record)
        if record.delivery == "accepted":
            self.bump_slot(slot)
            return snapshot(record)
        if record.input_step is not None and record.state == "dispatching":
            # 普通未知且无目标冲突：已有唯一匹配输入时据此恢复投递确认。
            record.delivery = "accepted"
            record.state = "accepted"
            record.reason = None
            slot.activity = "busy"
            self.bump_slot(slot)
            self._wake_waiters(record.task_id)
            return snapshot(record)
        record.delivery = "unknown"
        record.state = "uncertain"
        record.reason = receipt_reason or "unknown"
        slot.activity = "unknown"
        self.bump_slot(slot)
        self._wake_waiters(record.task_id)
        return snapshot(record)

    def drop_clear_witness(self, conversation_id: str) -> None:
        self.session_clear_witness.pop(conversation_id, None)
        if self.session_activity.get(conversation_id) == "clear":
            self.session_activity[conversation_id] = "unknown"

    def reserve(self, conversation_id: str, request_id: str) -> Reservation:
        slot = self.slots.get(conversation_id)
        if slot is not None:
            if slot.activity == "unknown":
                raise TaskError("activity_unknown",
                                "无法确认会话当前活动，请在桌面核实后重试。")
            raise TaskError("busy", "会话仍在执行。")
        if conversation_id in self.reservations:
            raise TaskError("busy", "会话仍在执行。")
        self._generation += 1
        reservation = Reservation(conversation_id, request_id, self._generation)
        self.reservations[conversation_id] = reservation
        return reservation

    def reservation_valid(self, reservation: Reservation) -> bool:
        return self.reservations.get(reservation.conversation_id) is reservation

    def release_reservation(self, reservation: Reservation) -> None:
        current = self.reservations.get(reservation.conversation_id)
        if current is reservation:
            self.reservations.pop(reservation.conversation_id, None)

    def open_create_window(self, task_id: str, project_id: str) -> CreateWindow:
        window = CreateWindow(task_id, project_id, time.monotonic_ns())
        self.create_windows[task_id] = window
        return window

    def close_create_window(self, task_id: str) -> CreateWindow | None:
        return self.create_windows.pop(task_id, None)

    def active_windows_for_project(self, project_id: str) -> list[CreateWindow]:
        return [window for window in self.create_windows.values()
                if window.project_id == project_id]

    def retain_early_stop(self, stop: Stop) -> bool:
        windows = list(self.create_windows.values())
        if not windows:
            return False
        for window in windows:
            window.add_stop(stop)
        return True

    def mark_known(self, conversation_id: str, at_ns: int | None = None) -> None:
        at = time.monotonic_ns() if at_ns is None else at_ns
        previous = self.known_conversations.get(conversation_id)
        if previous is None or at < previous:
            self.known_conversations[conversation_id] = at

    def known_before(self, conversation_id: str, at_ns: int) -> bool:
        known = self.known_conversations.get(conversation_id)
        return known is not None and known < at_ns

    def _new_slot_version(self) -> int:
        self._last_slot_version += 1
        return self._last_slot_version

    def bind_slot(self, conversation_id: str, task_id: str, *, started_ns: int,
                  baseline: Baseline, inbox: StopInbox, activity: str = "busy") -> SessionSlot:
        if conversation_id in self.slots or (
                conversation_id in self.inboxes
                and self.inboxes.get(conversation_id) is not inbox):
            raise TaskError("binding_conflict", "目标会话已被其他任务占用。",
                            extra={"task_id": task_id, "conversation_id": conversation_id})
        self.reservations.pop(conversation_id, None)
        slot = SessionSlot(
            conversation_id=conversation_id,
            task_id=task_id,
            version=self._new_slot_version(),
            activity=activity,
            background=set(baseline.pending),
            inbox=inbox,
            baseline=baseline,
        )
        self.slots[conversation_id] = slot
        self.session_clear_witness.pop(conversation_id, None)
        if inbox is not None:
            self.inboxes[conversation_id] = inbox
        return slot

    def release_slot(self, conversation_id: str, task_id: str, *,
                     activity: str | None = None,
                     clear_witness: object | None = None) -> None:
        slot = self.slots.get(conversation_id)
        if slot is not None and slot.task_id == task_id:
            self.slots.pop(conversation_id, None)
            self._release_result(task_id)
            if slot.inbox is not None and self.inboxes.get(conversation_id) is slot.inbox:
                self.inboxes.pop(conversation_id, None)
            if activity is not None:
                self.session_activity[conversation_id] = activity
                if activity == "clear" and isinstance(clear_witness, ClearWitness):
                    self.session_clear_witness[conversation_id] = clear_witness
                elif activity == "clear" and isinstance(clear_witness, TranscriptCursor):
                    record = self.tasks.get(task_id)
                    self.session_clear_witness[conversation_id] = ClearWitness(
                        conversation_id=conversation_id,
                        project_id=record.project_id if record is not None else None,
                        environment_id=record.environment_id if record is not None else None,
                        cursor=clear_witness,
                    )
                elif activity == "clear" and clear_witness is not None:
                    self.session_clear_witness[conversation_id] = clear_witness
                else:
                    self.session_clear_witness.pop(conversation_id, None)
            self._wake_waiters(task_id, extra_slot=slot)
            observing = slot.observe
            slot.observe = None
            if observing is not None:
                try:
                    current = asyncio.current_task()
                except RuntimeError:
                    current = None
                if observing is not current and not observing.done():
                    observing.cancel()
            slot.wake.set()
            slot.waiters.clear()

    def bump_slot(self, slot: SessionSlot) -> None:
        slot.version = self._new_slot_version()
        slot.wake.set()

    def notify_stop(self, conversation_id: str, inbox: "StopInbox") -> None:
        slot = self.slots.get(conversation_id)
        if slot is not None and slot.inbox is inbox:
            while True:
                item = inbox.pop_nowait()
                if item is None:
                    break
                self._append_activity(slot, item)
            self.bump_slot(slot)

    def _append_activity(self, slot: SessionSlot, activity: Activity) -> None:
        if not isinstance(activity, Activity):
            activity = Activity(False, EVENT_GAP)
        if len(slot.activities) >= limits.MAX_PENDING_EVENTS:
            slot.activities.clear()
            slot.activities.append(Activity(False, EVENT_GAP))
        else:
            slot.activities.append(activity)
        slot.version = self._new_slot_version()
        slot.wake.set()

    def record_activity(self, slot: SessionSlot, activity: Activity) -> bool:
        if self.slots.get(slot.conversation_id) is not slot:
            return False
        self._append_activity(slot, activity)
        return True

    def take_activities(self, slot: SessionSlot) -> list[Activity]:
        if self.slots.get(slot.conversation_id) is not slot:
            return []
        items = list(slot.activities)
        slot.activities.clear()
        return items

    def request_recheck(self, task_id: str) -> None:
        record = self.tasks.get(task_id)
        if record is None or record.conversation_id is None:
            return
        slot = self.slots.get(record.conversation_id)
        if slot is not None and slot.task_id == task_id:
            slot.wake.set()

    def attach_waiter(self, record: TaskRecord, event: asyncio.Event):
        cid = record.conversation_id
        slot = self.slots.get(cid) if cid is not None else None
        if slot is not None and slot.task_id == record.task_id:
            slot.waiters.add(event)
            return slot
        self._orphan_waiters.setdefault(record.task_id, set()).add(event)
        return ("orphan", record.task_id)

    def detach_waiter(self, handle, event: asyncio.Event) -> None:
        if isinstance(handle, SessionSlot):
            handle.waiters.discard(event)
        elif isinstance(handle, tuple) and len(handle) == 2 and handle[0] == "orphan":
            waiters = self._orphan_waiters.get(handle[1])
            if waiters is not None:
                waiters.discard(event)
                if not waiters:
                    self._orphan_waiters.pop(handle[1], None)

    def _wake_waiters(self, task_id: str, *, extra_slot: SessionSlot | None = None) -> None:
        record = self.tasks.get(task_id)
        cid = record.conversation_id if record is not None else None
        slot = self.slots.get(cid) if cid is not None else None
        events = []
        if slot is not None and slot.task_id == task_id:
            events.extend(list(slot.waiters))
        if extra_slot is not None and extra_slot.task_id == task_id:
            events.extend(list(extra_slot.waiters))
        events.extend(list(self._orphan_waiters.get(task_id, ())))
        for event in events:
            event.set()

    def commit_observation(self, record: TaskRecord, slot: SessionSlot,
                           commit: ObservationCommit) -> bool:
        if not isinstance(commit, ObservationCommit):
            raise TypeError("commit must be ObservationCommit")
        if not self._task_slot_current(record, slot):
            return False
        if (commit.slot_version is not None
                and slot.version != commit.slot_version):
            return False
        cid = record.conversation_id
        if commit.background is not KEEP:
            slot.background = set(commit.background or ())
        if commit.last_notice_step is not KEEP:
            slot.last_notice_step = commit.last_notice_step
        slot.activity = commit.activity
        if cid is not None:
            self.session_activity[cid] = commit.activity
        if record.state in TERMINAL_TASK_STATES:
            self._release_result(record.task_id)
            slot.version = self._new_slot_version()
            self._wake_waiters(record.task_id)
            if commit.release and cid is not None:
                witness = None if commit.clear_witness is KEEP else commit.clear_witness
                self.release_slot(cid, record.task_id, activity=commit.activity,
                                  clear_witness=witness)
            return True
        if (commit.verified_target is not KEEP
                and commit.verified_target is not None
                and record.project_id is None):
            record.project_id, record.environment_id = commit.verified_target
        if commit.delivery is not KEEP:
            record.delivery = commit.delivery
        state = commit.state
        reason = commit.reason
        if state == "completed":
            self._release_result(record.task_id)
            result_text = None if commit.result_text is KEEP else commit.result_text
            reply_step = None if commit.reply_step is KEEP else commit.reply_step
            if result_text is None or reply_step is None:
                state = "uncertain"
                reason = "result_incomplete"
                result_text = None
                reply_step = None
            else:
                size = len(result_text.encode("utf-8"))
                if privacy.contains_secret(result_text):
                    state = "uncertain"
                    reason = "sensitive_result"
                    result_text = None
                    reply_step = None
                elif not self.result_budget_ok(record.task_id, size):
                    state = "uncertain"
                    reason = "resource_limit"
                    result_text = None
                    reply_step = None
                else:
                    self.result_bytes_used += size
                    record.result_text = result_text
                    record.reply_step = reply_step
                    record.result = None
        if state != "completed":
            record.reply_step = None
            record.result_text = None
            record.result = None
        record.state = state
        record.reason = reason
        if state in TERMINAL_TASK_STATES or (
                state == "uncertain" and reason in (
                    "resource_limit", "sensitive_result", "target_mismatch",
                    "target_unavailable", "target_unverified",
                    "ambiguous_input", "history_changed", "event_gap")):
            self._release_result(record.task_id)
        if commit.input_step is not KEEP:
            record.input_step = commit.input_step
        if commit.observed_models is not KEEP:
            record.observed_models = list(commit.observed_models)
        if commit.warnings is not KEEP:
            record.warnings = list(commit.warnings)
        if commit.actual_model is not KEEP:
            record.actual_model = commit.actual_model
        if commit.run_state is not KEEP and commit.run_state is not None:
            record.run_state = commit.run_state
        if commit.stale is not KEEP:
            record.stale = bool(commit.stale)
        record.last_observed_at = self.timestamp()
        if commit.pending_background is not KEEP:
            record.pending_background = commit.pending_background
        slot.version = self._new_slot_version()
        self._wake_waiters(record.task_id)
        if commit.release and cid is not None:
            witness = None if commit.clear_witness is KEEP else commit.clear_witness
            self.release_slot(cid, record.task_id, activity=commit.activity,
                              clear_witness=witness)
        return True

    def fail_observation(self, record: TaskRecord, slot: SessionSlot) -> None:
        """观察器意外退出时保留占位，暴露脱敏错误码并唤醒等待者。"""
        if record.state in TERMINAL_TASK_STATES:
            return
        cid = record.conversation_id
        if cid is None or self.slots.get(cid) is not slot:
            return
        self._release_result(record.task_id)
        record.state = "uncertain"
        record.reason = "internal_error"
        record.reply_step = None
        record.result_text = None
        record.result = None
        record.actual_model = None
        slot.activity = "unknown"
        self.session_activity[cid] = "unknown"
        record.last_observed_at = self.timestamp()
        slot.version = self._new_slot_version()
        self._wake_waiters(record.task_id)
        slot.wake.set()

    def begin_observation(self, record: TaskRecord, slot: SessionSlot, inbox: StopInbox):
        """P2 接管入口；由观察器协程在不阻塞派发的前提下持续汇合证据。"""
        if self._observer_factory is None:
            return None
        result = self._observer_factory(record, slot, inbox)
        if isinstance(result, asyncio.Task):
            slot.observe = result
        return result


async def wait_for_deadline(clock, deadline: float, *events):
    """等待任一事件或单调时钟截止点；支持显式订阅可控时钟，不依赖固定轮询。"""
    loop = asyncio.get_running_loop()
    wait_tasks = [asyncio.create_task(event.wait()) for event in events]
    subscribe = getattr(clock, "subscribe", None)
    unsubscribe = getattr(clock, "unsubscribe", None)
    token = None
    clock_event = asyncio.Event()
    clock_task = None

    def on_clock_change() -> None:
        loop.call_soon_threadsafe(clock_event.set)

    if callable(subscribe):
        token = subscribe(on_clock_change)
        clock_task = asyncio.create_task(clock_event.wait())
        wait_tasks.append(clock_task)
    try:
        while True:
            if any(event.is_set() for event in events):
                return "event"
            remaining = deadline - clock()
            if remaining <= 0:
                return "time"
            # 订阅式可控时钟由显式推进唤醒；生产 monotonic 时钟走带超时的等待。
            if token is not None:
                if clock_event.is_set():
                    clock_event.clear()
                    if clock_task in wait_tasks:
                        wait_tasks.remove(clock_task)
                    clock_task = asyncio.create_task(clock_event.wait())
                    wait_tasks.append(clock_task)
                await asyncio.wait(wait_tasks, return_when=asyncio.FIRST_COMPLETED)
                if any(event.is_set() for event in events):
                    return "event"
                continue
            await asyncio.wait(wait_tasks, timeout=remaining,
                               return_when=asyncio.FIRST_COMPLETED)
            if any(event.is_set() for event in events):
                return "event"
            if clock() >= deadline:
                return "time"
    finally:
        if token is not None and callable(unsubscribe):
            unsubscribe(token)
        for task in wait_tasks:
            if not task.done():
                task.cancel()
        if wait_tasks:
            await asyncio.gather(*wait_tasks, return_exceptions=True)


async def wait_task(manager: TaskManager, task_id: str,
                    timeout_seconds: int) -> dict:
    if manager.closing:
        raise TaskError("unavailable", "本机服务不可用。")
    record = manager.get_task(task_id)
    deadline = manager.clock() + timeout_seconds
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
            if manager.closing:
                raise TaskError("unavailable", "本机服务不可用。")
            current = manager.get_task(task_id)
            if current.state != state or event.is_set():
                continue
            await wait_for_deadline(manager.clock, deadline, event)
        finally:
            manager.detach_waiter(handle, event)
