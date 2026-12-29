"""每个 Sidecar 实例的会话登记。所有变更由 TaskManager 在事件循环中同步调用。"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import limits
from hook import Stop
from storage.transcript import Baseline, ClearWitness, TranscriptCursor

if TYPE_CHECKING:
    from observation.observer import StopInbox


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
        if len(self.stops) >= limits.MAX_CREATE_WINDOW_STOPS:
            self.overflow = True
            self.stops.clear()
            return
        self.stops.append(stop)


class SessionRegistry:
    """只维护会话状态。任务结算、预算和等待者生命周期由管理器协调。"""

    def __init__(self, inboxes: dict[str, StopInbox]):
        self.inboxes = inboxes
        self.reservations: dict[str, Reservation] = {}
        self.slots: dict[str, SessionSlot] = {}
        self.create_windows: dict[str, CreateWindow] = {}
        self.session_activity: dict[str, str] = {}
        self.session_clear_witness: dict[str, ClearWitness] = {}
        self._known_conversations: dict[str, int] = {}
        self._generation = 0
        self._last_slot_version = 0

    def reserve(self, conversation_id: str, request_id: str) -> Reservation | None:
        if conversation_id in self.slots or conversation_id in self.reservations:
            return None
        self._generation += 1
        reservation = Reservation(conversation_id, request_id, self._generation)
        self.reservations[conversation_id] = reservation
        return reservation

    def reservation_valid(self, reservation: Reservation) -> bool:
        return self.reservations.get(reservation.conversation_id) is reservation

    def release_reservation(self, reservation: Reservation) -> None:
        if self.reservation_valid(reservation):
            self.reservations.pop(reservation.conversation_id, None)

    def open_create_window(self, task_id: str, project_id: str) -> CreateWindow:
        window = CreateWindow(task_id, project_id, time.monotonic_ns())
        self.create_windows[task_id] = window
        return window

    def close_create_window(self, task_id: str) -> CreateWindow | None:
        return self.create_windows.pop(task_id, None)

    def blocks_send(self, conversation_id: str, project_id: str) -> bool:
        # 只有在同项目所有创建窗口打开前就已知的会话，才能排除与在途创建冲突。
        known = self._known_conversations.get(conversation_id)
        return any(window.project_id == project_id
                   and (known is None or known >= window.opened_ns)
                   for window in self.create_windows.values())

    def retain_early_stop(self, stop: Stop) -> bool:
        windows = list(self.create_windows.values())
        if not windows:
            return False
        for window in windows:
            window.add_stop(stop)
        return True

    def mark_known(self, conversation_id: str, at_ns: int | None = None) -> None:
        at = time.monotonic_ns() if at_ns is None else at_ns
        previous = self._known_conversations.get(conversation_id)
        if previous is None or at < previous:
            self._known_conversations[conversation_id] = at

    def _new_slot_version(self) -> int:
        self._last_slot_version += 1
        return self._last_slot_version

    def bump(self, slot: SessionSlot, *, wake: bool = True) -> None:
        slot.version = self._new_slot_version()
        if wake:
            slot.wake.set()

    def bind(self, conversation_id: str, task_id: str, *, baseline: Baseline,
             inbox: StopInbox, activity: str) -> SessionSlot | None:
        if conversation_id in self.slots or (
                conversation_id in self.inboxes
                and self.inboxes.get(conversation_id) is not inbox):
            return None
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

    def release(self, conversation_id: str, task_id: str, *, activity: str | None,
                clear_witness: ClearWitness | None) -> SessionSlot | None:
        slot = self.slots.get(conversation_id)
        if slot is None or slot.task_id != task_id:
            return None
        del self.slots[conversation_id]
        if slot.inbox is not None and self.inboxes.get(conversation_id) is slot.inbox:
            del self.inboxes[conversation_id]
        if activity is not None:
            self.session_activity[conversation_id] = activity
            if (activity == "clear"
                    and isinstance(clear_witness, ClearWitness)
                    and clear_witness.conversation_id == conversation_id
                    and isinstance(clear_witness.cursor, TranscriptCursor)):
                self.session_clear_witness[conversation_id] = clear_witness
            else:
                self.session_clear_witness.pop(conversation_id, None)
        return slot

    def publish_activity(self, slot: SessionSlot, activity: str) -> None:
        slot.activity = activity
        self.session_activity[slot.conversation_id] = activity

    def drop_clear_witness(self, conversation_id: str) -> None:
        self.session_clear_witness.pop(conversation_id, None)
        if self.session_activity.get(conversation_id) == "clear":
            self.session_activity[conversation_id] = "unknown"
