"""观察窗口的活动信号接口与 Stop 收件箱。"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from dataclasses import dataclass
from typing import Protocol

from hook import Stop, conversation_id

EVENT_GAP = "event_gap"
MAX_PENDING_EVENTS = 64
MAX_SEEN_EVENTS = 1024


@dataclass(frozen=True)
class Activity:
    fully_idle: bool
    reason: str | None = None


class ActivitySource(Protocol):
    """一个观察窗口内的信号来源。未来只读等待 RPC 可返回没有终止原因的信号。"""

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
        self._last_ns: int | None = None
        self._gap = False
        self._ready = asyncio.Event()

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
        self._pending.append(Activity(stop.fully_idle, stop.reason))
        self._ready.set()
        return True

    async def next_activity(self) -> Activity:
        """按顺序消费一次；等待被取消时不清空已排队的信号。"""
        while True:
            if self._gap:
                self._gap = False
                self._pending.clear()
                self._ready.clear()
                return Activity(False, EVENT_GAP)
            if self._pending:
                activity = self._pending.popleft()
                if not self._pending and not self._gap:
                    self._ready.clear()
                return activity
            self._ready.clear()
            await self._ready.wait()
