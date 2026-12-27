"""短进程只投递白名单中的 Stop 字段，不接触会话文件或审批。"""

from __future__ import annotations

import re
import secrets
import sys
from dataclasses import dataclass

from ipc import STOP_LIMIT, connect, parse_json_object, runtime_paths, send_frame

MAX_INPUT = 1024 * 1024
ID_RE = re.compile(r"[A-Za-z0-9_-]{1,128}")
REASON_RE = re.compile(r"[A-Z][A-Z0-9_]{0,63}")
EVENT_RE = re.compile(r"[a-f0-9]{32}")


def conversation_id(value: str) -> str:
    if not isinstance(value, str) or not ID_RE.fullmatch(value):
        raise ValueError("invalid conversation ID")
    return value


@dataclass(frozen=True)
class Stop:
    conversation: str
    root: str
    fully_idle: bool
    reason: str
    started_ns: int
    event_id: str

    def __post_init__(self) -> None:
        conversation_id(self.conversation)
        if not isinstance(self.root, str):
            raise ValueError("invalid root conversation")
        if self.root and self.root != self.conversation:
            raise ValueError("child conversation")
        if type(self.fully_idle) is not bool:
            raise ValueError("invalid fully_idle")
        if not isinstance(self.reason, str) or not REASON_RE.fullmatch(self.reason):
            raise ValueError("invalid termination reason")
        if type(self.started_ns) is not int or self.started_ns <= 0:
            raise ValueError("invalid event time")
        if not isinstance(self.event_id, str) or not EVENT_RE.fullmatch(self.event_id):
            raise ValueError("invalid event ID")


def notify(started_ns: int) -> None:
    try:
        raw = sys.stdin.buffer.read(MAX_INPUT + 1)
        if len(raw) > MAX_INPUT:
            return
        data = parse_json_object(raw)
        if data.get("hookEventName") != "Stop":
            return
        root = data.get("rootConversationId", "")
        if not isinstance(root, str):
            return
        stop = Stop(
            conversation=data["conversationId"],
            root=root,
            fully_idle=data["fullyIdle"],
            reason=data["terminationReason"],
            started_ns=started_ns,
            event_id=secrets.token_hex(16),
        )
        frame = {
            "conversation": stop.conversation,
            "root": stop.root,
            "fully_idle": stop.fully_idle,
            "reason": stop.reason,
            "started_ns": stop.started_ns,
            "event_id": stop.event_id,
        }
        with connect(runtime_paths().stop, 0.15) as client:
            send_frame(client, frame, STOP_LIMIT)
    except Exception:
        # 通知失败不落盘、不重试，也不回显输入或异常正文。
        pass
    finally:
        try:
            sys.stdout.write("{}\n")
            sys.stdout.flush()
        except Exception:
            pass
