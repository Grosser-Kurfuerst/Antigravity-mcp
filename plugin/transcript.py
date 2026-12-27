"""只读 2.43.1 会话记录，提供续发前基线、后台任务集合与正文补读。"""

from __future__ import annotations

import hashlib
import os
import re
from dataclasses import dataclass
from pathlib import Path

import files
from hook import conversation_id
from ipc import IpcError, parse_json_object

MAX_BYTES = 32 * 1024 * 1024
MAX_LINE_BYTES = 8 * 1024 * 1024
START = re.compile(
    r"(?:^|\n)Tool is running as a background task with task id: ([A-Za-z0-9_-]+/task-[0-9]+)\r?(?=\n|$)"
)
ENVELOPE_TOKEN = re.compile(r"(?m)^<SYSTEM_MESSAGE>")
NOTICE_HEADER = re.compile(
    r'^\[Message\] timestamp=\S+ sender=([A-Za-z0-9_-]+/task-[0-9]+) '
    r'priority=\w+ content=Task id "([A-Za-z0-9_-]+/task-[0-9]+)" finished with result:'
)


def _finished_task_id(text: str) -> str | None:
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


class TranscriptError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class Baseline:
    conversation_id: str
    last_step: int
    file_name: str | None
    dev: int | None
    ino: int | None
    consumed: int
    digest: str
    pending: frozenset[str]
    input_step: int | None
    reply_step: int | None
    reply_model: str | None

    @classmethod
    def empty(cls, cid: str) -> "Baseline":
        return cls(cid, -1, None, None, None, 0, "", frozenset(), None, None, None)


class _Evidence:
    def __init__(self) -> None:
        self.last = -1
        self.pending: set[str] = set()
        self.extra_input = False
        self.partial = False
        self.incomplete = False
        self.current_input_step: int | None = None
        self.model_since_input = False
        self.last_reply_step: int | None = None
        self.last_reply_input_step: int | None = None
        self.last_reply_had_tools = False
        self.last_reply_model: str | None = None
        self.input_step: int | None = None
        self.reply_step: int | None = None

    def append(self, row: dict, cid: str, full_loader=None) -> None:
        idx = row.get("step_index")
        if type(idx) is not int or idx != self.last + 1:
            raise TranscriptError("activity_unknown", "会话记录步骤不连续。")
        self.last = idx
        kind = row.get("type")
        status = row.get("status")
        source = row.get("source")
        if not all(isinstance(value, str) for value in (kind, status, source)):
            raise TranscriptError("activity_unknown", "会话记录格式无法识别。")
        truncated = row.get("truncated_fields", [])
        if not isinstance(truncated, list) or not all(isinstance(v, str) for v in truncated):
            raise TranscriptError("activity_unknown", "会话记录截断信息无效。")
        text = row.get("content", "")
        if not isinstance(text, str):
            raise TranscriptError("activity_unknown", "会话记录正文无效。")
        tool_calls = row.get("tool_calls")
        if "content" in truncated:
            if full_loader is None:
                raise TranscriptError("activity_unknown", "会话记录正文不完整。")
            try:
                full = full_loader(idx, row)
            except TranscriptError:
                raise TranscriptError("activity_unknown", "会话记录正文不完整。") from None
            if not isinstance(full.get("content"), str):
                raise TranscriptError("activity_unknown", "完整正文无效。")
            text = full["content"]
            full_truncated = full.get("truncated_fields", [])
            if (not isinstance(full_truncated, list)
                    or not all(isinstance(v, str) for v in full_truncated)):
                raise TranscriptError("activity_unknown", "完整正文截断信息无效。")
            if full_truncated:
                raise TranscriptError("activity_unknown", "完整正文仍不完整。")
            tool_calls = full.get("tool_calls")
        if any(field != "content" for field in truncated):
            raise TranscriptError("activity_unknown", "会话记录含未支持截断字段。")
        if tool_calls is not None and not isinstance(tool_calls, list):
            raise TranscriptError("activity_unknown", "工具调用信息无效。")
        if kind == "USER_INPUT":
            if source != "USER_EXPLICIT" or status != "DONE":
                self.extra_input = True
            elif self.current_input_step is not None and not self.model_since_input:
                self.extra_input = True
            else:
                self.current_input_step = idx
                self.model_since_input = False
        elif kind == "GENERIC" and status == "RUNNING":
            starts = list(START.finditer(text))
            if len(starts) != 1 or starts[0].group(1) != f"{cid}/task-{idx}":
                raise TranscriptError("activity_unknown", "无法识别后台任务活动。")
            self.pending.add(starts[0].group(1))
        elif kind == "SYSTEM_MESSAGE" and source == "SYSTEM" and status == "DONE":
            task_id = _finished_task_id(text)
            if task_id is not None:
                self.pending.discard(task_id)
        elif kind == "PLANNER_RESPONSE" and source == "MODEL" and status == "DONE":
            self.last_reply_had_tools = bool(tool_calls)
            if not tool_calls and text.strip():
                self.last_reply_input_step = self.current_input_step
                self.last_reply_step = idx
                self.last_reply_model = row.get("model") if isinstance(row.get("model"), str) else None
                self.input_step = self.last_reply_input_step
                self.reply_step = idx
                self.model_since_input = True
            else:
                self.last_reply_step = None
                self.last_reply_input_step = None
                self.reply_step = None



class TranscriptReader:
    def __init__(self, cid: str, *, root: Path | None = None):
        try:
            self.cid = conversation_id(cid)
        except ValueError:
            raise TranscriptError("activity_unknown", "会话标识无效。") from None
        self.root = Path.home() if root is None else root
        self.logs = (self.root / ".gemini" / "antigravity" / "brain" / self.cid
                     / ".system_generated" / "logs")
        self.main_path = self.logs / "transcript.jsonl"
        self.full_path = self.logs / "transcript_full.jsonl"

    def _read_bounded(self, path: Path, code: str) -> tuple[bytes, os.stat_result]:
        fd = files.open_relative(path, self.root, directory=False)
        if fd is None:
            raise TranscriptError(code, "会话记录缺失或不可读。")
        try:
            info = os.fstat(fd)
            data = bytearray()
            while True:
                chunk = os.read(fd, 65536)
                if not chunk:
                    break
                data.extend(chunk)
                if len(data) > MAX_BYTES:
                    raise TranscriptError(code, "会话记录超过限制。")
            return bytes(data), info
        except OSError:
            raise TranscriptError(code, "会话记录不可读。") from None
        finally:
            try:
                os.close(fd)
            except OSError:
                pass

    @staticmethod
    def _parse_line(line: bytes, code: str) -> dict:
        if not line or len(line) > MAX_LINE_BYTES:
            raise TranscriptError(code, "会话记录行无效。")
        try:
            row = parse_json_object(line)
        except IpcError:
            raise TranscriptError(code, "会话记录无法解析。") from None
        return row

    def _lines(self, raw: bytes, code: str) -> list[dict]:
        if not raw or not raw.endswith(b"\n"):
            raise TranscriptError(code, "会话记录末尾不完整。")
        rows = []
        for line in raw[:-1].split(b"\n"):
            rows.append(self._parse_line(line, code))
        return rows

    def read_full(self, step_index: int, main_row: dict | None = None) -> dict:
        if type(step_index) is not int or step_index < 0:
            raise TranscriptError("result_incomplete", "步骤号无效。")
        raw, _ = self._read_bounded(self.full_path, "result_incomplete")
        try:
            rows = self._lines(raw, "result_incomplete")
        except TranscriptError:
            raise TranscriptError("result_incomplete", "完整正文不可用。") from None
        matched: dict | None = None
        for row in rows:
            if row.get("step_index") != step_index:
                continue
            if matched is not None:
                raise TranscriptError("result_incomplete", "完整正文存在冲突。")
            if (not all(isinstance(row.get(key), str) for key in ("source", "type", "status"))
                    or not isinstance(row.get("content"), str)):
                raise TranscriptError("result_incomplete", "完整正文记录无效。")
            full_truncated = row.get("truncated_fields", [])
            if (not isinstance(full_truncated, list)
                    or not all(isinstance(v, str) for v in full_truncated)):
                raise TranscriptError("result_incomplete", "完整正文截断信息无效。")
            if full_truncated:
                raise TranscriptError("result_incomplete", "完整正文仍被截断。")
            full_tools = row.get("tool_calls")
            if full_tools is not None and not isinstance(full_tools, list):
                raise TranscriptError("result_incomplete", "工具调用信息无效。")
            if main_row is not None:
                if (row.get("step_index") != main_row.get("step_index")
                        or row.get("source") != main_row.get("source")
                        or row.get("type") != main_row.get("type")
                        or row.get("status") != main_row.get("status")):
                    raise TranscriptError("result_incomplete", "完整正文与主记录冲突。")
                main_tools = main_row.get("tool_calls")
                if main_tools is not None and not isinstance(main_tools, list):
                    raise TranscriptError("result_incomplete", "工具调用信息无效。")
                if (main_tools or []) != (full_tools or []):
                    raise TranscriptError("result_incomplete", "完整正文与主记录冲突。")
            matched = row
        if matched is None:
            raise TranscriptError("result_incomplete", "完整正文缺失。")
        return matched

    def baseline(self) -> Baseline:
        raw, info = self._read_bounded(self.main_path, "activity_unknown")
        try:
            rows = self._lines(raw, "activity_unknown")
        except TranscriptError as exc:
            raise TranscriptError("activity_unknown", exc.message) from None
        evidence = _Evidence()
        for row in rows:
            evidence.append(row, self.cid, self.read_full)
        if evidence.last < 0:
            raise TranscriptError("activity_unknown", "会话记录为空。")
        if evidence.extra_input:
            raise TranscriptError("activity_unknown", "会话记录包含额外输入。")
        last_row = rows[-1]
        if not (last_row.get("type") == "PLANNER_RESPONSE"
                and last_row.get("source") == "MODEL"
                and last_row.get("status") == "DONE"
                and not last_row.get("tool_calls")
                and evidence.reply_step == evidence.last
                and evidence.last_reply_input_step is not None):
            raise TranscriptError("activity_unknown", "末轮不是完整的普通回复。")
        return Baseline(
            conversation_id=self.cid,
            last_step=evidence.last,
            file_name="transcript.jsonl",
            dev=info.st_dev,
            ino=info.st_ino,
            consumed=len(raw),
            digest=hashlib.sha256(raw).hexdigest(),
            pending=frozenset(evidence.pending),
            input_step=evidence.input_step,
            reply_step=evidence.reply_step,
            reply_model=evidence.last_reply_model,
        )

    def verify_unchanged(self, baseline: Baseline) -> None:
        if baseline.file_name is None:
            return
        raw, info = self._read_bounded(self.main_path, "activity_unknown")
        if ((info.st_dev, info.st_ino) != (baseline.dev, baseline.ino)
                or len(raw) != baseline.consumed
                or hashlib.sha256(raw).hexdigest() != baseline.digest):
            raise TranscriptError("activity_unknown", "会话记录已发生变化。")


def baseline(cid: str, *, root: Path | None = None) -> Baseline:
    return TranscriptReader(cid, root=root).baseline()
