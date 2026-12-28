"""会话步骤、用户输入和后台通知的无状态解析，供实时观察与历史回放共用。"""

from __future__ import annotations

import hashlib
import json
import re

import privacy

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


class TranscriptError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


def canonical_row_digest(row: dict) -> str:
    raw = json.dumps(row, sort_keys=True, ensure_ascii=False, allow_nan=False,
                     separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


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


def canceled_task_id(message: dict, cid: str, message_id: str) -> str | None:
    """仅接受宿主发给本会话、可追溯至同一步 run_command 的取消通知。"""
    source = message.get("sourceMetadata")
    if not isinstance(source, dict):
        return None
    tool = source.get("tool")
    step = source.get("stepIndex")
    if not isinstance(tool, dict) or type(step) is not int or step < 0:
        return None
    call = tool.get("toolCall")
    task = f"{cid}/task-{step}"
    content = message.get("content")
    header = f'Task id "{task}" was canceled with result:\nTool execution was canceled'
    if (message.get("id") == message_id and message.get("recipient") == cid
            and message.get("sender") == task and message.get("hideFromUser") is True
            and message.get("priority") == "MESSAGE_PRIORITY_LOW"
            and source.get("contentKind") == "CONTENT_KIND_CONVERSATION"
            and source.get("conversationId") == source.get("rootConversationId") == cid
            and tool.get("conversationId") == cid
            and type(tool.get("stepIndex")) is int and tool["stepIndex"] == step
            and isinstance(call, dict) and call.get("name") == "run_command"
            and isinstance(content, str)
            and (content == header or content.startswith(header + "\n"))):
        return task
    return None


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


def row_shape(row: dict) -> tuple[str, str, str, str, list | None, str | None] | None:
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


def resolved_shape(resolved: dict) -> tuple[str, list | None, str | None] | None:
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
