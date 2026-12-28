"""控制协议 v1 的共享格式、别名、默认值与请求参数校验。"""

from __future__ import annotations

import re

import limits

PROTOCOL_VERSION = 1
MAX_PROMPT_BYTES = limits.MAX_PROMPT_BYTES
MAX_TITLE_BYTES = limits.MAX_TITLE_BYTES
MAX_CURSOR_BYTES = limits.MAX_CURSOR_BYTES
DEFAULT_PAGE_SIZE = 20
DEFAULT_OFFSET = 0
DEFAULT_LIMIT = 4096
DEFAULT_TIMEOUT = 30
MAX_INT = 2**31 - 1

ID_RE = re.compile(r"[A-Za-z0-9_-]{1,128}")
TASK_RE = re.compile(r"[a-f0-9]{32}\.[a-f0-9]{32}")
MODEL_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
REQUEST_RE = re.compile(r"[a-f0-9]{32}")
MODEL_ALIASES = {
    "neon-high": "gemini-4-neon-high",
    "neon-xhigh": "gemini-4-neon-xhigh",
}
DISPATCH_OPS = frozenset({"start", "send"})
TRANSPORT_CODES = frozenset({
    "unavailable", "permission_denied", "protocol_mismatch", "transport_error",
    "upstream_unavailable", "runtime_path_too_long",
})

MESSAGES = {
    "invalid_request": "请求格式或参数无效。",
    "not_implemented": "当前阶段尚未实现该操作。",
    "protocol_mismatch": "协议版本或实例不匹配，请同时更新 CLI 与插件。",
    "target_unavailable": "目标会话不存在或不可用。",
    "target_unverified": "无法核实目标会话。",
    "target_mismatch": "目标与预期不一致。",
    "upstream_unavailable": "上游服务不可用，请检查 App 和插件状态。",
    "unavailable": "本机服务不可用。",
    "busy": "会话仍在执行。",
    "activity_unknown": "无法确认会话当前活动。",
    "binding_conflict": "目标会话已被其他任务占用。",
    "request_conflict": "相同请求 ID 的参数不一致。",
    "invalid_cursor": "游标无效或已失效，请从第一页重新查询。",
    "invalid_offset": "正文偏移超出范围。",
    "task_unavailable": "任务不存在或已不在当前实例。",
    "resource_limit": "资源限制已满，请稍后重试。",
    "permission_denied": "当前用户无权访问。",
    "transport_error": "本机连接中断。",
}


def error_message(code: str, message: str | None = None) -> str:
    return message or MESSAGES.get(code, "请求失败。")


class ProtocolError(Exception):
    """校验失败；code 使用服务端稳定错误码，message 为可展示文本。"""

    def __init__(self, code: str = "invalid_request",
                 message: str = "请求格式或参数无效。"):
        super().__init__(message)
        self.code = code
        self.message = message


def valid_id(value) -> bool:
    return isinstance(value, str) and ID_RE.fullmatch(value) is not None


def valid_task_id(value) -> bool:
    return isinstance(value, str) and TASK_RE.fullmatch(value) is not None


def valid_request_id(value) -> bool:
    return isinstance(value, str) and REQUEST_RE.fullmatch(value) is not None


def valid_model(value) -> bool:
    return isinstance(value, str) and MODEL_RE.fullmatch(value) is not None


def valid_int(value, low: int, high: int) -> bool:
    return type(value) is int and low <= value <= high


def expand_model(model: str | None) -> str | None:
    if model is None:
        return None
    return MODEL_ALIASES.get(model, model)


def validate_prompt(value) -> None:
    if not isinstance(value, str) or "\x00" in value or not value.strip():
        raise ProtocolError()
    try:
        raw = value.encode("utf-8")
    except UnicodeEncodeError:
        raise ProtocolError() from None
    if len(raw) > MAX_PROMPT_BYTES:
        raise ProtocolError()


def validate_title(value) -> None:
    if (not isinstance(value, str) or not value.strip()
            or any(ch in value for ch in ("\n", "\r", "\x00"))):
        raise ProtocolError()
    try:
        raw = value.encode("utf-8")
    except UnicodeEncodeError:
        raise ProtocolError() from None
    if len(raw) > MAX_TITLE_BYTES:
        raise ProtocolError()


def validate_cursor(value) -> None:
    if (not isinstance(value, str) or not value or "\x00" in value
            or "\n" in value or "\r" in value):
        raise ProtocolError()
    if len(value.encode("utf-8", "surrogatepass")) > MAX_CURSOR_BYTES:
        raise ProtocolError()


def _require(condition: bool, code: str = "invalid_request",
             message: str | None = None) -> None:
    if not condition:
        raise ProtocolError(code, message or "请求格式或参数无效。")


def validate_args(op, args) -> None:
    """服务端独立校验请求 op 与 args；不依赖 CLI 已做过的检查。"""
    if not isinstance(op, str) or not isinstance(args, dict):
        raise ProtocolError()
    if op == "projects":
        _require(set(args) <= {"project_id", "page_size", "cursor"})
        if "project_id" in args:
            _require(valid_id(args["project_id"]))
        if "page_size" in args:
            _require(valid_int(args["page_size"], 1, 100))
        if "cursor" in args:
            validate_cursor(args["cursor"])
    elif op == "sessions":
        _require("project_id" in args
                 and set(args) <= {"project_id", "page_size", "cursor"})
        _require(valid_id(args["project_id"]))
        if "page_size" in args:
            _require(valid_int(args["page_size"], 1, 100))
        if "cursor" in args:
            validate_cursor(args["cursor"])
    elif op == "start":
        allowed = {"project_id", "prompt", "environment_id", "title", "model"}
        _require("project_id" in args and "prompt" in args and set(args) <= allowed)
        _require(valid_id(args["project_id"]))
        validate_prompt(args["prompt"])
        if "environment_id" in args:
            _require(valid_id(args["environment_id"]))
        if "title" in args:
            validate_title(args["title"])
        if "model" in args:
            _require(valid_model(args["model"]))
    elif op == "send":
        allowed = {"conversation_id", "prompt", "expected_project_id",
                   "expected_environment_id", "model"}
        _require("conversation_id" in args and "prompt" in args
                 and set(args) <= allowed)
        _require(valid_id(args["conversation_id"]))
        validate_prompt(args["prompt"])
        if args["prompt"].startswith("-"):
            raise ProtocolError("invalid_request", "正文不能以连字符开头。")
        if "expected_project_id" in args:
            _require(valid_id(args["expected_project_id"]))
        if "expected_environment_id" in args:
            value = args["expected_environment_id"]
            _require(value is None or valid_id(value))
        if "model" in args:
            _require(valid_model(args["model"]))
    elif op == "status":
        allowed = {"task_id", "conversation_id", "offset", "limit"}
        _require(set(args) <= allowed)
        has_conversation = "conversation_id" in args
        has_task = "task_id" in args
        _require(has_conversation != has_task)
        if has_conversation:
            _require(set(args) == {"conversation_id"}
                     and valid_id(args["conversation_id"]))
        else:
            _require(valid_task_id(args["task_id"]))
            if "offset" in args:
                _require(valid_int(args["offset"], 0, MAX_INT))
            if "limit" in args:
                _require(valid_int(args["limit"], 1, 16384))
    elif op == "wait":
        _require("task_id" in args
                 and set(args) <= {"task_id", "timeout_seconds"})
        _require(valid_task_id(args["task_id"]))
        if "timeout_seconds" in args:
            _require(valid_int(args["timeout_seconds"], 0, MAX_INT))
    else:
        raise ProtocolError()
