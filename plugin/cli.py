"""agy-bridge 命令行：参数校验、本机握手、请求发送和结果输出。"""

from __future__ import annotations

import argparse
import json
import re
import secrets
import sys

import limits
import privacy
from ipc import (
    CONTROL_LIMIT,
    IpcError,
    connect,
    recv_frame,
    runtime_paths,
    send_frame,
)

PROTOCOL_VERSION = 1
MAX_PROMPT_BYTES = limits.MAX_PROMPT_BYTES
MAX_TITLE_BYTES = limits.MAX_TITLE_BYTES
MAX_CURSOR_BYTES = limits.MAX_CURSOR_BYTES
DEFAULT_PAGE_SIZE = 20
DEFAULT_OFFSET = 0
DEFAULT_LIMIT = 4096
DEFAULT_TIMEOUT = 30
MAX_INT = 2**31 - 1
CONNECT_TIMEOUT = 2.0
FIRST_FRAME_TIMEOUT = 2.0
RESPONSE_TIMEOUT = 45.0
WAIT_RESPONSE_MARGIN = 10.0
DISPATCH_OPS = frozenset({"start", "send"})

ID_RE = re.compile(r"[A-Za-z0-9_-]{1,128}")
TASK_RE = re.compile(r"[a-f0-9]{32}\.[a-f0-9]{32}")
MODEL_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
REQUEST_RE = re.compile(r"[a-f0-9]{32}")
MODEL_ALIASES = {
    "neon-high": "gemini-4-neon-high",
    "neon-xhigh": "gemini-4-neon-xhigh",
}
TRANSPORT_CODES = frozenset({
    "unavailable", "permission_denied", "protocol_mismatch", "transport_error",
    "upstream_unavailable", "runtime_path_too_long",
})


class UsageError(Exception):
    pass


class Parser(argparse.ArgumentParser):
    def __init__(self, *args, **kwargs):
        kwargs.setdefault("allow_abbrev", False)
        super().__init__(*args, **kwargs)

    def error(self, message):
        raise UsageError(message)


class StoreOnce(argparse.Action):
    def __call__(self, parser, namespace, values, option_string=None):
        used = getattr(namespace, "_used_options", None)
        if used is None:
            used = set()
            setattr(namespace, "_used_options", used)
        if self.dest in used:
            raise argparse.ArgumentError(self, "重复参数")
        used.add(self.dest)
        setattr(namespace, self.dest, values)


class FlagOnce(argparse.Action):
    def __init__(self, option_strings, dest, **kwargs):
        kwargs.pop("nargs", None)
        kwargs.setdefault("default", False)
        super().__init__(option_strings, dest, nargs=0, **kwargs)

    def __call__(self, parser, namespace, values, option_string=None):
        used = getattr(namespace, "_used_options", None)
        if used is None:
            used = set()
            setattr(namespace, "_used_options", used)
        if self.dest in used:
            raise argparse.ArgumentError(self, "重复参数")
        used.add(self.dest)
        setattr(namespace, self.dest, True)


def _parse_id(value: str) -> str:
    if not ID_RE.fullmatch(value):
        raise argparse.ArgumentTypeError("ID 无效")
    return value


def _parse_task_id(value: str) -> str:
    if not TASK_RE.fullmatch(value):
        raise argparse.ArgumentTypeError("任务 ID 无效")
    return value


def _parse_model(value: str) -> str:
    mapped = MODEL_ALIASES.get(value, value)
    if not MODEL_RE.fullmatch(mapped):
        raise argparse.ArgumentTypeError("模型无效")
    return mapped


def _parse_title(value: str) -> str:
    if not value.strip() or any(ch in value for ch in ("\n", "\r", "\x00")):
        raise argparse.ArgumentTypeError("标题无效")
    try:
        raw = value.encode("utf-8")
    except UnicodeEncodeError:
        raise argparse.ArgumentTypeError("标题无效") from None
    if len(raw) > MAX_TITLE_BYTES:
        raise argparse.ArgumentTypeError("标题过长")
    return value


def _parse_cursor(value: str) -> str:
    if (not value or "\x00" in value or "\n" in value or "\r" in value
            or len(value.encode("utf-8", "surrogatepass")) > MAX_CURSOR_BYTES):
        raise argparse.ArgumentTypeError("游标无效")
    return value


def _parse_expect_environment(value: str):
    if value == "default":
        return None
    return _parse_id(value)


def _bounded_int(low: int, high: int, label: str):
    def parse(value: str) -> int:
        if not re.fullmatch(r"-?[0-9]+", value):
            raise argparse.ArgumentTypeError(f"{label} 必须是整数")
        number = int(value, 10)
        if not low <= number <= high:
            raise argparse.ArgumentTypeError(f"{label} 超出范围")
        return number
    return parse


def build_parser() -> Parser:
    parser = Parser(prog="agy-bridge", description="通过本机 Antigravity 插件查询指定桌面会话。")
    sub = parser.add_subparsers(dest="command", required=True, parser_class=Parser,
                                metavar="COMMAND")
    projects = sub.add_parser("projects", help="列出项目", description="列出本机项目。")
    projects.add_argument("--project", dest="project", action=StoreOnce,
                          type=_parse_id, metavar="ID", help="限定项目 ID")
    projects.add_argument("--page-size", dest="page_size", action=StoreOnce,
                          type=_bounded_int(1, 100, "page-size"), metavar="N",
                          help="分页大小 1-100，默认 20")
    projects.add_argument("--cursor", dest="cursor", action=StoreOnce,
                          type=_parse_cursor, metavar="TOKEN", help="下一页游标")

    sessions = sub.add_parser("sessions", help="列出项目会话", description="列出项目下的顶层会话。")
    sessions.add_argument("--project", dest="project", action=StoreOnce, required=True,
                          type=_parse_id, metavar="ID", help="项目 ID")
    sessions.add_argument("--page-size", dest="page_size", action=StoreOnce,
                          type=_bounded_int(1, 100, "page-size"), metavar="N",
                          help="分页大小 1-100，默认 20")
    sessions.add_argument("--cursor", dest="cursor", action=StoreOnce,
                          type=_parse_cursor, metavar="TOKEN", help="下一页游标")

    start = sub.add_parser("start", help="新建会话任务", description="新建会话并提交首条提示。")
    start.add_argument("--project", dest="project", action=StoreOnce, required=True,
                       type=_parse_id, metavar="ID", help="项目 ID")
    start.add_argument("--stdin", dest="stdin", action=FlagOnce, required=True,
                       help="从标准输入读取任务正文")
    start.add_argument("--environment", dest="environment", action=StoreOnce,
                       type=_parse_id, metavar="ID", help="环境 ID，省略为默认工作区")
    start.add_argument("--title", dest="title", action=StoreOnce,
                       type=_parse_title, metavar="TEXT", help="单行标题")
    start.add_argument("--model", dest="model", action=StoreOnce,
                       type=_parse_model, metavar="MODEL", help="模型或 neon-high/neon-xhigh")

    send = sub.add_parser("send", help="续发会话任务", description="向已有会话续发一条提示。")
    send.add_argument("--session", dest="session", action=StoreOnce, required=True,
                      type=_parse_id, metavar="ID", help="会话 ID")
    send.add_argument("--stdin", dest="stdin", action=FlagOnce, required=True,
                      help="从标准输入读取任务正文")
    send.add_argument("--expect-project", dest="expect_project", action=StoreOnce,
                      type=_parse_id, metavar="ID", help="断言项目归属")
    send.add_argument("--expect-environment", dest="expect_environment", action=StoreOnce,
                      type=_parse_expect_environment, metavar="ID",
                      help="断言环境归属，default 表示默认工作区")
    send.add_argument("--model", dest="model", action=StoreOnce,
                      type=_parse_model, metavar="MODEL", help="模型或 neon-high/neon-xhigh")

    status = sub.add_parser("status", help="查询状态", description="按任务 ID 或会话 ID 查询状态。")
    status.add_argument("task_id", nargs="?", type=_parse_task_id, metavar="TASK_ID",
                        help="任务 ID 或 --session 二选一")
    status.add_argument("--session", dest="session", action=StoreOnce,
                        type=_parse_id, metavar="ID", help="按会话 ID 查询")
    status.add_argument("--offset", dest="offset", action=StoreOnce,
                        type=_bounded_int(0, MAX_INT, "offset"), metavar="N",
                        help="任务正文起始码点，默认 0")
    status.add_argument("--limit", dest="limit", action=StoreOnce,
                        type=_bounded_int(1, 16384, "limit"), metavar="N",
                        help="任务正文页长 1-16384，默认 4096")

    wait = sub.add_parser("wait", help="等待任务", description="等待指定任务结束。")
    wait.add_argument("task_id", type=_parse_task_id, metavar="TASK_ID", help="任务 ID")
    wait.add_argument("--timeout", dest="timeout", action=StoreOnce,
                      type=_bounded_int(0, MAX_INT, "timeout"), metavar="SECONDS",
                      help="等待秒数，默认 30")
    return parser


def _extract_json(argv: list[str]) -> tuple[bool, list[str], str | None]:
    json_mode = False
    rest: list[str] = []
    for token in argv:
        if token == "--json":
            if json_mode:
                return True, rest, "重复的 --json"
            json_mode = True
        else:
            rest.append(token)
    return json_mode, rest, None


def _read_prompt() -> str:
    try:
        stream = sys.stdin.buffer
    except AttributeError:
        raise UsageError("无法读取标准输入") from None
    data = bytearray()
    try:
        while len(data) <= MAX_PROMPT_BYTES:
            chunk = stream.read(min(65536, MAX_PROMPT_BYTES + 1 - len(data)))
            if not chunk:
                break
            data.extend(chunk)
    except OSError:
        raise UsageError("读取正文失败") from None
    if len(data) > MAX_PROMPT_BYTES:
        raise UsageError("正文超过 64 KiB 上限")
    try:
        text = bytes(data).decode("utf-8", "strict")
    except UnicodeDecodeError:
        raise UsageError("正文不是合法的 UTF-8") from None
    if "\x00" in text:
        raise UsageError("正文包含 NUL")
    if not text.strip():
        raise UsageError("正文不能为空白")
    return text


def _build_args(ns, prompt: str | None) -> dict:
    command = ns.command
    used = getattr(ns, "_used_options", set())
    if command == "projects":
        args = {"page_size": ns.page_size if ns.page_size is not None else DEFAULT_PAGE_SIZE}
        if ns.project is not None:
            args["project_id"] = ns.project
        if ns.cursor is not None:
            args["cursor"] = ns.cursor
        return args
    if command == "sessions":
        args = {
            "project_id": ns.project,
            "page_size": ns.page_size if ns.page_size is not None else DEFAULT_PAGE_SIZE,
        }
        if ns.cursor is not None:
            args["cursor"] = ns.cursor
        return args
    if command == "start":
        args = {"project_id": ns.project, "prompt": prompt}
        if ns.environment is not None:
            args["environment_id"] = ns.environment
        if ns.title is not None:
            args["title"] = ns.title
        if ns.model is not None:
            args["model"] = ns.model
        return args
    if command == "send":
        args = {"conversation_id": ns.session, "prompt": prompt}
        if ns.expect_project is not None:
            args["expected_project_id"] = ns.expect_project
        if "expect_environment" in used:
            args["expected_environment_id"] = ns.expect_environment
        if ns.model is not None:
            args["model"] = ns.model
        return args
    if command == "status":
        if ns.task_id is not None:
            return {
                "task_id": ns.task_id,
                "offset": ns.offset if ns.offset is not None else DEFAULT_OFFSET,
                "limit": ns.limit if ns.limit is not None else DEFAULT_LIMIT,
            }
        return {"conversation_id": ns.session}
    if command == "wait":
        return {
            "task_id": ns.task_id,
            "timeout_seconds": ns.timeout if ns.timeout is not None else DEFAULT_TIMEOUT,
        }
    raise UsageError("未知子命令")


def _preallocated_stderr(task_id: str) -> None:
    try:
        sys.stderr.write(f"task_id={task_id} delivery=unknown\n")
        sys.stderr.flush()
    except Exception:
        pass


def _response_timeout(op: str, args: dict) -> float:
    if op == "wait":
        timeout = args.get("timeout_seconds", DEFAULT_TIMEOUT)
        if type(timeout) is int and timeout >= 0:
            return max(RESPONSE_TIMEOUT, float(timeout) + WAIT_RESPONSE_MARGIN)
    return RESPONSE_TIMEOUT


def _validate_request(sock, op: str, args: dict) -> dict:
    sock.settimeout(FIRST_FRAME_TIMEOUT)
    handshake = recv_frame(sock, CONTROL_LIMIT)
    if set(handshake) != {"version", "instance_id"}:
        raise IpcError("protocol_mismatch", "握手格式无效。")
    if type(handshake["version"]) is not int or handshake["version"] != PROTOCOL_VERSION:
        raise IpcError("protocol_mismatch", "协议版本不匹配，请同时更新 CLI 与插件。")
    instance_id = handshake["instance_id"]
    if not isinstance(instance_id, str) or not REQUEST_RE.fullmatch(instance_id):
        raise IpcError("protocol_mismatch", "实例标识无效。")
    request_id = secrets.token_hex(16)
    task_id = f"{instance_id}.{request_id}" if op in DISPATCH_OPS else None
    extra = {"task_id": task_id, "delivery": "unknown"} if task_id else None
    request = {
        "version": PROTOCOL_VERSION,
        "instance_id": instance_id,
        "request_id": request_id,
        "op": op,
        "args": args,
    }
    try:
        send_frame(sock, request, CONTROL_LIMIT)
    except KeyboardInterrupt:
        if task_id is not None:
            _preallocated_stderr(task_id)
        raise
    except IpcError as exc:
        if extra is not None and exc.code != "resource_limit":
            raise IpcError(exc.code, exc.message, extra=extra) from None
        raise
    try:
        sock.settimeout(_response_timeout(op, args))
        return _validate_response(recv_frame(sock, CONTROL_LIMIT))
    except KeyboardInterrupt:
        if task_id is not None:
            _preallocated_stderr(task_id)
        raise
    except IpcError as exc:
        if extra is not None:
            raise IpcError(exc.code, exc.message, extra=extra) from None
        raise


def _call(op: str, args: dict) -> dict:
    paths = runtime_paths()
    with connect(paths.control, CONNECT_TIMEOUT) as sock:
        return _validate_request(sock, op, args)


def _validate_response(response: dict) -> dict:
    if not isinstance(response, dict):
        raise IpcError("protocol_mismatch", "响应格式无效。")
    if set(response) not in ({"version", "ok", "data"}, {"version", "ok", "error"}):
        raise IpcError("protocol_mismatch", "响应格式无效。")
    if type(response["version"]) is not int or response["version"] != PROTOCOL_VERSION:
        raise IpcError("protocol_mismatch", "协议版本不匹配，请同时更新 CLI 与插件。")
    if type(response["ok"]) is not bool:
        raise IpcError("protocol_mismatch", "响应格式无效。")
    if response["ok"]:
        if set(response) != {"version", "ok", "data"} or not isinstance(response["data"], dict):
            raise IpcError("protocol_mismatch", "响应格式无效。")
        return response
    error = response.get("error")
    if set(response) != {"version", "ok", "error"} or not isinstance(error, dict):
        raise IpcError("protocol_mismatch", "响应格式无效。")
    if (not isinstance(error.get("code"), str) or not error["code"]
            or not isinstance(error.get("message"), str)):
        raise IpcError("protocol_mismatch", "响应格式无效。")
    return response


def _safe_text(value) -> str:
    return privacy.safe_human_text(value)


def _write_stdout(data: bytes) -> None:
    buffer = getattr(sys.stdout, "buffer", None)
    try:
        if buffer is not None:
            buffer.write(data)
            buffer.flush()
        else:
            sys.stdout.write(data.decode("utf-8"))
            sys.stdout.flush()
    except BrokenPipeError:
        pass


def _emit_json(obj: dict) -> None:
    try:
        raw = json.dumps(obj, ensure_ascii=False, allow_nan=False,
                         separators=(",", ":")).encode("utf-8") + b"\n"
    except (TypeError, ValueError, RecursionError):
        raw = (b'{"version":1,"ok":false,"error":{"code":"protocol_mismatch",'
               b'"message":"\xe5\x93\x8d\xe5\xba\x94\xe6\x97\xa0\xe6\xb3\x95\xe7\xbc\x96\xe7\xa0\x81\xe3\x80\x82"}}\n')
    _write_stdout(raw)


def _fail(json_mode: bool, code: str, message: str, exit_code: int,
          extra: dict | None = None) -> int:
    error = {"code": code, "message": _safe_text(message)}
    if extra:
        error.update(extra)
    if json_mode:
        _emit_json({"version": 1, "ok": False, "error": error})
    else:
        try:
            sys.stderr.write(f"{code}: {_safe_text(message)}\n")
            if extra:
                for key, value in extra.items():
                    sys.stderr.write(f"{_safe_text(key)}: {_safe_text(value)}\n")
            sys.stderr.flush()
        except Exception:
            pass
    return exit_code


def _render_success(ns, data: dict) -> None:
    if ns.command == "status" and ns.task_id is None:
        run_state = data.get("run_state")
        active = data.get("active_task_id")
        environment = data.get("environment_id")
        lines = [
            f"conversation_id: {_safe_text(data.get('conversation_id'))}",
            f"project_id: {_safe_text(data.get('project_id'))}",
            f"environment_id: {'default' if environment is None else _safe_text(environment)}",
            f"run_state: {'unknown' if run_state is None else _safe_text(run_state)}",
            f"activity: {_safe_text(data.get('activity'))}",
            f"active_task_id: {'none' if active is None else _safe_text(active)}",
        ]
        warnings = data.get("warnings")
        if warnings:
            lines.append("warnings: " + ", ".join(_safe_text(item) for item in warnings))
        _write_stdout(("\n".join(lines) + "\n").encode("utf-8"))
        return
    if ns.command in ("projects", "sessions"):
        lines: list[str] = []
        for item in data.get("items", []):
            if not isinstance(item, dict):
                continue
            if ns.command == "projects":
                envs = item.get("environments", [])
                shown = []
                for env in envs if isinstance(envs, list) else []:
                    if not isinstance(env, dict):
                        continue
                    env_id = env.get("environment_id")
                    env_name = env.get("name", "")
                    shown.append(("default" if env_id is None else _safe_text(env_id))
                                 + (f" ({_safe_text(env_name)})" if env_name else ""))
                lines.append(
                    f"project: {_safe_text(item.get('project_id'))} name={_safe_text(item.get('name', ''))} "
                    f"environments={', '.join(shown)}")
            else:
                env_id = item.get("environment_id")
                run_state = item.get("run_state")
                lines.append(
                    f"session: {_safe_text(item.get('conversation_id'))} "
                    f"project={_safe_text(item.get('project_id'))} "
                    f"env={'default' if env_id is None else _safe_text(env_id)} "
                    f"state={'unknown' if run_state is None else _safe_text(run_state)} "
                    f"title={_safe_text(item.get('title', ''))}")
        lines.append(f"coverage: {_safe_text(data.get('coverage'))}")
        reason = data.get("reason")
        if reason:
            lines.append(f"reason: {_safe_text(reason)}")
        cursor = data.get("next_cursor")
        if cursor:
            lines.append(f"next_cursor: {_safe_text(cursor)}")
        _write_stdout(("\n".join(lines) + "\n").encode("utf-8"))
        return
    lines = []
    for key, value in data.items():
        if isinstance(value, (dict, list)):
            shown = json.dumps(value, ensure_ascii=False, allow_nan=False)
        else:
            shown = value
        lines.append(f"{_safe_text(key)}: {_safe_text(shown)}")
    _write_stdout(("\n".join(lines) + "\n").encode("utf-8"))


def main(argv: list[str] | None = None) -> int:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    json_mode, rest, duplicate = _extract_json(raw_argv)
    if duplicate is not None:
        return _fail(True, "invalid_argument", duplicate, 2)
    try:
        ns = build_parser().parse_args(rest)
    except UsageError as exc:
        return _fail(json_mode, "invalid_argument", str(exc), 2)
    except SystemExit as exc:
        code = exc.code
        if code is None:
            return 0
        return code if isinstance(code, int) else 2
    except KeyboardInterrupt:
        return 130
    try:
        used = getattr(ns, "_used_options", set())
        if ns.command == "status":
            has_task = ns.task_id is not None
            has_session = "session" in used
            if has_task == has_session:
                raise UsageError("status 需要 TASK_ID 或 --session 二选一")
            if has_session and ("offset" in used or "limit" in used):
                raise UsageError("--offset/--limit 仅用于任务 ID")
        prompt = _read_prompt() if ns.command in ("start", "send") else None
        if ns.command == "send" and prompt is not None and prompt.startswith("-"):
            raise UsageError("正文不能以连字符开头")
        args = _build_args(ns, prompt)
        response = _call(ns.command, args)
    except UsageError as exc:
        return _fail(json_mode, "invalid_argument", str(exc), 2)
    except IpcError as exc:
        code = exc.code
        exit_code = 4 if code in TRANSPORT_CODES else 3
        return _fail(json_mode, code, exc.message, exit_code, exc.extra)
    except KeyboardInterrupt:
        return 130
    if response["ok"]:
        if json_mode:
            _emit_json(response)
        else:
            _render_success(ns, response["data"])
        return 0
    error = response["error"]
    code = error["code"]
    exit_code = 4 if code in TRANSPORT_CODES else 3
    if json_mode:
        _emit_json({"version": 1, "ok": False, "error": error})
    else:
        try:
            sys.stderr.write(f"{code}: {_safe_text(error.get('message', ''))}\n")
            sys.stderr.flush()
        except Exception:
            pass
    return exit_code
