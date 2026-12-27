"""常驻 Sidecar：单实例本机控制通道与 Stop 通知接收。"""

from __future__ import annotations

import asyncio
import inspect
import re
import secrets
import signal
import sys
import time

import conversations
from conversations import Conversation, ConversationError
from hook import Stop
from ipc import (
    CONTROL_LIMIT,
    STOP_LIMIT,
    IpcError,
    check_peer,
    listeners,
    read_frame,
    write_frame,
)
from observer import StopInbox

PROTOCOL_VERSION = 1
MAX_PROMPT_BYTES = 64 * 1024
MAX_TITLE_BYTES = 512
MAX_CURSOR_BYTES = 1024
MAX_INT = 2**31 - 1
ID_RE = re.compile(r"[A-Za-z0-9_-]{1,128}")
TASK_RE = re.compile(r"[a-f0-9]{32}\.[a-f0-9]{32}")
REQUEST_RE = re.compile(r"[a-f0-9]{32}")
MODEL_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")

MESSAGES = {
    "invalid_request": "请求格式或参数无效。",
    "not_implemented": "当前阶段尚未实现该操作。",
    "protocol_mismatch": "协议版本或实例不匹配。",
    "target_unavailable": "目标会话不存在或不可用。",
    "target_unverified": "无法核实目标会话。",
    "upstream_unavailable": conversations.UPSTREAM_MESSAGE,
}


class SidecarError(Exception):
    def __init__(self, code: str, message: str | None = None):
        text = message or MESSAGES.get(code, "请求失败。")
        super().__init__(text)
        self.code = code
        self.message = text


def _log(text: str) -> None:
    try:
        sys.stderr.write(f"agy-bridge sidecar {text}\n")
        sys.stderr.flush()
    except Exception:
        pass


def _error(code: str, message: str | None = None) -> SidecarError:
    return SidecarError(code, message)


def _valid_id(value) -> bool:
    return isinstance(value, str) and ID_RE.fullmatch(value) is not None


def _valid_task(value) -> bool:
    return isinstance(value, str) and TASK_RE.fullmatch(value) is not None


def _valid_int(value, low: int, high: int) -> bool:
    return type(value) is int and low <= value <= high


def _validate_prompt(value) -> None:
    if not isinstance(value, str) or "\x00" in value or not value.strip():
        raise _error("invalid_request")
    try:
        raw = value.encode("utf-8")
    except UnicodeEncodeError:
        raise _error("invalid_request") from None
    if len(raw) > MAX_PROMPT_BYTES:
        raise _error("invalid_request")


def _validate_title(value) -> None:
    if (not isinstance(value, str) or not value.strip()
            or any(ch in value for ch in ("\n", "\r", "\x00"))):
        raise _error("invalid_request")
    try:
        raw = value.encode("utf-8")
    except UnicodeEncodeError:
        raise _error("invalid_request") from None
    if len(raw) > MAX_TITLE_BYTES:
        raise _error("invalid_request")


def _validate_cursor(value) -> None:
    if (not isinstance(value, str) or not value or "\x00" in value
            or "\n" in value or "\r" in value):
        raise _error("invalid_request")
    if len(value.encode("utf-8", "surrogatepass")) > MAX_CURSOR_BYTES:
        raise _error("invalid_request")


def _validate_args(op, args) -> None:
    if not isinstance(op, str) or not isinstance(args, dict):
        raise _error("invalid_request")
    if op == "projects":
        if not set(args) <= {"project_id", "page_size", "cursor"}:
            raise _error("invalid_request")
        if "project_id" in args and not _valid_id(args["project_id"]):
            raise _error("invalid_request")
        if "page_size" in args and not _valid_int(args["page_size"], 1, 100):
            raise _error("invalid_request")
        if "cursor" in args:
            _validate_cursor(args["cursor"])
    elif op == "sessions":
        if "project_id" not in args or not set(args) <= {"project_id", "page_size", "cursor"}:
            raise _error("invalid_request")
        if not _valid_id(args["project_id"]):
            raise _error("invalid_request")
        if "page_size" in args and not _valid_int(args["page_size"], 1, 100):
            raise _error("invalid_request")
        if "cursor" in args:
            _validate_cursor(args["cursor"])
    elif op == "start":
        allowed = {"project_id", "prompt", "environment_id", "title", "model"}
        if "project_id" not in args or "prompt" not in args or not set(args) <= allowed:
            raise _error("invalid_request")
        if not _valid_id(args["project_id"]):
            raise _error("invalid_request")
        _validate_prompt(args["prompt"])
        if "environment_id" in args and not _valid_id(args["environment_id"]):
            raise _error("invalid_request")
        if "title" in args:
            _validate_title(args["title"])
        if "model" in args and not (isinstance(args["model"], str)
                                    and MODEL_RE.fullmatch(args["model"])):
            raise _error("invalid_request")
    elif op == "send":
        allowed = {"conversation_id", "prompt", "expected_project_id",
                   "expected_environment_id", "model"}
        if ("conversation_id" not in args or "prompt" not in args
                or not set(args) <= allowed):
            raise _error("invalid_request")
        if not _valid_id(args["conversation_id"]):
            raise _error("invalid_request")
        _validate_prompt(args["prompt"])
        if "expected_project_id" in args and not _valid_id(args["expected_project_id"]):
            raise _error("invalid_request")
        if "expected_environment_id" in args:
            value = args["expected_environment_id"]
            if value is not None and not _valid_id(value):
                raise _error("invalid_request")
        if "model" in args and not (isinstance(args["model"], str)
                                    and MODEL_RE.fullmatch(args["model"])):
            raise _error("invalid_request")
    elif op == "status":
        allowed = {"task_id", "conversation_id", "offset", "limit"}
        if not set(args) <= allowed:
            raise _error("invalid_request")
        has_conversation = "conversation_id" in args
        has_task = "task_id" in args
        if has_conversation == has_task:
            raise _error("invalid_request")
        if has_conversation:
            if set(args) != {"conversation_id"} or not _valid_id(args["conversation_id"]):
                raise _error("invalid_request")
        else:
            if not _valid_task(args["task_id"]):
                raise _error("invalid_request")
            if "offset" in args and not _valid_int(args["offset"], 0, MAX_INT):
                raise _error("invalid_request")
            if "limit" in args and not _valid_int(args["limit"], 1, 16384):
                raise _error("invalid_request")
    elif op == "wait":
        if "task_id" not in args or not set(args) <= {"task_id", "timeout_seconds"}:
            raise _error("invalid_request")
        if not _valid_task(args["task_id"]):
            raise _error("invalid_request")
        if "timeout_seconds" in args and not _valid_int(args["timeout_seconds"], 0, MAX_INT):
            raise _error("invalid_request")
    else:
        raise _error("invalid_request")


class Sidecar:
    def __init__(self, *, instance_id: str | None = None, get_conversation=None):
        self.instance_id = instance_id or secrets.token_hex(16)
        self.inboxes: dict[str, StopInbox] = {}
        self._get_conversation = get_conversation

    def register_inbox(self, inbox: StopInbox) -> None:
        if not isinstance(inbox, StopInbox):
            raise TypeError("inbox must be a StopInbox")
        if inbox.cid in self.inboxes:
            raise ValueError("inbox already registered")
        self.inboxes[inbox.cid] = inbox

    def unregister_inbox(self, cid: str, inbox: StopInbox | None = None) -> None:
        current = self.inboxes.get(cid)
        if current is not None and (inbox is None or current is inbox):
            self.inboxes.pop(cid, None)

    def receive_stop(self, stop: Stop) -> bool:
        if not isinstance(stop, Stop):
            return False
        if stop.started_ns > time.monotonic_ns():
            return False
        inbox = self.inboxes.get(stop.conversation)
        if inbox is None:
            return False
        return inbox.receive(stop)

    async def dispatch(self, op: str, args: dict, request_id: str) -> dict:
        _validate_args(op, args)
        if op == "status" and "conversation_id" in args:
            getter = self._get_conversation or conversations.get
            try:
                conversation: Conversation = await getter(args["conversation_id"])
            except ConversationError as exc:
                raise SidecarError(exc.code, exc.message) from None
            return conversation.status_data()
        raise _error("not_implemented")

    async def handle_control(self, reader: asyncio.StreamReader,
                             writer: asyncio.StreamWriter) -> None:
        try:
            try:
                async with asyncio.timeout(2):
                    await write_frame(writer, {
                        "version": PROTOCOL_VERSION,
                        "instance_id": self.instance_id,
                    }, CONTROL_LIMIT)
            except (IpcError, OSError, TimeoutError):
                return
            try:
                async with asyncio.timeout(2):
                    request = await read_frame(reader, CONTROL_LIMIT)
            except (IpcError, OSError, TimeoutError):
                return
            response = await self._respond(request)
            try:
                await write_frame(writer, response, CONTROL_LIMIT)
            except (IpcError, OSError, TimeoutError):
                pass
        finally:
            await _close_writer(writer)

    async def _respond(self, request: dict) -> dict:
        def error(code: str, message: str | None = None) -> dict:
            return {
                "version": PROTOCOL_VERSION,
                "ok": False,
                "error": {"code": code, "message": message or MESSAGES.get(code, "请求失败。")},
            }

        if not isinstance(request, dict):
            return error("invalid_request")
        if set(request) != {"version", "instance_id", "request_id", "op", "args"}:
            return error("invalid_request")
        if type(request["version"]) is not int or request["version"] != PROTOCOL_VERSION:
            return error("protocol_mismatch")
        if not isinstance(request["instance_id"], str) or request["instance_id"] != self.instance_id:
            return error("protocol_mismatch")
        request_id = request["request_id"]
        if not isinstance(request_id, str) or not REQUEST_RE.fullmatch(request_id):
            return error("invalid_request")
        op = request["op"]
        args = request["args"]
        try:
            data = await self.dispatch(op, args, request_id)
        except SidecarError as exc:
            return error(exc.code, exc.message)
        except Exception:
            _log("error code=internal_error")
            return error("upstream_unavailable")
        return {"version": PROTOCOL_VERSION, "ok": True, "data": data}

    async def handle_stop(self, reader: asyncio.StreamReader,
                          writer: asyncio.StreamWriter) -> None:
        try:
            try:
                async with asyncio.timeout(2):
                    frame = await read_frame(reader, STOP_LIMIT)
            except (IpcError, OSError, TimeoutError):
                return
            if set(frame) != {"conversation", "root", "fully_idle",
                              "reason", "started_ns", "event_id"}:
                return
            try:
                stop = Stop(**frame)
            except (TypeError, ValueError):
                return
            self.receive_stop(stop)
        finally:
            await _close_writer(writer)

    async def _peer_ok(self, writer: asyncio.StreamWriter) -> bool:
        try:
            sock = writer.get_extra_info("socket")
            if sock is None:
                raise IpcError("permission_denied")
            check_peer(sock)
        except IpcError as exc:
            _log(f"error code={exc.code}")
            return False
        return True


async def _close_writer(writer: asyncio.StreamWriter) -> None:
    try:
        writer.close()
        await writer.wait_closed()
    except Exception:
        pass


async def _run() -> None:
    app = Sidecar()
    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()
    installed_signals = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
            installed_signals.append(sig)
        except (NotImplementedError, RuntimeError):
            pass
    tasks: set[asyncio.Task] = set()

    def tracked(handler):
        def callback(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            task = loop.create_task(handler(reader, writer))
            tasks.add(task)
            task.add_done_callback(tasks.discard)
        return callback

    async def control_connection(reader, writer):
        if not await app._peer_ok(writer):
            await _close_writer(writer)
            return
        await app.handle_control(reader, writer)

    async def stop_connection(reader, writer):
        if not await app._peer_ok(writer):
            await _close_writer(writer)
            return
        await app.handle_stop(reader, writer)

    try:
        with listeners() as (stop_sock, control_sock):
            options = {}
            if "cleanup_socket" in inspect.signature(loop.create_unix_server).parameters:
                options["cleanup_socket"] = False
            control_server = await asyncio.start_unix_server(
                tracked(control_connection), sock=control_sock, **options)
            try:
                stop_server = await asyncio.start_unix_server(
                    tracked(stop_connection), sock=stop_sock, **options)
            except BaseException:
                control_server.close()
                await control_server.wait_closed()
                raise
            try:
                conversations.endpoint_from_env()
                upstream = "available"
            except ConversationError:
                upstream = "unavailable"
            _log(f"ready version={PROTOCOL_VERSION} capabilities=control,stop upstream={upstream}")
            await stop_event.wait()
            control_server.close()
            stop_server.close()
            pending = list(tasks)
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            await control_server.wait_closed()
            await stop_server.wait_closed()
            _log("stopped")
    finally:
        for sig in installed_signals:
            try:
                loop.remove_signal_handler(sig)
            except Exception:
                pass


def main() -> int:
    try:
        asyncio.run(_run())
    except IpcError as exc:
        _log(f"error code={exc.code}")
        return 1
    except KeyboardInterrupt:
        return 0
    except Exception:
        _log("error code=internal_error")
        return 1
    return 0
