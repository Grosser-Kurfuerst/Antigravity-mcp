"""Sidecar 内的只读 ConversationService 适配器和能力检查。"""

from __future__ import annotations

import asyncio
import http.client
import json
import os
import re
import stat
from dataclasses import dataclass
from pathlib import Path

from ipc import IpcError, parse_json_object

MAX_RESPONSE_BYTES = 4 * 1024 * 1024
MAX_CONFIG_BYTES = 1024 * 1024
READ_TIMEOUT = 10.0
METHODS = frozenset({"GetConversation"})
SERVICE_PREFIX = "/product.v1.ConversationService/"
ID_RE = re.compile(r"[A-Za-z0-9_-]{1,128}")
ADDRESS_RE = re.compile(r"(127\.0\.0\.1|localhost|\[::1\]):([1-9][0-9]{0,4})")
UPSTREAM_MESSAGE = "上游服务不可用，请检查 App 和插件状态。"


class ConversationError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class Conversation:
    conversation_id: str
    project_id: str
    environment_id: str | None
    run_state: str | None
    warnings: tuple[str, ...] = ()

    @property
    def activity(self) -> str:
        if self.run_state in ("RUN_STATE_RUNNING", "RUN_STATE_CANCELLING"):
            return "busy"
        return "unknown"

    def status_data(self) -> dict:
        data = {
            "conversation_id": self.conversation_id,
            "project_id": self.project_id,
            "environment_id": self.environment_id,
            "run_state": self.run_state,
            "activity": self.activity,
            "active_task_id": None,
        }
        if self.warnings:
            data["warnings"] = list(self.warnings)
        return data


def parse_address(address: str, token: str) -> tuple[str, int, str]:
    if (not isinstance(address, str) or not isinstance(token, str) or not token
            or any(ord(ch) < 0x20 or ord(ch) == 0x7f for ch in token)):
        raise ConversationError("upstream_unavailable", UPSTREAM_MESSAGE)
    match = ADDRESS_RE.fullmatch(address)
    if not match:
        raise ConversationError("upstream_unavailable", UPSTREAM_MESSAGE)
    port = int(match.group(2))
    if not 1 <= port <= 65535:
        raise ConversationError("upstream_unavailable", UPSTREAM_MESSAGE)
    raw_host = match.group(1)
    host = {"127.0.0.1": "127.0.0.1", "localhost": "127.0.0.1", "[::1]": "::1"}[raw_host]
    return host, port, token


def endpoint_from_env(env=None) -> tuple[str, int, str]:
    source = os.environ if env is None else env
    address = source.get("ANTIGRAVITY_LS_ADDRESS")
    token = source.get("ANTIGRAVITY_CSRF_TOKEN")
    return parse_address(address, token)


def post(method: str, body: dict) -> dict:
    if method not in METHODS:
        raise ConversationError("invalid_request", "不支持的上游方法。")
    if not isinstance(body, dict):
        raise ConversationError("invalid_request", "无效的上游请求。")
    host, port, token = endpoint_from_env()
    try:
        payload = json.dumps(body, ensure_ascii=False, allow_nan=False,
                             separators=(",", ":")).encode("utf-8")
    except (TypeError, ValueError, RecursionError):
        raise ConversationError("invalid_request", "无效的上游请求。") from None
    connection = http.client.HTTPConnection(host, port, timeout=READ_TIMEOUT)
    try:
        connection.request(
            "POST", SERVICE_PREFIX + method, body=payload,
            headers={
                "Content-Type": "application/json",
                "Connect-Protocol-Version": "1",
                "x-antigravity-csrf-token": token,
            },
        )
        response = connection.getresponse()
        if response.status != 200:
            raise ConversationError("upstream_unavailable", UPSTREAM_MESSAGE)
        raw = response.read(MAX_RESPONSE_BYTES + 1)
        if len(raw) > MAX_RESPONSE_BYTES:
            raise ConversationError("upstream_unavailable", UPSTREAM_MESSAGE)
    except ConversationError:
        raise
    except Exception:
        raise ConversationError("upstream_unavailable", UPSTREAM_MESSAGE) from None
    finally:
        try:
            connection.close()
        except Exception:
            pass
    try:
        return parse_json_object(raw)
    except IpcError:
        raise ConversationError("upstream_unavailable", UPSTREAM_MESSAGE) from None


def parse_conversation(cid: str, response: dict) -> Conversation:
    if not isinstance(response, dict):
        raise ConversationError("upstream_unavailable", UPSTREAM_MESSAGE)
    raw = response.get("conversation", response)
    if not isinstance(raw, dict):
        raise ConversationError("upstream_unavailable", UPSTREAM_MESSAGE)
    if raw.get("id") != cid:
        raise ConversationError("target_unavailable", "目标会话不存在或不可用。")
    metadata = raw.get("metadata")
    if not isinstance(metadata, dict):
        raise ConversationError("target_unverified", "无法核实目标会话。")
    project_id = metadata.get("projectId")
    if not isinstance(project_id, str) or not ID_RE.fullmatch(project_id):
        raise ConversationError("target_unverified", "无法核实目标会话。")
    parent = metadata.get("parentConversationId", "")
    if not isinstance(parent, str):
        raise ConversationError("target_unverified", "无法核实目标会话。")
    if parent != "":
        raise ConversationError("target_unavailable", "目标会话不存在或不可用。")
    root = metadata.get("rootConversationId", "")
    if not isinstance(root, str):
        raise ConversationError("target_unverified", "无法核实目标会话。")
    if root and root != cid:
        raise ConversationError("target_unavailable", "目标会话不存在或不可用。")
    environment_id: str | None = None
    if "environmentId" in metadata:
        raw_environment = metadata["environmentId"]
        if not isinstance(raw_environment, str):
            raise ConversationError("target_unverified", "无法核实目标会话。")
        if raw_environment:
            if not ID_RE.fullmatch(raw_environment):
                raise ConversationError("target_unverified", "无法核实目标会话。")
            environment_id = raw_environment
    annotations = raw.get("annotations", {})
    if not isinstance(annotations, dict):
        raise ConversationError("target_unverified", "无法核实目标会话。")
    if "archived" in annotations:
        archived = annotations["archived"]
        if not isinstance(archived, bool):
            raise ConversationError("target_unverified", "无法核实目标会话。")
        if archived:
            raise ConversationError("target_unavailable", "目标会话不存在或不可用。")
    run_state: str | None = None
    state = raw.get("state")
    if isinstance(state, dict):
        value = state.get("runState")
        if isinstance(value, str) and value:
            run_state = value
    return Conversation(cid, project_id, environment_id, run_state)


def _owner_ok(info: os.stat_result) -> bool:
    return info.st_uid == os.getuid()


def _open_relative(path: Path, root: Path, *, directory: bool) -> int | None:
    try:
        relative = path.relative_to(root)
    except ValueError:
        return None
    if not relative.parts or any(part in ("", ".", "..") for part in relative.parts):
        return None
    try:
        root_info = root.lstat()
    except OSError:
        return None
    if not stat.S_ISDIR(root_info.st_mode) or not _owner_ok(root_info):
        return None
    current = root
    for part in relative.parts[:-1]:
        current = current / part
        try:
            info = current.lstat()
        except OSError:
            return None
        if not stat.S_ISDIR(info.st_mode) or not _owner_ok(info):
            return None
    final = current / relative.parts[-1]
    try:
        info = final.lstat()
    except OSError:
        return None
    if directory:
        if not stat.S_ISDIR(info.st_mode) or not _owner_ok(info):
            return None
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    else:
        if not stat.S_ISREG(info.st_mode) or not _owner_ok(info):
            return None
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    try:
        fd = os.open(final, flags)
    except OSError:
        return None
    try:
        opened = os.fstat(fd)
        if ((opened.st_dev, opened.st_ino) != (info.st_dev, info.st_ino)
                or not _owner_ok(opened)
                or (directory and not stat.S_ISDIR(opened.st_mode))
                or (not directory and not stat.S_ISREG(opened.st_mode))):
            os.close(fd)
            return None
    except Exception:
        os.close(fd)
        return None
    return fd


def _read_file(path: Path, root: Path, max_bytes: int | None = None) -> bytes | None:
    fd = _open_relative(path, root, directory=False)
    if fd is None:
        return None
    try:
        if max_bytes is None:
            os.read(fd, 1)
            return b""
        data = bytearray()
        while len(data) <= max_bytes:
            chunk = os.read(fd, min(65536, max_bytes + 1 - len(data)))
            if not chunk:
                break
            data.extend(chunk)
        if len(data) > max_bytes:
            return None
        return bytes(data)
    except OSError:
        return None
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def _project_config_readable(root: Path, project_id: str) -> bool:
    directory = root / ".gemini" / "config" / "projects"
    fd = _open_relative(directory, root, directory=True)
    if fd is None:
        return False
    try:
        names = sorted(os.listdir(fd))
    except OSError:
        return False
    finally:
        try:
            os.close(fd)
        except OSError:
            pass
    for name in names:
        if not name.endswith(".json") or Path(name).name != name:
            continue
        raw = _read_file(directory / name, root, MAX_CONFIG_BYTES)
        if raw is None:
            continue
        try:
            config = parse_json_object(raw)
        except IpcError:
            continue
        if config.get("id") == project_id:
            return True
    return False


def capability_warnings(project_id: str, cid: str) -> tuple[str, ...]:
    root = Path.home()
    warnings: list[str] = []
    if not _project_config_readable(root, project_id):
        warnings.append("project_config_unreadable")
    logs = root / ".gemini" / "antigravity" / "brain" / cid / ".system_generated" / "logs"
    if _read_file(logs / "transcript.jsonl", root) is None:
        warnings.append("transcript_unreadable")
    if _read_file(logs / "transcript_full.jsonl", root) is None:
        warnings.append("transcript_full_unreadable")
    return tuple(warnings)


async def get(cid: str, *, post_fn=None) -> Conversation:
    if not isinstance(cid, str) or not ID_RE.fullmatch(cid):
        raise ConversationError("target_unavailable", "目标会话不存在或不可用。")
    fn = post if post_fn is None else post_fn
    try:
        response = await asyncio.to_thread(fn, "GetConversation", {"conversationId": cid})
    except ConversationError:
        raise
    except Exception:
        raise ConversationError("upstream_unavailable", UPSTREAM_MESSAGE) from None
    conversation = parse_conversation(cid, response)
    warnings = await asyncio.to_thread(capability_warnings, conversation.project_id, cid)
    return Conversation(
        conversation.conversation_id,
        conversation.project_id,
        conversation.environment_id,
        conversation.run_state,
        warnings,
    )
