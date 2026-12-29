"""Sidecar 内的 ConversationService 适配器、能力检查与受限写入。"""

from __future__ import annotations

import asyncio
import http.client
import json
import os
import re
from dataclasses import dataclass
from pathlib import Path

import limits
import privacy
from ipc import IpcError, parse_json_object
from storage import files

MAX_RESPONSE_BYTES = limits.MAX_HTTP_RESPONSE_BYTES
MAX_CONFIG_BYTES = limits.MAX_CONFIG_BYTES
READ_TIMEOUT = 10.0
READ_METHODS = frozenset({"GetConversation", "ListConversations"})
WRITE_METHODS = frozenset({"CreateConversation"})
METHODS = READ_METHODS | WRITE_METHODS
SERVICE_PREFIX = "/product.v1.ConversationService/"
ID_RE = re.compile(r"[A-Za-z0-9_-]{1,128}")
ADDRESS_RE = re.compile(r"(127\.0\.0\.1|localhost|\[::1\]):([1-9][0-9]{0,4})")
UPSTREAM_MESSAGE = "上游服务不可用，请检查 App 和插件状态；如凭据过期，请在 App 中重新启用插件（重启会丢失进程内任务）。"
MAX_TITLE_CHARS = limits.MAX_TITLE_CHARS

# 保留私有函数名，兼容既有调用与测试注入。
_owner_ok = files.owner_ok
_open_relative = files.open_relative
_read_file = files.read_file


class ConversationError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class WriteReceipt:
    kind: str
    conversation_id: str | None = None
    reason: str | None = None
    target_verified: bool = False
    conversation: "Conversation | None" = None


@dataclass(frozen=True)
class ConversationPage:
    items: list[dict]
    next_token: str | None = None
    partial_reason: str | None = None


@dataclass(frozen=True)
class Conversation:
    conversation_id: str
    project_id: str
    environment_id: str | None
    run_state: str | None
    warnings: tuple[str, ...] = ()
    title: str = ""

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


def _encode_body(body: dict) -> bytes:
    if not isinstance(body, dict):
        raise ConversationError("invalid_request", "无效的上游请求。")
    try:
        return json.dumps(body, ensure_ascii=False, allow_nan=False,
                          separators=(",", ":")).encode("utf-8")
    except (TypeError, ValueError, RecursionError):
        raise ConversationError("invalid_request", "无效的上游请求。") from None


def post(method: str, body: dict) -> dict:
    if method not in METHODS:
        raise ConversationError("invalid_request", "不支持的上游方法。")
    host, port, token = endpoint_from_env()
    payload = _encode_body(body)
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


def _post_write(method: str, body: dict) -> dict:
    """执行一次写入。连接建立前失败返回未发送；建立后任何结果不明都视为已尝试。"""
    if method not in WRITE_METHODS:
        raise ConversationError("invalid_request", "不支持的上游方法。")
    try:
        host, port, token = endpoint_from_env()
    except ConversationError:
        raise WriteAttemptError("not_sent", "upstream_unavailable") from None
    try:
        payload = _encode_body(body)
    except ConversationError:
        raise WriteAttemptError("not_sent", "invalid_request") from None
    connection = http.client.HTTPConnection(host, port, timeout=READ_TIMEOUT)
    try:
        try:
            connection.connect()
        except Exception:
            raise WriteAttemptError("not_sent", "upstream_unavailable") from None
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
        except Exception:
            raise WriteAttemptError("unknown", "transport_error") from None
        if response.status != 200:
            raise WriteAttemptError("unknown", "http_error")
        try:
            raw = response.read(MAX_RESPONSE_BYTES + 1)
        except Exception:
            raise WriteAttemptError("unknown", "transport_error") from None
        if len(raw) > MAX_RESPONSE_BYTES:
            raise WriteAttemptError("unknown", "output_limit")
    finally:
        try:
            connection.close()
        except Exception:
            pass
    try:
        return parse_json_object(raw)
    except IpcError:
        raise WriteAttemptError("unknown", "invalid_response") from None


class WriteAttemptError(Exception):
    def __init__(self, kind: str, reason: str):
        super().__init__(reason)
        self.kind = kind
        self.reason = reason


def shorten_title(value: str) -> str:
    if privacy.contains_secret(value):
        return ""
    text = " ".join(value.strip().splitlines()).strip()
    if privacy.contains_secret(text):
        return ""
    if len(text) > MAX_TITLE_CHARS:
        return text[:MAX_TITLE_CHARS] + "…"
    return text


def _extract_title(raw: dict) -> str:
    annotations = raw.get("annotations")
    if isinstance(annotations, dict):
        title = annotations.get("title")
        if isinstance(title, str) and title.strip():
            return shorten_title(title)
    state = raw.get("state")
    if isinstance(state, dict):
        summary = state.get("summary")
        if isinstance(summary, str) and summary.strip():
            return shorten_title(summary)
    return ""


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
        if isinstance(value, str) and value and not privacy.contains_secret(value):
            run_state = value
    return Conversation(cid, project_id, environment_id, run_state, title=_extract_title(raw))


def _project_config_readable(root: Path, project_id: str) -> bool:
    directory = root / ".gemini" / "config" / "projects"
    names = files.list_dir(directory, root)
    if names is None:
        return False
    for name in names:
        if not name.endswith(".json") or Path(name).name != name:
            continue
        raw = files.read_file(directory / name, root, MAX_CONFIG_BYTES)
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
    if not files.accessible(logs / "transcript.jsonl", root):
        warnings.append("transcript_unreadable")
    if not files.accessible(logs / "transcript_full.jsonl", root):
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
        conversation.title,
    )


async def list_sessions(project_id: str, page_size: int = 20, page_token: str | None = None,
                        *, post_fn=None, get_fn=None) -> ConversationPage:
    body = {
        "projectId": project_id,
        "parentConversationId": "",
        "includeArchived": False,
        "pageSize": page_size,
    }
    if page_token is not None:
        body["pageToken"] = page_token
    fn = post if post_fn is None else post_fn
    try:
        response = await asyncio.to_thread(fn, "ListConversations", body)
    except ConversationError:
        raise
    except Exception:
        raise ConversationError("upstream_unavailable", UPSTREAM_MESSAGE) from None
    if not isinstance(response, dict):
        raise ConversationError("upstream_unavailable", UPSTREAM_MESSAGE)
    raw_items = response.get("conversations", [])
    if not isinstance(raw_items, list):
        raise ConversationError("upstream_unavailable", UPSTREAM_MESSAGE)
    raw_token = response.get("nextPageToken")
    if raw_token is not None and not isinstance(raw_token, str):
        raise ConversationError("upstream_unavailable", UPSTREAM_MESSAGE)
    next_token = raw_token if raw_token else None
    getter = conversations_get if get_fn is None else get_fn
    items: list[dict] = []
    partial = False
    for raw in raw_items:
        if not isinstance(raw, dict):
            partial = True
            continue
        cid = raw.get("id")
        if not isinstance(cid, str) or not ID_RE.fullmatch(cid):
            partial = True
            continue
        metadata = raw.get("metadata")
        need_get = False
        project: str | None = None
        env: str | None = None
        if not isinstance(metadata, dict):
            need_get = True
        else:
            project = metadata.get("projectId")
            parent = metadata.get("parentConversationId", "")
            root = metadata.get("rootConversationId", "")
            if (not isinstance(project, str) or not ID_RE.fullmatch(project)
                    or not isinstance(parent, str) or not isinstance(root, str)):
                need_get = True
            elif parent != "" or (root and root != cid):
                # 可判别为子会话或其他非顶层会话，直接过滤。
                continue
            elif "environmentId" in metadata:
                raw_env = metadata["environmentId"]
                if not isinstance(raw_env, str):
                    need_get = True
                elif raw_env:
                    if not ID_RE.fullmatch(raw_env):
                        need_get = True
                    else:
                        env = raw_env
        annotations = raw.get("annotations", {})
        archived = None
        if isinstance(annotations, dict) and "archived" in annotations:
            if not isinstance(annotations["archived"], bool):
                need_get = True
            else:
                archived = annotations["archived"]
        elif not isinstance(annotations, dict):
            need_get = True
        if archived:
            continue
        state = raw.get("state")
        run_state: str | None = None
        if isinstance(state, dict):
            value = state.get("runState")
            if isinstance(value, str) and value and not privacy.contains_secret(value):
                run_state = value
        title = _extract_title(raw)
        if need_get:
            try:
                conv = await getter(cid)
            except ConversationError as exc:
                if exc.code == "upstream_unavailable":
                    raise
                partial = True
                continue
            if conv.project_id != project_id:
                continue
            items.append({
                "conversation_id": cid,
                "project_id": conv.project_id,
                "environment_id": conv.environment_id,
                "title": title or conv.title,
                "run_state": conv.run_state,
            })
            continue
        if project != project_id:
            continue
        items.append({
            "conversation_id": cid,
            "project_id": project,
            "environment_id": env,
            "title": title,
            "run_state": run_state,
        })
    return ConversationPage(items, next_token, "item_unverified" if partial else None)


conversations_get = get


async def create_conversation(project_id: str, prompt: str, *, environment_id: str | None = None,
                              title: str | None = None, model: str | None = None,
                              post_fn=None) -> WriteReceipt:
    body: dict = {
        "projectId": project_id,
        "prompt": [{"text": prompt}],
    }
    if environment_id is not None:
        body["environmentId"] = environment_id
    if title is not None:
        body["title"] = title
    if model is not None:
        body["model"] = model
    fn = _post_write if post_fn is None else post_fn
    try:
        response = await asyncio.to_thread(fn, "CreateConversation", body)
    except WriteAttemptError as exc:
        return WriteReceipt(exc.kind, None, exc.reason, False)
    except ConversationError as exc:
        if exc.code == "invalid_request":
            return WriteReceipt("not_sent", None, "invalid_request", False)
        return WriteReceipt("unknown", None, "transport_error", False)
    except Exception:
        return WriteReceipt("unknown", None, "transport_error", False)
    if not isinstance(response, dict):
        return WriteReceipt("unknown", None, "invalid_response", False)
    raw = response.get("conversation", response)
    if not isinstance(raw, dict):
        return WriteReceipt("unknown", None, "invalid_response", False)
    cid = raw.get("id")
    if not isinstance(cid, str) or not ID_RE.fullmatch(cid):
        return WriteReceipt("unknown", None, "missing_id", False)
    try:
        conv = parse_conversation(cid, response)
    except ConversationError as exc:
        return WriteReceipt("created", cid, exc.code, False, None)
    return WriteReceipt("created", cid, None, True, conv)
