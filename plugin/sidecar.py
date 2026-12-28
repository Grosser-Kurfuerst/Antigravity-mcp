"""常驻 Sidecar：单实例本机控制通道、P1 派发状态机与 Stop 通知接收。"""

from __future__ import annotations

import asyncio
import inspect
import re
import secrets
import signal
import sys
import time

import conversations
import limits as limits_cfg
import privacy
import targets
import transcript
from agentapi import send_message as agentapi_send_message
from conversations import Conversation, ConversationError, ConversationPage, WriteReceipt
from hook import Stop
from ipc import (
    CONTROL_LIMIT,
    STOP_LIMIT,
    IpcError,
    check_peer,
    encode_frame,
    listeners,
    read_frame,
    write_frame,
)
from observer import Observation, StopInbox
from tasks import (
    CursorStore,
    Limits,
    TaskError,
    TaskManager,
    snapshot,
    wait_task,
)
from transcript import Baseline, ClearWitness, TranscriptCursor, TranscriptError

PROTOCOL_VERSION = 1
MAX_PROMPT_BYTES = limits_cfg.MAX_PROMPT_BYTES
MAX_TITLE_BYTES = limits_cfg.MAX_TITLE_BYTES
MAX_CURSOR_BYTES = limits_cfg.MAX_CURSOR_BYTES
MAX_INT = 2**31 - 1
ID_RE = re.compile(r"[A-Za-z0-9_-]{1,128}")
TASK_RE = re.compile(r"[a-f0-9]{32}\.[a-f0-9]{32}")
REQUEST_RE = re.compile(r"[a-f0-9]{32}")
MODEL_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
MODEL_ALIASES = {
    "neon-high": "gemini-4-neon-high",
    "neon-xhigh": "gemini-4-neon-xhigh",
}

MESSAGES = {
    "invalid_request": "请求格式或参数无效。",
    "not_implemented": "当前阶段尚未实现该操作。",
    "protocol_mismatch": "协议版本或实例不匹配，请同时更新 CLI 与插件。",
    "target_unavailable": "目标会话不存在或不可用。",
    "target_unverified": "无法核实目标会话。",
    "target_mismatch": "目标与预期不一致。",
    "upstream_unavailable": conversations.UPSTREAM_MESSAGE,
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


class SidecarError(TaskError):
    def __init__(self, code: str, message: str | None = None, *, extra: dict | None = None):
        text = message or MESSAGES.get(code, "请求失败。")
        super().__init__(code, text, extra=extra)


def _log(text: str) -> None:
    try:
        sys.stderr.write(f"agy-bridge sidecar {text}\n")
        sys.stderr.flush()
    except Exception:
        pass


def _error(code: str, message: str | None = None, *, extra: dict | None = None) -> SidecarError:
    return SidecarError(code, message, extra=extra)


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
        if args["prompt"].startswith("-"):
            raise SidecarError("invalid_request", "正文不能以连字符开头。")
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


def _expand_model(model: str | None) -> str | None:
    if model is None:
        return None
    return MODEL_ALIASES.get(model, model)


class Sidecar:
    def __init__(self, *, instance_id: str | None = None, get_conversation=None,
                 list_conversations=None, create_conversation=None, send_message=None,
                 transcript_reader=None, limits: Limits | None = None, clock=None,
                 wall_clock=None, observer_factory=None,
                 activity_source_factory=None):
        self.instance_id = instance_id or secrets.token_hex(16)
        self.inboxes: dict[str, StopInbox] = {}
        self._activity_source_factory = activity_source_factory
        self._get_conversation = get_conversation
        self._list_conversations = list_conversations
        self._create_conversation = create_conversation
        self._send_message = send_message
        self._reader_factory = transcript.TranscriptReader if transcript_reader is None else transcript_reader
        self.manager = TaskManager(
            self.instance_id,
            inboxes=self.inboxes,
            limits=limits,
            clock=clock,
            wall_clock=wall_clock,
            observer_factory=(observer_factory if observer_factory is not None
                              else self._start_observation),
        )
        self.cursors = CursorStore(limits=self.manager.limits, clock=self.manager.clock)
        self._read_semaphore = asyncio.Semaphore(limits_cfg.MAX_FILE_READS)
        self._active_controls = 0

    def _start_observation(self, record, slot, inbox):
        try:
            reader = self._reader_factory(record.conversation_id)
        except Exception:
            return None
        if not callable(getattr(reader, "refresh", None)):
            return None
        source = (inbox if self._activity_source_factory is None
                  else self._activity_source_factory(record, slot, inbox))
        observer = Observation(
            self.manager, record, slot, source, reader, self._get,
            read_semaphore=self._read_semaphore)
        return asyncio.create_task(observer.run(),
                                   name=f"observe-{record.conversation_id}")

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
        if inbox is not None:
            accepted = inbox.receive(stop)
            if accepted or inbox.has_signal():
                self.manager.notify_stop(stop.conversation, inbox)
            return accepted
        return self.manager.retain_early_stop(stop)

    async def _maybe_await(self, value):
        if inspect.isawaitable(value):
            return await value
        return value

    async def _get(self, cid: str) -> Conversation:
        getter = self._get_conversation or conversations.get
        try:
            conversation = getter(cid)
            conversation = await self._maybe_await(conversation)
        except ConversationError as exc:
            raise SidecarError(exc.code, exc.message) from None
        if not isinstance(conversation, Conversation):
            raise SidecarError("upstream_unavailable")
        self.manager.mark_known(conversation.conversation_id)
        return conversation

    async def _list(self, project_id: str, page_size: int,
                    page_token: str | None = None) -> ConversationPage:
        lister = self._list_conversations or conversations.list_sessions
        try:
            page = lister(project_id, page_size, page_token)
            page = await self._maybe_await(page)
        except ConversationError as exc:
            raise SidecarError(exc.code, exc.message) from None
        if not isinstance(page, ConversationPage):
            raise SidecarError("upstream_unavailable")
        return page

    async def _create(self, project_id: str, prompt: str, *, environment_id: str | None,
                      title: str | None, model: str | None) -> WriteReceipt:
        creator = self._create_conversation or conversations.create_conversation
        try:
            receipt = creator(project_id, prompt, environment_id=environment_id,
                              title=title, model=model)
            receipt = await self._maybe_await(receipt)
        except ConversationError as exc:
            return WriteReceipt("unknown", None, exc.code, False)
        except SidecarError:
            raise
        except Exception:
            return WriteReceipt("unknown", None, "transport_error", False)
        if not isinstance(receipt, WriteReceipt):
            return WriteReceipt("unknown", None, "invalid_response", False)
        return receipt

    async def _send(self, conversation_id: str, prompt: str,
                    *, model: str | None) -> WriteReceipt:
        sender = self._send_message or agentapi_send_message
        try:
            receipt = sender(conversation_id, prompt, model=model)
            receipt = await self._maybe_await(receipt)
        except Exception:
            return WriteReceipt("unknown", conversation_id, "transport_error", True)
        if not isinstance(receipt, WriteReceipt):
            return WriteReceipt("unknown", conversation_id, "invalid_response", True)
        return receipt

    def _receipt_error(self, reason: str | None) -> SidecarError:
        if reason == "upstream_unavailable":
            return SidecarError("upstream_unavailable")
        if reason in MESSAGES:
            return SidecarError(reason)
        return SidecarError("invalid_request")

    async def dispatch(self, op: str, args: dict, request_id: str) -> dict:
        _validate_args(op, args)

        async def runner(task_id: str) -> dict:
            return await self._execute(op, args, request_id, task_id)

        try:
            result = await self.manager.execute(op, args, request_id, runner)
            return privacy.sanitize_data(result)
        except TaskError as exc:
            if isinstance(exc, SidecarError):
                raise
            raise SidecarError(exc.code, exc.message, extra=exc.extra) from None

    async def _execute(self, op: str, args: dict, request_id: str, task_id: str) -> dict:
        if op == "projects":
            return await self._execute_projects(args)
        if op == "sessions":
            return await self._execute_sessions(args)
        if op == "start":
            return await self._execute_start(args, request_id, task_id)
        if op == "send":
            return await self._execute_send(args, request_id, task_id)
        if op == "status":
            if "conversation_id" in args:
                return await self._execute_status_session(args)
            return self._execute_status_task(args)
        if op == "wait":
            return await self._execute_wait(args)
        raise _error("not_implemented")

    async def _verify_project_via_list(self, project_id: str, environment_id: str | None, *,
                                       first_page: ConversationPage | None = None,
                                       page_size: int = 20,
                                       stop_after_first: bool = True,
                                       stop_after_page: bool = False) -> list[Conversation]:
        page = first_page if first_page is not None else await self._list(
            project_id, page_size, None)
        verified: list[Conversation] = []
        seen_tokens: set[str] = set()
        while True:
            for item in page.items:
                cid = item.get("conversation_id")
                if not _valid_id(cid):
                    continue
                try:
                    conversation = await self._get(cid)
                except SidecarError as exc:
                    if exc.code == "upstream_unavailable":
                        raise
                    continue
                if conversation.project_id != project_id:
                    continue
                if environment_id is not None and conversation.environment_id != environment_id:
                    continue
                verified.append(conversation)
                if stop_after_first:
                    return verified
            if verified and stop_after_page:
                return verified
            token = page.next_token
            if not isinstance(token, str) or not token or token in seen_tokens:
                break
            seen_tokens.add(token)
            page = await self._list(project_id, page_size, token)
        return verified

    async def _projects_fallback(self, project_id: str) -> tuple[dict, str]:
        verified = await self._verify_project_via_list(
            project_id, None, page_size=20, stop_after_first=False, stop_after_page=True)
        if not verified:
            raise SidecarError("target_unverified")
        environments: set[str | None] = {None}
        for conversation in verified:
            environments.add(conversation.environment_id)
        env_items = [{"environment_id": None, "name": "default"}]
        for env in sorted(env for env in environments if env is not None):
            env_items.append({"environment_id": env, "name": ""})
        item = {"project_id": project_id, "name": "", "environments": env_items}
        catalog = targets.load_catalog()
        return item, catalog.reason or "config_unavailable"

    def _mark_page_known(self, page: ConversationPage) -> None:
        for item in page.items:
            cid = item.get("conversation_id")
            if _valid_id(cid):
                self.manager.mark_known(cid)

    async def _execute_projects(self, args: dict) -> dict:
        project_id = args.get("project_id")
        page_size = args.get("page_size", 20)
        cursor = args.get("cursor")
        if cursor is not None:
            try:
                return targets.projects(project_id, page_size, cursor, store=self.cursors)
            except TaskError as exc:
                raise SidecarError(exc.code, exc.message, extra=exc.extra) from None
            except targets.TargetError as exc:
                raise SidecarError(exc.code, exc.message) from None
        catalog = targets.load_catalog()
        if project_id is not None:
            if project_id in catalog.conflicts:
                raise SidecarError("target_unverified")
            if project_id not in catalog.items:
                item, reason = await self._projects_fallback(project_id)
                return {
                    "items": [item],
                    "coverage": "partial",
                    "next_cursor": None,
                    "reason": reason,
                }
            try:
                return targets.projects(project_id, page_size, None,
                                        catalog=catalog, store=self.cursors)
            except targets.TargetError as exc:
                raise SidecarError(exc.code, exc.message) from None
        try:
            return targets.projects(None, page_size, None,
                                    catalog=catalog, store=self.cursors)
        except targets.TargetError as exc:
            raise SidecarError(exc.code, exc.message) from None

    async def _execute_sessions(self, args: dict) -> dict:
        project_id = args["project_id"]
        page_size = args.get("page_size", 20)
        cursor = args.get("cursor")
        if cursor is not None:
            try:
                entry = self.cursors.get(cursor, "sessions", project_id, page_size)
            except TaskError as exc:
                raise SidecarError(exc.code, exc.message, extra=exc.extra) from None
            upstream_token = entry.data.get("upstream_token")
            if not isinstance(upstream_token, str) or not upstream_token:
                raise SidecarError("invalid_cursor")
            reasons: list[str] = []
            if entry.extra.get("config_project"):
                catalog = targets.load_catalog()
                if project_id not in catalog.items:
                    reasons.append("project_disappeared")
            page = await self._list(project_id, page_size, upstream_token)
            self._mark_page_known(page)
            if page.partial_reason:
                reasons.append(page.partial_reason)
            data = {
                "items": page.items,
                "coverage": "partial" if reasons else "complete",
                "next_cursor": None,
            }
            if reasons:
                data["reason"] = ",".join(dict.fromkeys(reasons))
            if page.next_token:
                data["next_cursor"] = self.cursors.create(
                    "sessions", project_id, page_size,
                    {"upstream_token": page.next_token},
                    extra={"config_project": bool(entry.extra.get("config_project"))},
                )
            return data
        catalog = targets.load_catalog()
        if project_id in catalog.conflicts:
            raise SidecarError("target_unverified")
        config_project = project_id in catalog.items
        if config_project:
            try:
                targets.verify_target(project_id, None, catalog=catalog)
            except targets.TargetError as exc:
                raise SidecarError(exc.code, exc.message) from None
            page = await self._list(project_id, page_size, None)
        else:
            page = await self._list(project_id, page_size, None)
            verified = await self._verify_project_via_list(
                project_id, None, first_page=page, page_size=page_size,
                stop_after_first=True)
            if not verified:
                raise SidecarError("target_unverified")
        self._mark_page_known(page)
        data = {
            "items": page.items,
            "coverage": "partial" if page.partial_reason else "complete",
            "next_cursor": None,
        }
        if page.partial_reason:
            data["reason"] = page.partial_reason
        if page.next_token:
            data["next_cursor"] = self.cursors.create(
                "sessions", project_id, page_size,
                {"upstream_token": page.next_token},
                extra={"config_project": config_project},
            )
        return data

    async def _resolve_project(self, project_id: str, environment_id: str | None, *,
                               need_environment: bool) -> bool:
        catalog = targets.load_catalog()
        if project_id in catalog.conflicts:
            raise SidecarError("target_unverified")
        if project_id in catalog.items:
            try:
                targets.verify_target(
                    project_id, environment_id if need_environment else None,
                    catalog=catalog)
            except targets.TargetError as exc:
                raise SidecarError(exc.code, exc.message) from None
            return True
        verified = await self._verify_project_via_list(
            project_id, environment_id if need_environment else None,
            page_size=20, stop_after_first=True)
        if not verified:
            raise SidecarError("target_unverified")
        return False

    @staticmethod
    def _conversation_exists_allowed(project_id: str, environment_id: str | None) -> None:
        catalog = targets.load_catalog()
        if project_id in catalog.conflicts:
            raise SidecarError("target_unverified")
        if not targets.environment_allowed(project_id, environment_id, catalog=catalog):
            raise SidecarError("target_unverified")

    def _reserve(self, conversation_id: str, request_id: str):
        try:
            return self.manager.reserve(conversation_id, request_id)
        except TaskError as exc:
            raise SidecarError(exc.code, exc.message, extra=exc.extra) from None

    def _ensure_reservation(self, reservation) -> None:
        if not self.manager.reservation_valid(reservation):
            raise SidecarError("busy")

    def _assert_expected(self, conversation_id: str, conversation: Conversation,
                         expected_project_id: str | None, expected_env_present: bool,
                         expected_environment_id: str | None) -> None:
        if expected_project_id is not None and conversation.project_id != expected_project_id:
            raise SidecarError("target_mismatch", extra={"conversation_id": conversation_id})
        if expected_env_present and conversation.environment_id != expected_environment_id:
            raise SidecarError("target_mismatch", extra={"conversation_id": conversation_id})

    @staticmethod
    def _create_windows_block(manager: TaskManager, conversation_id: str,
                              project_id: str) -> None:
        for window in manager.active_windows_for_project(project_id):
            if not manager.known_before(conversation_id, window.opened_ns):
                raise SidecarError("busy")

    def _ensure_write_upstream(self) -> None:
        if self.manager.stale_active():
            raise SidecarError("upstream_unavailable")

    @staticmethod
    def _normalize_clear_witness(witness, conversation: Conversation):
        if isinstance(witness, ClearWitness):
            return witness
        if isinstance(witness, TranscriptCursor):
            return ClearWitness(
                conversation_id=conversation.conversation_id,
                project_id=conversation.project_id,
                environment_id=conversation.environment_id,
                cursor=witness,
            )
        return None

    @staticmethod
    def _clear_witness_matches(witness: ClearWitness,
                               conversation: Conversation) -> bool:
        return (witness.conversation_id == conversation.conversation_id
                and witness.project_id == conversation.project_id
                and witness.environment_id == conversation.environment_id)

    def _drop_clear_witness(self, conversation_id: str) -> None:
        self.manager.session_clear_witness.pop(conversation_id, None)
        if self.manager.session_activity.get(conversation_id) == "clear":
            self.manager.session_activity[conversation_id] = "unknown"

    @staticmethod
    def _supports_clear_baseline(reader) -> bool:
        method = getattr(reader, "baseline", None)
        if not callable(method):
            return False
        try:
            return "clear_witness" in inspect.signature(method).parameters
        except (TypeError, ValueError):
            return False

    def shutdown(self) -> None:
        self.manager.shutdown()
        for slot in list(self.manager.slots.values()):
            slot.wake.set()

    async def _execute_start(self, args: dict, request_id: str, task_id: str) -> dict:
        project_id = args["project_id"]
        prompt = args["prompt"]
        environment_id = args.get("environment_id")
        title = args.get("title")
        model = _expand_model(args.get("model"))
        self._ensure_write_upstream()
        await self._resolve_project(project_id, environment_id, need_environment=True)
        # await 期间其它任务可能已确认全局失联；在创建窗口和任务登记前再次复核。
        self._ensure_write_upstream()
        if self.manager.active_task_count() >= self.manager.limits.max_active_tasks:
            raise SidecarError("resource_limit")
        try:
            self.manager.ensure_result_capacity()
        except TaskError as exc:
            raise SidecarError(exc.code, exc.message) from None
        record = None
        window = None
        try:
            window = self.manager.open_create_window(task_id, project_id)
            record = self.manager.create_task(
                task_id, "start", request_id, project_id, environment_id, model, prompt)
            receipt = await self._create(
                project_id, prompt, environment_id=environment_id, title=title, model=model)
        except asyncio.CancelledError:
            if window is not None:
                self.manager.close_create_window(task_id)
            if record is not None:
                self.manager.release_result(task_id)
            raise
        except TaskError:
            if window is not None:
                self.manager.close_create_window(task_id)
            self.manager.release_result(task_id)
            raise
        except Exception:
            if window is not None:
                self.manager.close_create_window(task_id)
            if record is None:
                self.manager.release_result(task_id)
                raise SidecarError("resource_limit") from None
            record.delivery = "unknown"
            record.state = "uncertain"
            record.reason = "transport_error"
            record.last_observed_at = self.manager.timestamp()
            self.manager.release_result(task_id)
            self.manager.wake_task_waiters(task_id)
            return snapshot(record)
        if receipt.kind == "not_sent":
            self.manager.close_create_window(task_id)
            self.manager.wake_task_waiters(task_id)
            self.manager.remove_task(task_id)
            error = self._receipt_error(receipt.reason)
            self.manager.cache_request_error(request_id, error)
            raise error
        cid = receipt.conversation_id
        if not isinstance(cid, str) or not ID_RE.fullmatch(cid):
            self.manager.close_create_window(task_id)
            if receipt.kind == "rejected":
                record.delivery = "rejected"
                record.state = "failed"
                record.reason = receipt.reason or "rejected"
            else:
                record.delivery = "unknown"
                record.state = "uncertain"
                record.reason = receipt.reason or "missing_id"
            record.last_observed_at = self.manager.timestamp()
            self.manager.release_result(task_id)
            self.manager.wake_task_waiters(task_id)
            return snapshot(record)
        window = self.manager.close_create_window(task_id)
        record.conversation_id = cid
        baseline = Baseline.empty(cid)
        started_ns = window.opened_ns if window is not None else self.manager.now_ns()
        inbox = StopInbox(cid, started_ns=started_ns)
        try:
            slot = self.manager.bind_slot(
                cid, task_id, started_ns=started_ns, baseline=baseline,
                inbox=inbox, activity="busy")
        except TaskError as exc:
            record.delivery = "created_only"
            record.state = "uncertain"
            record.reason = "binding_conflict"
            record.last_observed_at = self.manager.timestamp()
            self.manager.release_result(task_id)
            self.manager.wake_task_waiters(task_id)
            raise SidecarError("binding_conflict", extra={
                "task_id": task_id, "conversation_id": cid}) from None
        if window is not None:
            if window.overflow:
                inbox.report_gap()
            else:
                for stop in window.stops:
                    if stop.conversation == cid and stop.started_ns > window.opened_ns:
                        inbox.receive(stop)
        record.baseline = baseline
        record.pending_background = 0
        record.last_observed_at = self.manager.timestamp()
        slot.baseline = baseline
        # 先保护目标并保留窗口内通知，再核实归属。
        target_verified = False
        conversation: Conversation | None = receipt.conversation
        verification_error: str | None = None
        if conversation is None and receipt.target_verified:
            conversation = Conversation(cid, project_id, environment_id, None, (), "")
        if conversation is None:
            try:
                conversation = await self._get(cid)
            except SidecarError as exc:
                verification_error = exc.code
            except Exception:
                verification_error = "upstream_unavailable"
        if conversation is not None:
            record.project_id = conversation.project_id
            record.environment_id = conversation.environment_id
            record.run_state = conversation.run_state
            record.last_observed_at = self.manager.timestamp()
            if (conversation.project_id != project_id
                    or conversation.environment_id != environment_id):
                target_verified = False
                record.delivery = "created_only"
                record.state = "uncertain"
                record.reason = "target_mismatch"
                slot.activity = "unknown"
                self.manager.release_result(task_id)
                self.manager.wake_task_waiters(task_id)
                return snapshot(record)
            target_verified = True
        if not target_verified:
            record.delivery = "created_only"
            record.last_observed_at = self.manager.timestamp()
            slot.activity = "unknown"
            if receipt.kind == "initial_rejected":
                record.state = "failed"
                record.reason = receipt.reason or "initial_rejected"
                self.manager.release_result(task_id)
                self.manager.wake_task_waiters(task_id)
                return snapshot(record)
            record.state = "uncertain"
            record.reason = verification_error or receipt.reason or "target_unverified"
            if verification_error in ("upstream_unavailable", "transport_error"):
                # 已返回会话 ID 但目标核实暂不可用：保留占位与 Hook，只读重试原 ID。
                record.stale = True
                self.manager.begin_observation(record, slot, inbox)
            elif verification_error in ("target_unavailable", "target_unverified"):
                # 单一目标已失效/不可核实：冻结为保守未知并释放占位，不影响其它会话。
                self.manager.release_slot(cid, task_id, activity="unknown")
            else:
                self.manager.release_result(task_id)
            self.manager.wake_task_waiters(task_id)
            return snapshot(record)
        if receipt.kind == "accepted":
            record.delivery = "accepted"
            record.state = "accepted"
            record.reason = None
            slot.activity = "busy"
        elif receipt.kind in ("initial_rejected", "rejected"):
            record.delivery = "created_only"
            record.state = "failed"
            record.reason = receipt.reason or "initial_rejected"
            slot.activity = "unknown"
            self.manager.release_result(task_id)
        else:
            record.delivery = "created_only"
            record.state = "uncertain"
            if receipt.reason in (None, "", "target_unverified", "target_unavailable"):
                record.reason = None
            else:
                record.reason = receipt.reason
            slot.activity = "unknown"
        self.manager.begin_observation(record, slot, inbox)
        self.manager.wake_task_waiters(task_id)
        return snapshot(record)

    async def _execute_send(self, args: dict, request_id: str, task_id: str) -> dict:
        conversation_id = args["conversation_id"]
        prompt = args["prompt"]
        if prompt.startswith("-"):
            raise SidecarError("invalid_request", "正文不能以连字符开头。")
        self._ensure_write_upstream()
        model = _expand_model(args.get("model"))
        expected_project_id = args.get("expected_project_id")
        expected_env_present = "expected_environment_id" in args
        expected_environment_id = args.get("expected_environment_id")
        reservation = None
        upgraded = False
        try:
            reservation = self._reserve(conversation_id, request_id)
            conversation = await self._get(conversation_id)
            self._ensure_reservation(reservation)
            self.manager.mark_known(conversation_id)
            self._assert_expected(
                conversation_id, conversation, expected_project_id,
                expected_env_present, expected_environment_id)
            self._conversation_exists_allowed(conversation.project_id,
                                              conversation.environment_id)
            self._create_windows_block(self.manager, conversation_id,
                                       conversation.project_id)
            if conversation.run_state in ("RUN_STATE_RUNNING", "RUN_STATE_CANCELLING"):
                raise SidecarError("busy")
            if conversation.run_state != "RUN_STATE_IDLE":
                raise SidecarError("activity_unknown")
            raw_witness = self.manager.session_clear_witness.get(conversation_id)
            witness = self._normalize_clear_witness(raw_witness, conversation)
            if raw_witness is not None and witness is None:
                self._drop_clear_witness(conversation_id)
                raise SidecarError("activity_unknown")
            if witness is not None and not self._clear_witness_matches(
                    witness, conversation):
                self._drop_clear_witness(conversation_id)
                raise SidecarError("target_mismatch", extra={
                    "conversation_id": conversation_id})
            reader = self._reader_factory(conversation_id)
            use_witness = witness is not None and self._supports_clear_baseline(reader)
            try:
                async with self._read_semaphore:
                    if use_witness:
                        baseline = await asyncio.to_thread(
                            reader.baseline, clear_witness=witness)
                    else:
                        baseline = await asyncio.to_thread(reader.baseline)
            except TranscriptError as exc:
                if use_witness:
                    self._drop_clear_witness(conversation_id)
                raise SidecarError("activity_unknown", exc.message) from None
            except Exception:
                if use_witness:
                    self._drop_clear_witness(conversation_id)
                raise SidecarError("activity_unknown") from None
            self._ensure_reservation(reservation)
            if baseline.pending:
                raise SidecarError("busy")
            latest = await self._get(conversation_id)
            self._ensure_reservation(reservation)
            if (latest.conversation_id != conversation.conversation_id
                    or latest.project_id != conversation.project_id
                    or latest.environment_id != conversation.environment_id):
                raise SidecarError("target_mismatch", extra={"conversation_id": conversation_id})
            self._assert_expected(
                conversation_id, latest, expected_project_id,
                expected_env_present, expected_environment_id)
            self._conversation_exists_allowed(latest.project_id, latest.environment_id)
            if use_witness and not self._clear_witness_matches(witness, latest):
                self._drop_clear_witness(conversation_id)
                raise SidecarError("target_mismatch", extra={
                    "conversation_id": conversation_id})
            if latest.run_state in ("RUN_STATE_RUNNING", "RUN_STATE_CANCELLING"):
                raise SidecarError("busy")
            if latest.run_state != "RUN_STATE_IDLE":
                raise SidecarError("activity_unknown")
            try:
                async with self._read_semaphore:
                    await asyncio.to_thread(reader.verify_unchanged, baseline)
            except TranscriptError as exc:
                if use_witness:
                    self._drop_clear_witness(conversation_id)
                raise SidecarError("activity_unknown", exc.message) from None
            except Exception:
                if use_witness:
                    self._drop_clear_witness(conversation_id)
                raise SidecarError("activity_unknown") from None
            self._ensure_reservation(reservation)
            # 以下为无 await 的最终提交段：再次复核全局 stale 后才登记任务/占位。
            self._ensure_reservation(reservation)
            self._ensure_write_upstream()
            if conversation_id in self.manager.slots:
                existing = self.manager.slots[conversation_id]
                if existing.activity == "unknown":
                    raise SidecarError("activity_unknown")
                raise SidecarError("busy")
            self._create_windows_block(self.manager, conversation_id,
                                       latest.project_id)
            if self.manager.active_task_count() >= self.manager.limits.max_active_tasks:
                raise SidecarError("resource_limit")
            try:
                self.manager.create_task(
                    task_id, "send", request_id, latest.project_id,
                    latest.environment_id, model, prompt)
            except TaskError as exc:
                raise SidecarError(exc.code, exc.message) from None
            record = self.manager.tasks[task_id]
            record.conversation_id = conversation_id
            record.project_id = latest.project_id
            record.environment_id = latest.environment_id
            record.run_state = latest.run_state
            record.last_observed_at = self.manager.timestamp()
            record.pending_background = len(baseline.pending)
            record.stale = False
            record.baseline = baseline
            started_ns = self.manager.now_ns()
            inbox = StopInbox(conversation_id, started_ns=started_ns)
            try:
                slot = self.manager.bind_slot(
                    conversation_id, task_id, started_ns=started_ns,
                    baseline=baseline, inbox=inbox, activity="busy")
            except TaskError:
                self.manager.remove_task(task_id)
                raise SidecarError("busy") from None
            self.manager.begin_observation(record, slot, inbox)
            upgraded = True
            reservation = None
        finally:
            if reservation is not None and not upgraded:
                self.manager.release_reservation(reservation)
        receipt = await self._send(conversation_id, prompt, model=model)
        return self._apply_send_receipt(record, slot, inbox, receipt,
                                        conversation_id, request_id, task_id)

    def _freeze_send_target_mismatch(self, record, slot) -> dict:
        record.delivery = "unknown"
        record.state = "uncertain"
        record.reason = "target_mismatch"
        self.manager.release_result(record.task_id)
        record.actual_model = None
        record.observed_models = []
        record.input_step = None
        record.reply_step = None
        record.result_text = None
        record.result = None
        record.last_observed_at = self.manager.timestamp()
        slot.activity = "unknown"
        self.manager.bump_slot(slot)
        self.manager.wake_task_waiters(record.task_id)
        return snapshot(record)

    def _apply_send_receipt(self, record, slot, inbox, receipt,
                            conversation_id: str, request_id: str,
                            task_id: str) -> dict:
        # 迟到回执不得改写观察器已提交的终态快照或内部错误定格。
        if (record.state in ("completed", "canceled", "failed")
                or (record.state == "uncertain"
                    and record.reason == "internal_error")):
            return snapshot(record)
        # 明确目标冲突或未核实目标的回执优先冻结，禁止自动确认、恢复或交付正文。
        if receipt.kind != "not_sent":
            conflict = (
                (receipt.conversation_id is not None
                 and receipt.conversation_id != conversation_id)
                or receipt.reason == "target_mismatch"
                or receipt.target_verified is not True
            )
            if conflict:
                return self._freeze_send_target_mismatch(record, slot)
        record.last_observed_at = self.manager.timestamp()
        if receipt.kind == "not_sent":
            self.manager.release_slot(conversation_id, task_id)
            self.manager.remove_task(task_id)
            error = self._receipt_error(receipt.reason)
            self.manager.cache_request_error(request_id, error)
            raise error
        if receipt.kind == "rejected":
            record.delivery = "rejected"
            record.state = "failed"
            record.reason = receipt.reason or "rejected"
            record.actual_model = None
            record.observed_models = []
            record.input_step = None
            record.reply_step = None
            record.result_text = None
            record.result = None
            slot.activity = "unknown"
            self.manager.wake_task_waiters(task_id)
            self.manager.release_slot(conversation_id, task_id)
            return snapshot(record)
        if receipt.kind == "accepted" and receipt.target_verified:
            if record.state == "dispatching" or record.delivery is None:
                record.delivery = "accepted"
                record.state = "accepted"
                record.reason = None
                slot.activity = "busy"
            elif record.delivery in ("created_only", "unknown"):
                record.delivery = "accepted"
            self.manager.bump_slot(slot)
            return snapshot(record)
        if record.delivery == "accepted":
            self.manager.bump_slot(slot)
            return snapshot(record)
        if record.input_step is not None and record.state == "dispatching":
            # 普通未知且无目标冲突：已有唯一匹配输入时据此恢复投递确认，继续汇合其余证据。
            record.delivery = "accepted"
            record.state = "accepted"
            record.reason = None
            slot.activity = "busy"
            self.manager.bump_slot(slot)
            self.manager.wake_task_waiters(task_id)
            return snapshot(record)
        record.delivery = "unknown"
        record.state = "uncertain"
        record.reason = receipt.reason or "unknown"
        slot.activity = "unknown"
        self.manager.bump_slot(slot)
        self.manager.wake_task_waiters(task_id)
        return snapshot(record)

    async def _execute_wait(self, args: dict) -> dict:
        timeout_seconds = args.get("timeout_seconds", 30)
        try:
            return await wait_task(
                self.manager, args["task_id"], timeout_seconds)
        except TaskError as exc:
            raise SidecarError(exc.code, exc.message, extra=exc.extra) from None

    def _execute_status_task(self, args: dict) -> dict:
        try:
            record = self.manager.get_task(args["task_id"])
            self.manager.request_recheck(record.task_id)
            return snapshot(record, offset=args.get("offset", 0),
                            limit=args.get("limit", 4096))
        except TaskError as exc:
            raise SidecarError(exc.code, exc.message, extra=exc.extra) from None

    async def _session_clear_witness_valid(self, conversation: Conversation) -> bool:
        conversation_id = conversation.conversation_id
        raw_witness = self.manager.session_clear_witness.get(conversation_id)
        witness = self._normalize_clear_witness(raw_witness, conversation)
        if witness is None or not self._clear_witness_matches(witness, conversation):
            return False
        try:
            reader = self._reader_factory(conversation_id)
        except Exception:
            return False
        verify = getattr(reader, "verify_cursor", None)
        if not callable(verify):
            return False
        try:
            result = verify(witness.cursor)
            if inspect.isawaitable(result):
                result = await result
            if result is not True:
                return False
            if witness.full_witnesses:
                verify_full = getattr(reader, "verify_full_witness", None)
                if not callable(verify_full):
                    return False
                for item in witness.full_witnesses:
                    value = verify_full(item)
                    if inspect.isawaitable(value):
                        value = await value
                    if value is not True:
                        return False
            return True
        except Exception:
            return False

    async def _execute_status_session(self, args: dict) -> dict:
        conversation = await self._get(args["conversation_id"])
        data = conversation.status_data()
        slot = self.manager.slots.get(args["conversation_id"])
        if slot is not None:
            data["active_task_id"] = slot.task_id
            self.manager.request_recheck(slot.task_id)
            if conversation.activity == "busy" or slot.activity == "busy":
                data["activity"] = "busy"
            else:
                data["activity"] = (slot.activity
                                    if slot.activity in ("busy", "clear", "unknown")
                                    else "unknown")
        else:
            remembered = self.manager.session_activity.get(args["conversation_id"])
            if conversation.activity == "busy":
                data["activity"] = "busy"
            elif remembered == "clear":
                # 旧 clear 仅在目标、主记录边界及全文指纹未变化时复用；不扫描全量历史。
                # 文件追加或状态变化只影响本次展示，不丢弃边界证明，交给 send 路径核验旧前缀。
                raw_witness = self.manager.session_clear_witness.get(
                    args["conversation_id"])
                witness = self._normalize_clear_witness(raw_witness, conversation)
                if raw_witness is not None and (
                        witness is None
                        or not self._clear_witness_matches(witness, conversation)):
                    self._drop_clear_witness(args["conversation_id"])
                if conversation.run_state != "RUN_STATE_IDLE":
                    data["activity"] = "unknown"
                else:
                    valid = await self._session_clear_witness_valid(conversation)
                    data["activity"] = "clear" if valid else "unknown"
            elif remembered in ("busy", "unknown"):
                data["activity"] = remembered
        return data

    async def handle_control(self, reader: asyncio.StreamReader,
                             writer: asyncio.StreamWriter) -> None:
        if self._active_controls >= limits_cfg.MAX_CONTROL_CONNECTIONS:
            await _close_writer(writer)
            return
        self._active_controls += 1
        try:
            await self._handle_control(reader, writer)
        finally:
            self._active_controls -= 1

    async def _handle_control(self, reader: asyncio.StreamReader,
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
            if (isinstance(request, dict) and request.get("op") == "wait"
                    and set(request) == {"version", "instance_id", "request_id", "op", "args"}):
                response_task = asyncio.create_task(self._respond(request))
                disconnect_task = asyncio.create_task(reader.read(1))
                try:
                    done, pending = await asyncio.wait(
                        {response_task, disconnect_task},
                        return_when=asyncio.FIRST_COMPLETED)
                    if disconnect_task in done and not response_task.done():
                        response_task.cancel()
                        await asyncio.gather(response_task, return_exceptions=True)
                        return
                    for task in pending:
                        task.cancel()
                    if pending:
                        await asyncio.gather(*pending, return_exceptions=True)
                    response = response_task.result()
                finally:
                    for task in (response_task, disconnect_task):
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(response_task, disconnect_task,
                                         return_exceptions=True)
            else:
                response = await self._respond(request)
            try:
                await write_frame(writer, response, CONTROL_LIMIT)
            except (IpcError, OSError, TimeoutError):
                pass
        finally:
            await _close_writer(writer)

    async def _respond(self, request: dict) -> dict:
        def error(code: str, message: str | None = None,
                  extra: dict | None = None) -> dict:
            body = {
                "code": code,
                "message": message or MESSAGES.get(code, "请求失败。"),
            }
            if extra:
                body.update(extra)
            return {"version": PROTOCOL_VERSION, "ok": False, "error": body}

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
        except TaskError as exc:
            return error(exc.code, exc.message, exc.extra or None)
        except Exception:
            _log("error code=internal_error")
            return error("upstream_unavailable")
        payload = {
            "version": PROTOCOL_VERSION,
            "ok": True,
            "data": privacy.sanitize_data(data),
        }
        try:
            encode_frame(payload, CONTROL_LIMIT)
        except IpcError as exc:
            if exc.code == "resource_limit":
                return error("resource_limit", "响应内容过大，请降低分页大小后重试。")
            return error("protocol_mismatch")
        return payload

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
            app.shutdown()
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
