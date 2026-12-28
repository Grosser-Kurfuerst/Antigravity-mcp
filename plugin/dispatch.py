"""派发与读取流程：目标断言、创建窗口、回执结算、状态与等待。"""

from __future__ import annotations

import asyncio
import inspect

import protocol
from conversations import Conversation, WriteReceipt
from observer import StopInbox
from tasks import (
    TaskError,
    TaskManager,
    snapshot,
    wait_task,
)
from transcript import Baseline, ClearWitness, TranscriptCursor, TranscriptError


class Dispatcher:
    """两条写路径及读取入口；只通过构造参数访问目标、上游、记录与任务管理器。"""

    def __init__(self, *, manager: TaskManager, targets, get_conversation,
                 create_conversation, send_message, reader_factory,
                 read_semaphore):
        self.manager = manager
        self.targets = targets
        self._get = get_conversation
        self._create = create_conversation
        self._send = send_message
        self._reader_factory = reader_factory
        self._read_semaphore = read_semaphore

    @staticmethod
    def _error(code: str, message: str | None = None, *,
               extra: dict | None = None) -> TaskError:
        return TaskError(code, protocol.error_message(code, message), extra=extra)

    async def execute(self, op: str, args: dict, request_id: str,
                      task_id: str) -> dict:
        if op == "projects":
            return await self.targets.projects(args)
        if op == "sessions":
            return await self.targets.sessions(args)
        if op == "start":
            return await self.start(args, request_id, task_id)
        if op == "send":
            return await self.send(args, request_id, task_id)
        if op == "status":
            if "conversation_id" in args:
                return await self.status_session(args)
            return self.status_task(args)
        if op == "wait":
            return await self.wait(args)
        raise self._error("not_implemented")

    def _receipt_error(self, reason: str | None) -> TaskError:
        if reason == "upstream_unavailable":
            return self._error("upstream_unavailable")
        if reason in protocol.MESSAGES:
            return self._error(reason)
        return self._error("invalid_request")

    def _reserve(self, conversation_id: str, request_id: str):
        try:
            return self.manager.reserve(conversation_id, request_id)
        except TaskError as exc:
            raise self._error(exc.code, exc.message, extra=exc.extra) from None

    def _ensure_reservation(self, reservation) -> None:
        if not self.manager.reservation_valid(reservation):
            raise self._error("busy")

    def _assert_expected(self, conversation_id: str, conversation: Conversation,
                         expected_project_id: str | None, expected_env_present: bool,
                         expected_environment_id: str | None) -> None:
        if expected_project_id is not None and conversation.project_id != expected_project_id:
            raise self._error("target_mismatch",
                              extra={"conversation_id": conversation_id})
        if expected_env_present and conversation.environment_id != expected_environment_id:
            raise self._error("target_mismatch",
                              extra={"conversation_id": conversation_id})

    @staticmethod
    def _create_windows_block(manager: TaskManager, conversation_id: str,
                              project_id: str) -> None:
        for window in manager.active_windows_for_project(project_id):
            if not manager.known_before(conversation_id, window.opened_ns):
                raise Dispatcher._error("busy")

    def _ensure_write_upstream(self) -> None:
        if self.manager.stale_active():
            raise self._error("upstream_unavailable")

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
        self.manager.drop_clear_witness(conversation_id)

    @staticmethod
    def _supports_clear_baseline(reader) -> bool:
        method = getattr(reader, "baseline", None)
        if not callable(method):
            return False
        try:
            return "clear_witness" in inspect.signature(method).parameters
        except (TypeError, ValueError):
            return False

    async def start(self, args: dict, request_id: str, task_id: str) -> dict:
        project_id = args["project_id"]
        prompt = args["prompt"]
        environment_id = args.get("environment_id")
        title = args.get("title")
        model = protocol.expand_model(args.get("model"))
        self._ensure_write_upstream()
        await self.targets.resolve_project(
            project_id, environment_id, need_environment=True)
        # await 期间其它任务可能已确认全局失联；在创建窗口和任务登记前再次复核。
        self._ensure_write_upstream()
        if self.manager.active_task_count() >= self.manager.limits.max_active_tasks:
            raise self._error("resource_limit")
        try:
            self.manager.ensure_result_capacity()
        except TaskError as exc:
            raise self._error(exc.code, exc.message) from None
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
                raise self._error("resource_limit") from None
            return self.manager.settle_unbound_start(
                record, receipt_kind="unknown", reason="transport_error")
        if receipt.kind == "not_sent":
            self.manager.close_create_window(task_id)
            self.manager.discard_unbound_start(record)
            error = self._receipt_error(receipt.reason)
            self.manager.cache_request_error(request_id, error)
            raise error
        cid = receipt.conversation_id
        if not isinstance(cid, str) or not protocol.valid_id(cid):
            self.manager.close_create_window(task_id)
            return self.manager.settle_unbound_start(
                record, receipt_kind=receipt.kind, reason=receipt.reason)
        window = self.manager.close_create_window(task_id)
        baseline = Baseline.empty(cid)
        started_ns = window.opened_ns if window is not None else self.manager.now_ns()
        inbox = StopInbox(cid, started_ns=started_ns)
        try:
            slot = self.manager.bind_start_conversation(
                record, cid, baseline=baseline, inbox=inbox,
                started_ns=started_ns)
        except TaskError as exc:
            raise self._error(exc.code, exc.message, extra=exc.extra) from None
        if window is not None:
            if window.overflow:
                inbox.report_gap()
            else:
                for stop in window.stops:
                    if stop.conversation == cid and stop.started_ns > window.opened_ns:
                        inbox.receive(stop)
        # 先保护目标并保留窗口内通知，再核实归属。
        target_verified = False
        conversation: Conversation | None = receipt.conversation
        verification_error: str | None = None
        if conversation is None and receipt.target_verified:
            conversation = Conversation(cid, project_id, environment_id, None)
        if conversation is None:
            try:
                conversation = await self._get(cid)
            except TaskError as exc:
                verification_error = exc.code
            except Exception:
                verification_error = "upstream_unavailable"
        if conversation is not None:
            if not self.manager.verify_start_target(
                    record, slot,
                    project_id=conversation.project_id,
                    environment_id=conversation.environment_id,
                    run_state=conversation.run_state):
                return snapshot(record)
            target_verified = True
        if not target_verified:
            return self.manager.settle_start_receipt(
                record, slot, target_verified=False,
                receipt_kind=receipt.kind, receipt_reason=receipt.reason,
                verification_error=verification_error)
        return self.manager.settle_start_receipt(
            record, slot, target_verified=True,
            receipt_kind=receipt.kind, receipt_reason=receipt.reason,
            verification_error=None)

    async def send(self, args: dict, request_id: str, task_id: str) -> dict:
        conversation_id = args["conversation_id"]
        prompt = args["prompt"]
        if prompt.startswith("-"):
            raise self._error("invalid_request", "正文不能以连字符开头。")
        self._ensure_write_upstream()
        model = protocol.expand_model(args.get("model"))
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
            await self.targets.conversation_exists_allowed(
                conversation.project_id, conversation.environment_id)
            self._ensure_reservation(reservation)
            self._create_windows_block(self.manager, conversation_id,
                                       conversation.project_id)
            if conversation.run_state in ("RUN_STATE_RUNNING", "RUN_STATE_CANCELLING"):
                raise self._error("busy")
            if conversation.run_state != "RUN_STATE_IDLE":
                raise self._error("activity_unknown")
            raw_witness = self.manager.session_clear_witness.get(conversation_id)
            witness = self._normalize_clear_witness(raw_witness, conversation)
            if raw_witness is not None and witness is None:
                self._drop_clear_witness(conversation_id)
                raise self._error("activity_unknown")
            if witness is not None and not self._clear_witness_matches(
                    witness, conversation):
                self._drop_clear_witness(conversation_id)
                raise self._error("target_mismatch", extra={
                    "conversation_id": conversation_id})
            reader = self._reader_factory(conversation_id)
            use_witness = witness is not None and self._supports_clear_baseline(reader)
            try:
                async with self._read_semaphore:
                    self._ensure_reservation(reservation)
                    if use_witness:
                        baseline = await asyncio.to_thread(
                            reader.baseline, clear_witness=witness)
                    else:
                        baseline = await asyncio.to_thread(reader.baseline)
            except TaskError:
                raise
            except TranscriptError as exc:
                if use_witness:
                    self._drop_clear_witness(conversation_id)
                raise self._error("activity_unknown", exc.message) from None
            except Exception:
                if use_witness:
                    self._drop_clear_witness(conversation_id)
                raise self._error("activity_unknown") from None
            self._ensure_reservation(reservation)
            if baseline.pending:
                raise self._error("busy")
            latest = await self._get(conversation_id)
            self._ensure_reservation(reservation)
            if (latest.conversation_id != conversation.conversation_id
                    or latest.project_id != conversation.project_id
                    or latest.environment_id != conversation.environment_id):
                raise self._error("target_mismatch", extra={
                    "conversation_id": conversation_id})
            self._assert_expected(
                conversation_id, latest, expected_project_id,
                expected_env_present, expected_environment_id)
            await self.targets.conversation_exists_allowed(
                latest.project_id, latest.environment_id)
            self._ensure_reservation(reservation)
            if use_witness and not self._clear_witness_matches(witness, latest):
                self._drop_clear_witness(conversation_id)
                raise self._error("target_mismatch", extra={
                    "conversation_id": conversation_id})
            if latest.run_state in ("RUN_STATE_RUNNING", "RUN_STATE_CANCELLING"):
                raise self._error("busy")
            if latest.run_state != "RUN_STATE_IDLE":
                raise self._error("activity_unknown")
            try:
                async with self._read_semaphore:
                    self._ensure_reservation(reservation)
                    await asyncio.to_thread(reader.verify_unchanged, baseline)
            except TaskError:
                raise
            except TranscriptError as exc:
                if use_witness:
                    self._drop_clear_witness(conversation_id)
                raise self._error("activity_unknown", exc.message) from None
            except Exception:
                if use_witness:
                    self._drop_clear_witness(conversation_id)
                raise self._error("activity_unknown") from None
            # 以下为无 await 的最终提交段：再次复核预占和全局 stale 后才登记任务/占位。
            self._ensure_reservation(reservation)
            self._ensure_write_upstream()
            if conversation_id in self.manager.slots:
                existing = self.manager.slots[conversation_id]
                if existing.activity == "unknown":
                    raise self._error("activity_unknown")
                raise self._error("busy")
            self._create_windows_block(self.manager, conversation_id,
                                       latest.project_id)
            if self.manager.active_task_count() >= self.manager.limits.max_active_tasks:
                raise self._error("resource_limit")
            started_ns = self.manager.now_ns()
            inbox = StopInbox(conversation_id, started_ns=started_ns)
            try:
                record, slot = self.manager.register_send_task(
                    task_id, request_id,
                    conversation_id=conversation_id,
                    project_id=latest.project_id,
                    environment_id=latest.environment_id,
                    run_state=latest.run_state,
                    model=model, prompt=prompt, baseline=baseline,
                    inbox=inbox, started_ns=started_ns,
                    reservation=reservation)
            except TaskError as exc:
                raise self._error(exc.code, exc.message, extra=exc.extra) from None
            upgraded = True
            reservation = None
        finally:
            if reservation is not None and not upgraded:
                self.manager.release_reservation(reservation)
        receipt: WriteReceipt = await self._send(
            conversation_id, prompt, model=model)
        if receipt.kind == "not_sent":
            if self.manager.rollback_send_not_sent(
                    record, slot, conversation_id=conversation_id):
                error = self._receipt_error(receipt.reason)
                self.manager.cache_request_error(request_id, error)
                raise error
            return snapshot(record)
        return self.manager.apply_send_receipt(
            record, slot,
            conversation_id=conversation_id,
            receipt_kind=receipt.kind,
            receipt_conversation_id=receipt.conversation_id,
            receipt_reason=receipt.reason,
            target_verified=receipt.target_verified is True)

    async def wait(self, args: dict) -> dict:
        timeout_seconds = args.get("timeout_seconds", protocol.DEFAULT_TIMEOUT)
        try:
            return await wait_task(self.manager, args["task_id"], timeout_seconds)
        except TaskError as exc:
            raise self._error(exc.code, exc.message, extra=exc.extra) from None

    def status_task(self, args: dict) -> dict:
        try:
            record = self.manager.get_task(args["task_id"])
            self.manager.request_recheck(record.task_id)
            return snapshot(record, offset=args.get("offset", protocol.DEFAULT_OFFSET),
                            limit=args.get("limit", protocol.DEFAULT_LIMIT))
        except TaskError as exc:
            raise self._error(exc.code, exc.message, extra=exc.extra) from None

    async def _session_clear_witness_valid(self,
                                           conversation: Conversation) -> bool:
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

    async def status_session(self, args: dict) -> dict:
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
