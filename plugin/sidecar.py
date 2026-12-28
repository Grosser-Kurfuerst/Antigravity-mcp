"""常驻 Sidecar：组装依赖、控制通道、帧路由与 Stop 通知接收。"""

from __future__ import annotations

import asyncio
import inspect
import secrets
import signal
import sys
import time

import conversations
import limits as limits_cfg
import privacy
import protocol
import targets
import transcript
from agentapi import send_message as agentapi_send_message
from conversations import Conversation, ConversationError, ConversationPage, WriteReceipt
from dispatch import Dispatcher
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
from tasks import Limits, TaskError, TaskManager

PROTOCOL_VERSION = protocol.PROTOCOL_VERSION
MESSAGES = protocol.MESSAGES


class SidecarError(TaskError):
    def __init__(self, code: str, message: str | None = None, *, extra: dict | None = None):
        text = protocol.error_message(code, message)
        super().__init__(code, text, extra=extra)


def _log(text: str) -> None:
    try:
        sys.stderr.write(f"agy-bridge sidecar {text}\n")
        sys.stderr.flush()
    except Exception:
        pass


def _validate_args(op, args) -> None:
    try:
        protocol.validate_args(op, args)
    except protocol.ProtocolError as exc:
        raise SidecarError(exc.code, exc.message) from None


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
        self.cursors = targets.CursorStore(
            limits=self.manager.limits, clock=self.manager.clock)
        self.targets = targets.TargetService(
            get_conversation=self._get,
            list_conversations=self._list,
            store=self.cursors,
            mark_known=self.manager.mark_known,
        )
        self._read_semaphore = asyncio.Semaphore(limits_cfg.MAX_FILE_READS)
        self.dispatcher = Dispatcher(
            manager=self.manager,
            targets=self.targets,
            get_conversation=self._get,
            create_conversation=lambda *args, **kwargs: self._create(*args, **kwargs),
            send_message=lambda *args, **kwargs: self._send(*args, **kwargs),
            reader_factory=self._reader_factory,
            read_semaphore=self._read_semaphore,
        )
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

    def shutdown(self) -> None:
        self.manager.shutdown()

    async def dispatch(self, op: str, args: dict, request_id: str) -> dict:
        _validate_args(op, args)

        async def runner(task_id: str) -> dict:
            try:
                return await self._execute(op, args, request_id, task_id)
            except targets.TargetError as exc:
                raise SidecarError(exc.code, exc.message,
                                   extra=exc.extra or None) from None

        try:
            result = await self.manager.execute(op, args, request_id, runner)
            return privacy.sanitize_data(result)
        except (TaskError, targets.TargetError) as exc:
            if isinstance(exc, SidecarError):
                raise
            raise SidecarError(exc.code, exc.message,
                               extra=getattr(exc, "extra", None)) from None

    async def _execute(self, op: str, args: dict, request_id: str,
                       task_id: str) -> dict:
        return await self.dispatcher.execute(op, args, request_id, task_id)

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
        if not protocol.valid_request_id(request_id):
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
