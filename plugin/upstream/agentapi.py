"""受限 agentapi 续发适配器：固定可执行来源、无 shell、有界输出与超时清理。"""

from __future__ import annotations

import asyncio
import os
from pathlib import Path

import limits
from ipc import IpcError, parse_json_object
from upstream.conversations import WriteReceipt

SEND_TIMEOUT = 24.0
OUTPUT_LIMIT = limits.MAX_AGENTAPI_OUTPUT_BYTES


async def _read_stream(stream, limit: int, overflow: asyncio.Event) -> bytes:
    data = bytearray()
    total = 0
    while True:
        chunk = await stream.read(65536)
        if not chunk:
            break
        total += len(chunk)
        if len(data) <= limit:
            data.extend(chunk[:limit + 1 - len(data)])
        if total > limit and not overflow.is_set():
            overflow.set()
    return bytes(data[:limit + 1])


def _argv(conversation_id: str, prompt: str, model: str | None, env) -> list[str] | None:
    source = os.environ if env is None else env
    host = source.get("ANTIGRAVITY_AGENTAPI_EXE")
    if "ANTIGRAVITY_AGENTAPI_EXE" in source:
        if (not isinstance(host, str) or not host or "\x00" in host
                or not os.path.isabs(host)):
            return None
        prefix = [host, "agentapi"]
    else:
        prefix = [str(Path.home() / ".gemini" / "antigravity" / "bin" / "agentapi")]
    argv = [*prefix, "send-message", "--as-user"]
    if model is not None:
        argv.append("--model=" + model)
    argv.extend([conversation_id, prompt])
    return argv


def _payload_conflicts(payload: dict, conversation_id: str) -> bool:
    containers = [payload]
    response = payload.get("response")
    if isinstance(response, dict):
        containers.append(response)
        send = response.get("sendMessage")
        if isinstance(send, dict):
            containers.append(send)
    for container in containers:
        for key in ("conversationId", "conversation_id"):
            value = container.get(key)
            if isinstance(value, str) and value and value != conversation_id:
                return True
        conversation = container.get("conversation")
        if isinstance(conversation, dict):
            value = conversation.get("id")
            if isinstance(value, str) and value and value != conversation_id:
                return True
    return False


async def send_message(conversation_id: str, prompt: str, *, model: str | None = None,
                       env=None, timeout: float | None = None) -> WriteReceipt:
    if not isinstance(prompt, str) or prompt.startswith("-"):
        return WriteReceipt("not_sent", conversation_id, "invalid_request", True)
    argv = _argv(conversation_id, prompt, model, env)
    if argv is None:
        return WriteReceipt("not_sent", conversation_id, "upstream_unavailable", True)
    try:
        proc = await asyncio.create_subprocess_exec(
            *argv,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
    except (OSError, ValueError):
        return WriteReceipt("not_sent", conversation_id, "upstream_unavailable", True)
    overflow = asyncio.Event()
    out_task = asyncio.create_task(_read_stream(proc.stdout, OUTPUT_LIMIT, overflow))
    err_task = asyncio.create_task(_read_stream(proc.stderr, OUTPUT_LIMIT, overflow))
    proc_wait = asyncio.create_task(proc.wait())
    over_task = asyncio.create_task(overflow.wait())
    limit = SEND_TIMEOUT if timeout is None else timeout
    timed_out = False
    overflowed = False
    try:
        done, pending = await asyncio.wait(
            {proc_wait, over_task}, timeout=limit, return_when=asyncio.FIRST_COMPLETED)
        if not done:
            timed_out = True
        elif over_task in done and overflow.is_set():
            overflowed = True
        if timed_out or overflowed:
            if proc.returncode is None:
                try:
                    proc.kill()
                except ProcessLookupError:
                    pass
            try:
                await asyncio.wait_for(proc.wait(), 5.0)
            except (asyncio.TimeoutError, TimeoutError):
                pass
    finally:
        over_task.cancel()
        try:
            await over_task
        except (asyncio.CancelledError, Exception):
            pass
    if not proc_wait.done():
        proc_wait.cancel()
        await asyncio.gather(proc_wait, return_exceptions=True)
    try:
        out_bytes, err_bytes = await asyncio.wait_for(
            asyncio.gather(out_task, err_task), 1.0)
    except (asyncio.TimeoutError, TimeoutError):
        out_task.cancel()
        err_task.cancel()
        await asyncio.gather(out_task, err_task, return_exceptions=True)
        return WriteReceipt("unknown", conversation_id, "output_limit", True)
    if timed_out:
        return WriteReceipt("unknown", conversation_id, "timeout", True)
    if overflowed or len(out_bytes) > OUTPUT_LIMIT or len(err_bytes) > OUTPUT_LIMIT:
        return WriteReceipt("unknown", conversation_id, "output_limit", True)
    try:
        payload = parse_json_object(out_bytes.strip())
    except IpcError:
        payload = None
    if isinstance(payload, dict) and _payload_conflicts(payload, conversation_id):
        return WriteReceipt("unknown", conversation_id, "target_mismatch", False)
    if proc.returncode != 0:
        return WriteReceipt("unknown", conversation_id, "exit_status", True)
    if payload is None:
        return WriteReceipt("unknown", conversation_id, "invalid_response", True)
    error = payload.get("error")
    if error not in (None, False, "", {}, []):
        return WriteReceipt("unknown", conversation_id, "top_level_error", True)
    response = payload.get("response")
    if not isinstance(response, dict):
        return WriteReceipt("unknown", conversation_id, "missing_send_message", True)
    send = response.get("sendMessage")
    if not isinstance(send, dict):
        return WriteReceipt("unknown", conversation_id, "missing_send_message", True)
    if send.get("error") not in (None, False, "", {}, []):
        return WriteReceipt("unknown", conversation_id, "top_level_error", True)
    return WriteReceipt("accepted", conversation_id, None, True)
