"""本机同 UID 的私有运行目录、Unix 套接字与单行 JSON 帧。"""

from __future__ import annotations

import asyncio
import errno
import fcntl
import json
import os
import socket
import stat
import struct
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import limits

CONTROL_LIMIT = limits.CONTROL_FRAME_LIMIT
STOP_LIMIT = limits.STOP_FRAME_LIMIT
MAX_SUN_PATH = limits.MAX_SUN_PATH


class IpcError(Exception):
    """携带稳定错误码的本机通信或协议错误。"""

    def __init__(self, code: str, message: str = "", *, extra: dict | None = None):
        super().__init__(message or code)
        self.code = code
        self.message = message or code
        self.extra = dict(extra or {})


@dataclass(frozen=True)
class RuntimePaths:
    root: Path
    control: Path
    stop: Path


def runtime_paths() -> RuntimePaths:
    root = Path.home() / ".agy-bridge"
    return RuntimePaths(root, root / "control.sock", root / "stop.sock")


def _uid() -> int:
    return os.getuid()


def _check_length(path: Path) -> None:
    if len(os.fsencode(path)) > MAX_SUN_PATH:
        raise IpcError("runtime_path_too_long", "套接字路径超出系统限制。")


def _stat_runtime_dir(path: Path) -> os.stat_result:
    try:
        info = path.lstat()
    except FileNotFoundError:
        raise IpcError("unavailable", "运行目录不存在。") from None
    except OSError:
        raise IpcError("permission_denied", "无法检查运行目录。") from None
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != _uid()
            or stat.S_IMODE(info.st_mode) != 0o700):
        raise IpcError("permission_denied", "运行目录类型、属主或权限不安全。")
    return info


def _prepare_runtime(path: Path) -> tuple[int, os.stat_result]:
    created = False
    try:
        path.lstat()
    except FileNotFoundError:
        try:
            os.mkdir(path, 0o700)
            created = True
        except FileExistsError:
            pass
        except OSError:
            raise IpcError("permission_denied", "无法创建运行目录。") from None
    if created:
        try:
            os.chmod(path, 0o700)
        except OSError:
            raise IpcError("permission_denied", "无法设置运行目录权限。") from None
    info = _stat_runtime_dir(path)
    try:
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError:
        raise IpcError("permission_denied", "无法打开运行目录。") from None
    try:
        opened = os.fstat(fd)
        if ((opened.st_dev, opened.st_ino) != (info.st_dev, info.st_ino)
                or not stat.S_ISDIR(opened.st_mode) or opened.st_uid != _uid()
                or stat.S_IMODE(opened.st_mode) != 0o700):
            raise IpcError("permission_denied", "运行目录在检查后被替换。")
    except BaseException:
        os.close(fd)
        raise
    return fd, opened


def _check_stale_socket(path: Path) -> bool:
    try:
        info = path.lstat()
    except FileNotFoundError:
        return False
    except OSError:
        raise IpcError("permission_denied", "无法检查遗留套接字。") from None
    if (not stat.S_ISSOCK(info.st_mode) or info.st_uid != _uid()
            or stat.S_IMODE(info.st_mode) != 0o600):
        raise IpcError("permission_denied", "遗留路径不是本用户的安全套接字。")
    return True


def _bind_socket(path: Path) -> tuple[socket.socket, tuple[int, int]]:
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    old_umask = os.umask(0o177)
    try:
        sock.bind(str(path))
    except OSError:
        sock.close()
        raise IpcError("unavailable", "无法绑定运行套接字。") from None
    finally:
        os.umask(old_umask)
    try:
        os.chmod(path, 0o600)
        info = path.lstat()
        if (not stat.S_ISSOCK(info.st_mode) or info.st_uid != _uid()
                or stat.S_IMODE(info.st_mode) != 0o600):
            raise IpcError("permission_denied", "新套接字权限不安全。")
        sock.setblocking(False)
        return sock, (info.st_dev, info.st_ino)
    except BaseException:
        sock.close()
        try:
            path.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def _remove_own_socket(path: Path, identity: tuple[int, int]) -> None:
    try:
        info = path.lstat()
        if (stat.S_ISSOCK(info.st_mode) and info.st_uid == _uid()
                and (info.st_dev, info.st_ino) == identity):
            path.unlink()
    except OSError:
        pass


@contextmanager
def listeners():
    """持有目录锁并绑定占位套接字，按 (stop, control) 产出，退出时只清理自有对象。"""
    paths = runtime_paths()
    _check_length(paths.control)
    _check_length(paths.stop)
    lock_fd = -1
    bound: list[tuple[Path, socket.socket, tuple[int, int]]] = []
    try:
        lock_fd, _ = _prepare_runtime(paths.root)
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise IpcError("instance_locked", "已有 Sidecar 实例运行。") from None
        except OSError:
            raise IpcError("permission_denied", "无法锁定运行目录。") from None
        stale = [path for path in (paths.control, paths.stop) if _check_stale_socket(path)]
        for path in stale:
            try:
                path.unlink()
            except OSError:
                raise IpcError("permission_denied", "无法清理遗留套接字。") from None
        for path in (paths.control, paths.stop):
            sock, identity = _bind_socket(path)
            bound.append((path, sock, identity))
        yield bound[1][1], bound[0][1]
    finally:
        for path, sock, identity in reversed(bound):
            try:
                sock.close()
            except OSError:
                pass
            _remove_own_socket(path, identity)
        if lock_fd >= 0:
            os.close(lock_fd)


@contextmanager
def connect(path: Path, timeout: float):
    paths = runtime_paths()
    target = Path(path)
    _check_length(target)
    _stat_runtime_dir(paths.root)
    try:
        info = target.lstat()
    except FileNotFoundError:
        raise IpcError("unavailable", "Sidecar 套接字不存在。") from None
    except OSError:
        raise IpcError("permission_denied", "无法检查 Sidecar 套接字。") from None
    if (not stat.S_ISSOCK(info.st_mode) or info.st_uid != _uid()
            or stat.S_IMODE(info.st_mode) != 0o600):
        raise IpcError("permission_denied", "套接字类型、属主或权限不安全。")
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    try:
        try:
            sock.connect(str(target))
        except (FileNotFoundError, ConnectionRefusedError):
            raise IpcError("unavailable", "Sidecar 未在监听。") from None
        except PermissionError:
            raise IpcError("permission_denied", "无权连接 Sidecar。") from None
        except (socket.timeout, TimeoutError):
            raise IpcError("transport_error", "连接 Sidecar 超时。") from None
        except OSError as exc:
            code = "unavailable" if exc.errno in (errno.ENOENT, errno.ECONNREFUSED) else "transport_error"
            raise IpcError(code, "无法连接 Sidecar。") from None
        check_peer(sock)
        yield sock
    finally:
        sock.close()


def peer_credentials(sock) -> tuple[int, int, int]:
    try:
        raw = sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("iII"))
        pid, uid, gid = struct.unpack("iII", raw)
    except (OSError, AttributeError, struct.error):
        raise IpcError("permission_denied", "无法核实对端身份。") from None
    return pid, uid, gid


def check_peer(sock, *, expected_uid: int | None = None) -> None:
    _, uid, _ = peer_credentials(sock)
    want = _uid() if expected_uid is None else expected_uid
    if uid != want:
        raise IpcError("permission_denied", "对端 UID 不匹配。")


def _reject_constant(value: str):
    raise ValueError(f"invalid JSON constant: {value}")


def _object_pairs(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError("duplicate JSON key")
        obj[key] = value
    return obj


def parse_json_object(raw: bytes) -> dict:
    try:
        text = raw.decode("utf-8", "strict")
        obj = json.loads(text, object_pairs_hook=_object_pairs, parse_constant=_reject_constant)
    except (UnicodeDecodeError, ValueError, RecursionError):
        raise IpcError("protocol_mismatch", "JSON 数据无效。") from None
    if not isinstance(obj, dict):
        raise IpcError("protocol_mismatch", "JSON 顶层必须是对象。")
    return obj


def encode_frame(obj: dict, max_bytes: int = CONTROL_LIMIT) -> bytes:
    if not isinstance(obj, dict):
        raise IpcError("protocol_mismatch", "JSON 顶层必须是对象。")
    try:
        raw = json.dumps(obj, ensure_ascii=False, allow_nan=False,
                         separators=(",", ":")).encode("utf-8") + b"\n"
    except (TypeError, ValueError, RecursionError):
        raise IpcError("protocol_mismatch", "无法编码 JSON 帧。") from None
    if len(raw) > max_bytes:
        raise IpcError("resource_limit", "JSON 帧超出上限。")
    return raw


async def read_frame(reader: asyncio.StreamReader, max_bytes: int) -> dict:
    buf = bytearray()
    while True:
        chunk = await reader.read(4096)
        if not chunk:
            raise IpcError("transport_error", "连接在完整帧前关闭。")
        newline = chunk.find(b"\n")
        if newline >= 0:
            if len(buf) + newline + 1 > max_bytes:
                raise IpcError("protocol_mismatch", "JSON 帧超出上限。")
            buf.extend(chunk[:newline])
            return parse_json_object(bytes(buf))
        buf.extend(chunk)
        if len(buf) >= max_bytes:
            raise IpcError("protocol_mismatch", "JSON 帧超出上限。")


async def write_frame(writer: asyncio.StreamWriter, obj: dict,
                      max_bytes: int = CONTROL_LIMIT) -> None:
    writer.write(encode_frame(obj, max_bytes))
    await writer.drain()


def send_frame(sock: socket.socket, obj: dict, max_bytes: int = CONTROL_LIMIT) -> None:
    raw = encode_frame(obj, max_bytes)
    try:
        sock.sendall(raw)
    except (socket.timeout, TimeoutError):
        raise IpcError("transport_error", "发送请求超时。") from None
    except OSError:
        raise IpcError("transport_error", "发送请求失败。") from None


def recv_frame(sock: socket.socket, max_bytes: int = CONTROL_LIMIT) -> dict:
    buf = bytearray()
    while True:
        try:
            chunk = sock.recv(4096)
        except (socket.timeout, TimeoutError):
            raise IpcError("transport_error", "等待响应超时。") from None
        except OSError:
            raise IpcError("transport_error", "读取响应失败。") from None
        if not chunk:
            raise IpcError("transport_error", "连接已关闭。")
        newline = chunk.find(b"\n")
        if newline >= 0:
            if len(buf) + newline + 1 > max_bytes:
                raise IpcError("protocol_mismatch", "JSON 帧超出上限。")
            buf.extend(chunk[:newline])
            return parse_json_object(bytes(buf))
        buf.extend(chunk)
        if len(buf) >= max_bytes:
            raise IpcError("protocol_mismatch", "JSON 帧超出上限。")
