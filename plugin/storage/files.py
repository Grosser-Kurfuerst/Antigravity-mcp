"""受信任用户数据根下的只读普通文件访问，拒绝链接、越界与属主异常。"""

from __future__ import annotations

import os
import stat
from pathlib import Path


def owner_ok(info: os.stat_result) -> bool:
    return info.st_uid == os.getuid()


def open_relative(path: Path, root: Path, *, directory: bool = False) -> int | None:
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
    if not stat.S_ISDIR(root_info.st_mode) or not owner_ok(root_info):
        return None
    current = root
    for part in relative.parts[:-1]:
        current = current / part
        try:
            info = current.lstat()
        except OSError:
            return None
        if not stat.S_ISDIR(info.st_mode) or not owner_ok(info):
            return None
    final = current / relative.parts[-1]
    try:
        info = final.lstat()
    except OSError:
        return None
    if directory:
        if not stat.S_ISDIR(info.st_mode) or not owner_ok(info):
            return None
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    else:
        if not stat.S_ISREG(info.st_mode) or not owner_ok(info):
            return None
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    try:
        fd = os.open(final, flags)
    except OSError:
        return None
    try:
        opened = os.fstat(fd)
        if ((opened.st_dev, opened.st_ino) != (info.st_dev, info.st_ino)
                or not owner_ok(opened)
                or (directory and not stat.S_ISDIR(opened.st_mode))
                or (not directory and not stat.S_ISREG(opened.st_mode))):
            os.close(fd)
            return None
    except Exception:
        os.close(fd)
        return None
    return fd


def read_file(path: Path, root: Path, max_bytes: int | None = None) -> bytes | None:
    fd = open_relative(path, root, directory=False)
    if fd is None:
        return None
    try:
        data = bytearray()
        limit = max_bytes
        while True:
            want = 65536 if limit is None else min(65536, limit + 1 - len(data))
            if want <= 0:
                return None
            chunk = os.read(fd, want)
            if not chunk:
                break
            data.extend(chunk)
            if limit is not None and len(data) > limit:
                return None
        return bytes(data)
    except OSError:
        return None
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def accessible(path: Path, root: Path) -> bool:
    fd = open_relative(path, root, directory=False)
    if fd is None:
        return False
    try:
        os.close(fd)
    except OSError:
        pass
    return True


def list_dir(path: Path, root: Path) -> list[str] | None:
    fd = open_relative(path, root, directory=True)
    if fd is None:
        return None
    try:
        return sorted(os.listdir(fd))
    except OSError:
        return None
    finally:
        try:
            os.close(fd)
        except OSError:
            pass
