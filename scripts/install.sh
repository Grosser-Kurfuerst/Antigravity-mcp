#!/usr/bin/env bash
set -euo pipefail

usage() {
    printf 'usage: %s install|uninstall\n' "$(basename -- "$0")" >&2
}

if [ "$#" -ne 1 ]; then
    usage
    exit 2
fi
case "$1" in
    install|uninstall) ;;
    *) usage; exit 2 ;;
esac

script_dir=$(CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
repo_root=$(CDPATH= cd -- "$script_dir/.." && pwd -P)

if ! command -v python3 >/dev/null 2>&1; then
    printf '错误: 需要 python3 3.11 或更高版本。\n' >&2
    exit 1
fi

exec python3 -I -B - "$1" "$repo_root" <<'PY'
from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import shlex
import shutil
import stat
import sys
import tempfile
import time
from collections.abc import Iterable
from pathlib import Path

ACTION = sys.argv[1]
REPO = Path(sys.argv[2])
PLUGIN_SRC = REPO / "plugin"
WRAPPER_SRC = REPO / "bin" / "agy-bridge"
IDENTITY = "antigravity-bridge\n"
MARKER_NAME = ".agy-bridge-install"
MANIFEST_NAME = ".agy-bridge-files"

# 仅接受代码中显式列出的完整历史布局，不接受任意子集、并集或清单自报路径。
# 旧布局只引用冻结的历史集合，新增模块不得连带改写既有布局。
WHITELIST_BASELINE = frozenset({
    "__main__.py",
    "agentapi.py",
    "cli.py",
    "conversations.py",
    "files.py",
    "hook.py",
    "hooks.json",
    "ipc.py",
    "limits.py",
    "observation.py",
    "observer.py",
    "plugin.json",
    "privacy.py",
    "sidecar.py",
    "sidecars/bridge/sidecar.json",
    "targets.py",
    "tasks.py",
    "transcript.py",
})
WHITELIST_R2 = frozenset({
    "__main__.py",
    "agentapi.py",
    "cli.py",
    "conversations.py",
    "decision.py",
    "evidence.py",
    "files.py",
    "hook.py",
    "hooks.json",
    "ipc.py",
    "limits.py",
    "observer.py",
    "plugin.json",
    "privacy.py",
    "sidecar.py",
    "sidecars/bridge/sidecar.json",
    "targets.py",
    "tasks.py",
    "transcript.py",
})
WHITELIST_R3 = frozenset({
    "__main__.py",
    "agentapi.py",
    "cli.py",
    "conversations.py",
    "decision.py",
    "dispatch.py",
    "evidence.py",
    "files.py",
    "hook.py",
    "hooks.json",
    "ipc.py",
    "limits.py",
    "observer.py",
    "plugin.json",
    "privacy.py",
    "protocol.py",
    "sidecar.py",
    "sidecars/bridge/sidecar.json",
    "targets.py",
    "tasks.py",
    "transcript.py",
})
WHITELIST_M1 = WHITELIST_R3 | {"fulltext.py", "records.py"}
WHITELIST_M2 = WHITELIST_M1 | {"scheduling.py"}
WHITELIST_M3 = WHITELIST_M2 | {"sessions.py"}
WHITELIST_M4 = frozenset({
    "__main__.py",
    "cli.py",
    "hook.py",
    "ipc.py",
    "limits.py",
    "privacy.py",
    "protocol.py",
    "sidecar.py",
    "upstream/__init__.py",
    "upstream/agentapi.py",
    "upstream/conversations.py",
    "upstream/targets.py",
    "runtime/__init__.py",
    "runtime/dispatch.py",
    "runtime/sessions.py",
    "runtime/tasks.py",
    "observation/__init__.py",
    "observation/decision.py",
    "observation/evidence.py",
    "observation/observer.py",
    "observation/scheduling.py",
    "storage/__init__.py",
    "storage/files.py",
    "storage/fulltext.py",
    "storage/records.py",
    "storage/transcript.py",
    "plugin.json",
    "hooks.json",
    "sidecars/bridge/sidecar.json",
})
KNOWN_LAYOUTS = {
    "baseline": WHITELIST_BASELINE,
    "r2": WHITELIST_R2,
    "r3": WHITELIST_R3,
    "m1": WHITELIST_M1,
    "m2": WHITELIST_M2,
    "m3": WHITELIST_M3,
    "m4": WHITELIST_M4,
}
WHITELIST_PLUGIN = sorted(WHITELIST_M4)
MANIFESTS = ("plugin.json", "hooks.json", "sidecars/bridge/sidecar.json")
SHA256_RE = re.compile(r"[0-9a-f]{64}\Z")


def package_dirs(files: Iterable[str]) -> set[str]:
    """按对应版本的白名单推导目录，旧版安装不拥有新版新增的目录。"""
    return {parent.as_posix() for rel in files for parent in Path(rel).parents
            if parent.parts}


def fail(message: str, code: int = 1):
    sys.stderr.write(f"错误: {message}\n")
    raise SystemExit(code)


def info(message: str):
    sys.stdout.write(message + "\n")


def lstat_or_none(path: Path) -> os.stat_result | None:
    try:
        return path.lstat()
    except FileNotFoundError:
        return None
    except OSError:
        fail(f"无法检查路径: {path}")


def home_dir() -> Path:
    if sys.platform != "linux":
        fail("仅支持 Linux。")
    if sys.version_info < (3, 11):
        fail("需要 Python 3.11 或更高版本。")
    raw = os.environ.get("HOME")
    if not raw or "\x00" in raw or not os.path.isabs(raw):
        fail("HOME 必须是绝对路径。")
    home = Path(raw)
    st = lstat_or_none(home)
    if st is None:
        fail("用户目录不存在。")
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        fail("用户目录必须是普通目录。")
    if st.st_uid != os.getuid():
        fail("用户目录不属于当前用户。")
    if not os.access(home, os.W_OK | os.X_OK):
        fail("用户目录不可写。")
    return home


def check_path_components(home: Path, target: Path) -> None:
    try:
        rel = target.relative_to(home)
    except ValueError:
        fail("目标路径超出用户目录。")
    if not rel.parts or ".." in rel.parts:
        fail("目标路径无效。")
    current = home
    for index, part in enumerate(rel.parts):
        current = current / part
        last = index == len(rel.parts) - 1
        st = lstat_or_none(current)
        if st is None:
            break
        if stat.S_ISLNK(st.st_mode):
            fail(f"目标路径包含符号链接，拒绝操作: {current}")
        if st.st_uid != os.getuid():
            fail(f"目标路径不属于当前用户: {current}")
        if not last and not stat.S_ISDIR(st.st_mode):
            fail(f"目标父路径不是目录: {current}")


def nearest_writable_parent(path: Path) -> None:
    current = path
    while True:
        st = lstat_or_none(current)
        if st is not None:
            break
        if current == current.parent:
            fail("无法检查目标父目录。")
        current = current.parent
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        fail("用户目录结构不安全。")
    if st.st_uid != os.getuid():
        fail("目标父目录不属于当前用户。")
    if not os.access(current, os.W_OK | os.X_OK):
        fail("目标父目录不可写。")


def ensure_dir(path: Path) -> list[Path]:
    created: list[Path] = []
    missing: list[Path] = []
    current = path
    while True:
        st = lstat_or_none(current)
        if st is not None:
            break
        if current == current.parent:
            fail(f"无法检查目录: {path}")
        missing.append(current)
        current = current.parent
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        fail(f"目标父路径不是目录: {current}")
    if st.st_uid != os.getuid():
        fail(f"目标父目录不属于当前用户: {current}")
    if not os.access(current, os.W_OK | os.X_OK):
        fail(f"目标父目录不可写: {current}")
    for directory in reversed(missing):
        try:
            directory.mkdir()
        except OSError:
            fail(f"无法创建目录: {directory}")
        created.append(directory)
    return created


def remove_empty(paths: list[Path]) -> None:
    for path in reversed(paths):
        try:
            path.rmdir()
        except OSError:
            pass


def sha256_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def read_regular(path: Path, label: str) -> bytes:
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except OSError:
        fail(f"{label}缺失、为符号链接或不可读。")
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            fail(f"{label}不是普通文件。")
        if st.st_uid != os.getuid():
            fail(f"{label}不属于当前用户。")
        chunks: list[bytes] = []
        while True:
            chunk = os.read(fd, 65536)
            if not chunk:
                break
            chunks.append(chunk)
        return b"".join(chunks)
    except OSError:
        fail(f"{label}不可读。")
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def sha256_regular(path: Path, label: str) -> str:
    return sha256_bytes(read_regular(path, label))


def safe_sha256(path: Path) -> str | None:
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except OSError:
        return None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_uid != os.getuid():
            return None
        digest = hashlib.sha256()
        while True:
            chunk = os.read(fd, 65536)
            if not chunk:
                break
            digest.update(chunk)
        return digest.hexdigest()
    except OSError:
        return None
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def validate_source() -> None:
    src_stat = lstat_or_none(PLUGIN_SRC)
    if (src_stat is None or stat.S_ISLNK(src_stat.st_mode)
            or not stat.S_ISDIR(src_stat.st_mode)):
        fail("源码插件目录不可用。")
    for rel in sorted(package_dirs(WHITELIST_PLUGIN)):
        st = lstat_or_none(PLUGIN_SRC / rel)
        if st is None or not stat.S_ISDIR(st.st_mode):
            fail(f"源码插件子目录缺失或类型异常: {rel}")
    for rel in MANIFESTS:
        path = PLUGIN_SRC / rel
        try:
            raw = read_regular(path, f"源码清单 {rel}")
            json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            fail(f"源码清单无法解析: {rel}")
    try:
        plugin_manifest = json.loads(
            read_regular(PLUGIN_SRC / "plugin.json", "源码 plugin.json").decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        fail("源码 plugin.json 无法解析。")
    if not isinstance(plugin_manifest, dict) or plugin_manifest.get("disabled") is not True:
        fail("源码 plugin.json 必须保持默认停用。")
    for rel in WHITELIST_PLUGIN:
        st = lstat_or_none(PLUGIN_SRC / rel)
        if st is None or stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
            fail(f"源码缺少白名单文件: {rel}")
    wrapper_stat = lstat_or_none(WRAPPER_SRC)
    if (wrapper_stat is None or stat.S_ISLNK(wrapper_stat.st_mode)
            or not stat.S_ISREG(wrapper_stat.st_mode)):
        fail("源码缺少 CLI 包装脚本。")


def _no_duplicate_keys(pairs):
    value = {}
    for key, item in pairs:
        if key in value:
            raise ValueError("duplicate key")
        value[key] = item
    return value


def parse_manifest(manifest_path: Path) -> dict:
    raw = read_regular(manifest_path, "安装文件清单")
    try:
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=_no_duplicate_keys)
    except (UnicodeDecodeError, ValueError):
        fail("安装文件清单无法解析。")
    if not isinstance(value, dict) or set(value) != {"format", "id", "files", "wrapper"}:
        fail("安装文件清单格式无效。")
    if value.get("format") != 1 or value.get("id") != "antigravity-bridge":
        fail("安装文件清单标识不匹配。")
    files = value.get("files")
    wrapper = value.get("wrapper")
    if not isinstance(files, dict) or not isinstance(wrapper, dict):
        fail("安装文件清单格式无效。")
    if set(wrapper) != {"relative", "sha256"}:
        fail("安装文件清单包装入口无效。")
    if wrapper.get("relative") != ".local/bin/agy-bridge":
        fail("安装文件清单包装入口无效。")
    wrapper_digest = wrapper.get("sha256")
    if not isinstance(wrapper_digest, str) or SHA256_RE.fullmatch(wrapper_digest) is None:
        fail("安装文件清单包装入口无效。")
    files_set = set(files)
    layout = None
    for name, expected in KNOWN_LAYOUTS.items():
        if files_set == expected:
            layout = name
            break
    if layout is None:
        fail("安装文件清单包含额外或缺失文件，拒绝操作。")
    cleaned: dict[str, str] = {}
    for rel, digest in files.items():
        if (not isinstance(rel, str) or rel not in KNOWN_LAYOUTS[layout]
                or not isinstance(digest, str) or SHA256_RE.fullmatch(digest) is None):
            fail("安装文件清单包含无效路径或摘要。")
        cleaned[rel] = digest
    return {"files": cleaned, "wrapper": {"relative": ".local/bin/agy-bridge",
                                           "sha256": wrapper_digest},
            "layout": layout}


def verify_plugin_file_disabled(plugin_dir: Path) -> None:
    raw = read_regular(plugin_dir / "plugin.json", "已安装 plugin.json")
    try:
        manifest = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        fail("无法读取已安装 plugin.json，拒绝操作。")
    if not isinstance(manifest, dict) or manifest.get("disabled") is not True:
        fail("已安装 plugin.json 的 disabled 字段不是 true。"
             "disabled: true 只是安装默认值，不能代表 App 中的实时启用状态；"
             "请先在 App 插件管理中手动停用插件并确认实例已停止后再继续。")


def inspect_plugin_tree(plugin_dir: Path) -> tuple[set[str], set[str]]:
    dirs: set[str] = set()
    files: set[str] = set()
    stack: list[tuple[Path, tuple[str, ...]]] = [(plugin_dir, ())]
    while stack:
        directory, rel_parts = stack.pop()
        st = lstat_or_none(directory)
        label = "/".join(rel_parts) or "."
        if st is None or stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
            fail(f"插件目录类型异常或包含符号链接: {label}")
        if st.st_uid != os.getuid():
            fail(f"插件目录不属于当前用户: {label}")
        try:
            entries = list(os.scandir(directory))
        except OSError:
            fail(f"无法检查插件目录: {label}")
        for entry in entries:
            child = Path(entry.path)
            rel = "/".join((*rel_parts, entry.name))
            child_st = lstat_or_none(child)
            if child_st is None:
                continue
            if stat.S_ISLNK(child_st.st_mode):
                fail(f"插件目录包含符号链接，拒绝操作: {rel}")
            if child_st.st_uid != os.getuid():
                fail(f"插件目录项不属于当前用户: {rel}")
            if stat.S_ISDIR(child_st.st_mode):
                dirs.add(rel)
                stack.append((child, (*rel_parts, entry.name)))
            elif stat.S_ISREG(child_st.st_mode):
                files.add(rel)
            else:
                fail(f"插件目录包含异常文件类型: {rel}")
    return dirs, files


def validate_installed_tree_for_upgrade(plugin_dir: Path, manifest: dict) -> None:
    dirs, files = inspect_plugin_tree(plugin_dir)
    expected_dirs = package_dirs(manifest["files"])
    if dirs != expected_dirs:
        if dirs - expected_dirs:
            fail("已安装插件目录包含非本项目子目录，拒绝覆盖。")
        fail("已安装插件目录缺少必需子目录，拒绝覆盖。")
    expected_files = set(manifest["files"]) | {MARKER_NAME, MANIFEST_NAME}
    if files != expected_files:
        if files - expected_files:
            fail("已安装插件目录包含非本项目文件，拒绝覆盖。")
        fail("已安装插件目录文件缺失，拒绝覆盖。")
    for rel, digest in manifest["files"].items():
        if sha256_regular(plugin_dir / rel, f"已安装文件 {rel}") != digest:
            fail(f"已安装文件被本地修改: {rel}")


def validate_existing_install(home: Path, plugin_dir: Path, wrapper: Path) -> dict | None:
    plugin_st = lstat_or_none(plugin_dir)
    wrapper_st = lstat_or_none(wrapper)
    if plugin_st is None:
        if wrapper_st is not None:
            fail("已有同名 CLI 入口，但没有可核实的安装标识、清单和文件，拒绝覆盖。")
        return None
    if stat.S_ISLNK(plugin_st.st_mode):
        fail("目标插件路径是符号链接，拒绝操作。")
    if not stat.S_ISDIR(plugin_st.st_mode):
        fail("目标插件路径与现有文件冲突。")
    if plugin_st.st_uid != os.getuid():
        fail("目标插件目录不属于当前用户。")
    try:
        entries = list(os.scandir(plugin_dir))
    except OSError:
        fail("无法检查现有插件目录。")
    marker = plugin_dir / MARKER_NAME
    marker_st = lstat_or_none(marker)
    if marker_st is None:
        if entries:
            fail("目标插件目录已有非本项目文件，拒绝覆盖。")
        if wrapper_st is not None:
            fail("已有同名 CLI 入口，但没有可核实的安装标识、清单和文件，拒绝覆盖。")
        return None
    raw_marker = read_regular(marker, "安装标识")
    try:
        identity = raw_marker.decode("utf-8")
    except UnicodeDecodeError:
        fail("安装标识不可读，拒绝覆盖。")
    if identity != IDENTITY:
        fail("安装标识不匹配，拒绝覆盖。")
    manifest = parse_manifest(plugin_dir / MANIFEST_NAME)
    validate_installed_tree_for_upgrade(plugin_dir, manifest)
    if wrapper_st is None:
        fail("已安装 CLI 包装脚本缺失，拒绝覆盖。")
    if stat.S_ISLNK(wrapper_st.st_mode) or not stat.S_ISREG(wrapper_st.st_mode):
        fail("已安装 CLI 包装脚本类型异常，拒绝覆盖。")
    if wrapper_st.st_uid != os.getuid():
        fail("已安装 CLI 包装脚本不属于当前用户，拒绝覆盖。")
    if sha256_regular(wrapper, "已安装 CLI 包装脚本") != manifest["wrapper"]["sha256"]:
        fail("已安装 CLI 包装脚本被本地修改，拒绝覆盖。")
    verify_plugin_file_disabled(plugin_dir)
    return manifest


def validate_existing_for_uninstall(plugin_dir: Path, wrapper: Path) -> dict | None:
    marker = plugin_dir / MARKER_NAME
    marker_st = lstat_or_none(marker)
    if marker_st is None:
        info("未发现本项目的安装标识，保留现有文件。")
        return None
    raw_marker = read_regular(marker, "安装标识")
    try:
        identity = raw_marker.decode("utf-8")
    except UnicodeDecodeError:
        fail("安装标识不可读，拒绝卸载。")
    if identity != IDENTITY:
        fail("安装标识不匹配，拒绝卸载。")
    manifest = parse_manifest(plugin_dir / MANIFEST_NAME)
    inspect_plugin_tree(plugin_dir)
    for rel in manifest["files"]:
        parts = Path(rel).parts
        current = plugin_dir
        missing_parent = False
        for part in parts[:-1]:
            current = current / part
            st = lstat_or_none(current)
            if st is None:
                missing_parent = True
                break
            if stat.S_ISDIR(st.st_mode) is False:
                fail(f"已安装清单路径组件类型异常，拒绝卸载: {rel}")
        if missing_parent:
            continue
        leaf_st = lstat_or_none(plugin_dir / rel)
        if leaf_st is not None and not stat.S_ISREG(leaf_st.st_mode):
            fail(f"已安装清单目标类型异常，拒绝卸载: {rel}")
    wrapper_st = lstat_or_none(wrapper)
    if wrapper_st is not None:
        if stat.S_ISLNK(wrapper_st.st_mode) or not stat.S_ISREG(wrapper_st.st_mode):
            fail("CLI 入口类型异常，拒绝卸载。")
        if wrapper_st.st_uid != os.getuid():
            fail("CLI 入口不属于当前用户，拒绝卸载。")
    verify_plugin_file_disabled(plugin_dir)
    return manifest


class RuntimeLock:
    def __init__(self, home: Path):
        self.runtime = home / ".agy-bridge"
        self.fd: int | None = None

    def __enter__(self):
        st = lstat_or_none(self.runtime)
        if st is None:
            return self
        if stat.S_ISLNK(st.st_mode):
            fail("运行目录是符号链接，拒绝操作。")
        if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.getuid():
            fail("运行目录不安全，拒绝操作。")
        try:
            fd = os.open(self.runtime, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        except OSError:
            fail("无法打开运行目录。")
        try:
            opened = os.fstat(fd)
            if ((opened.st_dev, opened.st_ino) != (st.st_dev, st.st_ino)
                    or not stat.S_ISDIR(opened.st_mode)
                    or opened.st_uid != os.getuid()):
                raise OSError
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            try:
                os.close(fd)
            except OSError:
                pass
            fail("Sidecar 仍在运行，请先停止插件或实例。")
        except OSError:
            try:
                os.close(fd)
            except OSError:
                pass
            fail("无法锁定运行目录。")
        self.fd = fd
        return self

    def __exit__(self, exc_type, exc, tb):
        if self.fd is not None:
            try:
                os.close(self.fd)
            except OSError:
                pass
            self.fd = None
        return False


def build_wrapper(home: Path) -> bytes:
    plugin_dir = home / ".gemini" / "config" / "plugins" / "antigravity-bridge"
    q_home = shlex.quote(str(home))
    q_uid = shlex.quote(str(os.getuid()))
    q_plugin = shlex.quote(str(plugin_dir))
    lines = [
        "#!/bin/sh",
        "set -eu",
        f'if [ "${{HOME:-}}" != {q_home} ]; then',
        "    printf '%s\\n' 'agy-bridge: HOME 与安装时不一致，拒绝运行。' >&2",
        "    exit 4",
        "fi",
        f'if [ "$(id -u)" != {q_uid} ]; then',
        "    printf '%s\\n' 'agy-bridge: 当前用户与安装时不一致，拒绝运行。' >&2",
        "    exit 4",
        "fi",
        f'exec python3 -I -B {q_plugin} cli "$@"',
        "",
    ]
    return "\n".join(lines).encode("utf-8", "surrogateescape")


def build_stage(home: Path, plugin_parent: Path, wrapper_parent: Path):
    try:
        stage_dir = Path(tempfile.mkdtemp(prefix=".agy-bridge-stage-", dir=str(plugin_parent)))
    except OSError:
        fail("无法创建插件临时目录。")
    stage_wrapper: Path | None = None
    try:
        files: dict[str, str] = {}
        for rel in WHITELIST_PLUGIN:
            raw = read_regular(PLUGIN_SRC / rel, f"源码文件 {rel}")
            target = stage_dir / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(raw)
            os.chmod(target, 0o644)
            files[rel] = sha256_bytes(raw)
        wrapper_raw = build_wrapper(home)
        fd, wrapper_name = tempfile.mkstemp(prefix=".agy-bridge-stage-", dir=str(wrapper_parent))
        os.close(fd)
        stage_wrapper = Path(wrapper_name)
        stage_wrapper.write_bytes(wrapper_raw)
        os.chmod(stage_wrapper, 0o755)
        wrapper_digest = sha256_bytes(wrapper_raw)
        (stage_dir / MARKER_NAME).write_text(IDENTITY, encoding="utf-8")
        os.chmod(stage_dir / MARKER_NAME, 0o644)
        manifest = {
            "format": 1,
            "id": "antigravity-bridge",
            "files": files,
            "wrapper": {"relative": ".local/bin/agy-bridge", "sha256": wrapper_digest},
        }
        (stage_dir / MANIFEST_NAME).write_text(
            json.dumps(manifest, ensure_ascii=False, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        os.chmod(stage_dir / MANIFEST_NAME, 0o644)
        return stage_dir, stage_wrapper
    except BaseException:
        shutil.rmtree(stage_dir, ignore_errors=True)
        if stage_wrapper is not None:
            try:
                stage_wrapper.unlink(missing_ok=True)
            except OSError:
                pass
        raise


def cleanup_stage(stage_dir: Path | None, stage_wrapper: Path | None) -> None:
    if stage_dir is not None:
        shutil.rmtree(stage_dir, ignore_errors=True)
    if stage_wrapper is not None:
        try:
            stage_wrapper.unlink(missing_ok=True)
        except OSError:
            pass


def install() -> int:
    home = home_dir()
    validate_source()
    plugin_parent = home / ".gemini" / "config" / "plugins"
    plugin_dir = plugin_parent / "antigravity-bridge"
    wrapper_parent = home / ".local" / "bin"
    wrapper = wrapper_parent / "agy-bridge"
    for target in (plugin_dir, wrapper):
        check_path_components(home, target)
        nearest_writable_parent(target.parent)
    created_dirs: list[Path] = []
    stage_dir: Path | None = None
    stage_wrapper: Path | None = None
    backup_plugin: Path | None = None
    backup_wrapper: Path | None = None
    moved_old_plugin = False
    moved_old_wrapper = False
    installed_new_plugin = False
    installed_new_wrapper = False
    try:
        with RuntimeLock(home):
            for target in (plugin_dir, wrapper):
                check_path_components(home, target)
                nearest_writable_parent(target.parent)
            validate_existing_install(home, plugin_dir, wrapper)
            created_dirs += ensure_dir(plugin_parent)
            created_dirs += ensure_dir(wrapper_parent)
            stage_dir, stage_wrapper = build_stage(home, plugin_parent, wrapper_parent)
            backup_plugin = plugin_parent / f".antigravity-bridge.bak.{os.getpid()}.{time.time_ns()}"
            backup_wrapper = wrapper_parent / f".agy-bridge.bak.{os.getpid()}.{time.time_ns()}"
            try:
                if lstat_or_none(plugin_dir) is not None:
                    os.rename(plugin_dir, backup_plugin)
                    moved_old_plugin = True
                if lstat_or_none(wrapper) is not None:
                    os.rename(wrapper, backup_wrapper)
                    moved_old_wrapper = True
                os.rename(stage_dir, plugin_dir)
                installed_new_plugin = True
                stage_dir = None
                os.replace(stage_wrapper, wrapper)
                installed_new_wrapper = True
                stage_wrapper = None
            except BaseException:
                restore_failures: list[str] = []
                if installed_new_wrapper and lstat_or_none(wrapper) is not None:
                    try:
                        wrapper.unlink()
                    except OSError:
                        restore_failures.append("移除新入口")
                if installed_new_plugin and lstat_or_none(plugin_dir) is not None:
                    try:
                        shutil.rmtree(plugin_dir)
                    except OSError:
                        restore_failures.append("移除新插件")
                if (moved_old_wrapper and backup_wrapper is not None
                        and lstat_or_none(backup_wrapper) is not None):
                    try:
                        os.rename(backup_wrapper, wrapper)
                        moved_old_wrapper = False
                    except OSError:
                        restore_failures.append("恢复旧入口")
                if (moved_old_plugin and backup_plugin is not None
                        and lstat_or_none(backup_plugin) is not None):
                    try:
                        os.rename(backup_plugin, plugin_dir)
                        moved_old_plugin = False
                    except OSError:
                        restore_failures.append("恢复旧插件")
                if restore_failures:
                    sys.stderr.write(
                        "错误: 安装失败，且恢复原版本未完成（"
                        + "、".join(dict.fromkeys(restore_failures))
                        + "）；已保留原版本的可恢复副本。\n")
                    raise SystemExit(1)
                raise
            if backup_plugin is not None and lstat_or_none(backup_plugin) is not None:
                shutil.rmtree(backup_plugin, ignore_errors=True)
            if backup_wrapper is not None and lstat_or_none(backup_wrapper) is not None:
                try:
                    backup_wrapper.unlink()
                except OSError:
                    pass
            backup_plugin = None
            backup_wrapper = None
    except SystemExit:
        cleanup_stage(stage_dir, stage_wrapper)
        remove_empty(created_dirs)
        raise
    except Exception as exc:
        cleanup_stage(stage_dir, stage_wrapper)
        remove_empty(created_dirs)
        fail(f"安装失败，已保留原版本: {type(exc).__name__}")
    info(f"已安装 antigravity-bridge 到 {plugin_dir}")
    info(f"CLI 入口: {wrapper}")
    info("安装后保持默认停用（disabled: true）；请在 App 插件管理中审阅并启用全局插件及其 Sidecar。")
    info("注意：disabled: true 仅是默认值，不能代表 App 实时启用状态；升级或卸载前须先在 App 插件管理中手动停用并确认实例已停止。")
    return 0


def unlink_regular_owned(path: Path) -> None:
    st = lstat_or_none(path)
    if (st is not None and not stat.S_ISLNK(st.st_mode)
            and stat.S_ISREG(st.st_mode) and st.st_uid == os.getuid()):
        try:
            path.unlink()
        except OSError:
            pass


def uninstall() -> int:
    home = home_dir()
    plugin_parent = home / ".gemini" / "config" / "plugins"
    plugin_dir = plugin_parent / "antigravity-bridge"
    wrapper_parent = home / ".local" / "bin"
    wrapper = wrapper_parent / "agy-bridge"
    runtime = home / ".agy-bridge"
    for target in (plugin_dir, wrapper):
        check_path_components(home, target)
    with RuntimeLock(home):
        for target in (plugin_dir, wrapper):
            check_path_components(home, target)
        plugin_st = lstat_or_none(plugin_dir)
        if plugin_st is None:
            info("未发现已安装的 antigravity-bridge，无需卸载。")
            return 0
        if stat.S_ISLNK(plugin_st.st_mode):
            fail("目标插件路径是符号链接，拒绝卸载。")
        if not stat.S_ISDIR(plugin_st.st_mode):
            fail("目标插件路径类型异常，拒绝卸载。")
        if plugin_st.st_uid != os.getuid():
            fail("目标插件目录不属于当前用户，拒绝卸载。")
        manifest = validate_existing_for_uninstall(plugin_dir, wrapper)
        if manifest is None:
            return 0
        runtime_st = lstat_or_none(runtime)
        if (runtime_st is not None and not stat.S_ISLNK(runtime_st.st_mode)
                and stat.S_ISDIR(runtime_st.st_mode)
                and runtime_st.st_uid == os.getuid()):
            for name in ("control.sock", "stop.sock"):
                path = runtime / name
                st = lstat_or_none(path)
                if st is None:
                    continue
                if (stat.S_ISSOCK(st.st_mode) and st.st_uid == os.getuid()
                        and stat.S_IMODE(st.st_mode) == 0o600):
                    try:
                        path.unlink()
                    except OSError:
                        pass
        for rel, digest in manifest["files"].items():
            path = plugin_dir / rel
            st = lstat_or_none(path)
            if st is None or stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
                continue
            if st.st_uid != os.getuid():
                continue
            if safe_sha256(path) == digest:
                try:
                    path.unlink()
                except OSError:
                    pass
        if safe_sha256(wrapper) == manifest["wrapper"]["sha256"]:
            try:
                wrapper.unlink()
            except OSError:
                pass
        unlink_regular_owned(plugin_dir / MARKER_NAME)
        unlink_regular_owned(plugin_dir / MANIFEST_NAME)
        for rel_dir in sorted(package_dirs(manifest["files"]), reverse=True):
            path = plugin_dir / rel_dir
            st = lstat_or_none(path)
            if (st is not None and not stat.S_ISLNK(st.st_mode)
                    and stat.S_ISDIR(st.st_mode) and st.st_uid == os.getuid()):
                try:
                    path.rmdir()
                except OSError:
                    pass
        try:
            plugin_dir.rmdir()
        except OSError:
            pass
        runtime_st = lstat_or_none(runtime)
        if (runtime_st is not None and not stat.S_ISLNK(runtime_st.st_mode)
                and stat.S_ISDIR(runtime_st.st_mode)
                and runtime_st.st_uid == os.getuid()):
            try:
                runtime.rmdir()
            except OSError:
                pass
    info("已卸载 antigravity-bridge；用户修改及无关文件已保留。")
    info("注意：卸载前须先在 App 插件管理中手动停用并确认实例已停止；"
         "脚本对 plugin.json 的 disabled 字段仅按默认值核对，不能检测实时启用状态。")
    return 0


if ACTION == "install":
    raise SystemExit(install())
else:
    raise SystemExit(uninstall())
PY
