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

exec python3 - "$1" "$repo_root" <<'PY'
from __future__ import annotations

import fcntl
import hashlib
import json
import os
import shutil
import stat
import sys
import tempfile
import time
from pathlib import Path

ACTION = sys.argv[1]
REPO = Path(sys.argv[2])
PLUGIN_SRC = REPO / "plugin"
WRAPPER_SRC = REPO / "bin" / "agy-bridge"
IDENTITY = "antigravity-bridge\n"
MARKER_NAME = ".agy-bridge-install"
MANIFEST_NAME = ".agy-bridge-files"

WHITELIST_PLUGIN = [
    "__main__.py",
    "agentapi.py",
    "cli.py",
    "conversations.py",
    "files.py",
    "hook.py",
    "ipc.py",
    "limits.py",
    "observation.py",
    "observer.py",
    "privacy.py",
    "sidecar.py",
    "targets.py",
    "tasks.py",
    "transcript.py",
    "plugin.json",
    "hooks.json",
    "sidecars/bridge/sidecar.json",
]
MANIFESTS = ("plugin.json", "hooks.json", "sidecars/bridge/sidecar.json")


def fail(message: str, code: int = 1):
    sys.stderr.write(f"错误: {message}\n")
    raise SystemExit(code)


def info(message: str):
    sys.stdout.write(message + "\n")


def home_dir() -> Path:
    if sys.platform != "linux":
        fail("仅支持 Linux。")
    if sys.version_info < (3, 11):
        fail("需要 Python 3.11 或更高版本。")
    raw = os.environ.get("HOME")
    if not raw:
        fail("HOME 未设置。")
    home = Path(raw)
    try:
        info_stat = home.lstat()
    except OSError:
        fail("用户目录不存在。")
    if stat.S_ISLNK(info_stat.st_mode) or not stat.S_ISDIR(info_stat.st_mode):
        fail("用户目录必须是普通目录。")
    if not os.access(home, os.W_OK | os.X_OK):
        fail("用户目录不可写。")
    return home


def check_no_symlink_components(home: Path, target: Path) -> None:
    try:
        rel = target.relative_to(home)
    except ValueError:
        fail("目标路径超出用户目录。")
    current = home
    parts = rel.parts
    for index, part in enumerate(parts):
        current = current / part
        try:
            st = current.lstat()
        except FileNotFoundError:
            continue
        except OSError:
            fail(f"无法检查目标路径: {current}")
        if stat.S_ISLNK(st.st_mode):
            fail(f"目标路径包含符号链接，拒绝操作: {current}")
        if index < len(parts) - 1 and not stat.S_ISDIR(st.st_mode):
            fail(f"目标父路径不是目录: {current}")


def nearest_writable_parent(path: Path) -> None:
    current = path
    while not current.exists() and current != current.parent:
        if current.is_symlink():
            fail(f"目标路径包含符号链接: {current}")
        current = current.parent
    try:
        st = current.lstat()
    except OSError:
        fail("无法检查用户目录。")
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        fail("用户目录结构不安全。")
    if not os.access(current, os.W_OK | os.X_OK):
        fail("目标父目录不可写。")


def ensure_dir(path: Path) -> list[Path]:
    created: list[Path] = []
    missing: list[Path] = []
    current = path
    while not current.exists():
        if current.is_symlink():
            fail(f"目标路径包含符号链接: {current}")
        missing.append(current)
        current = current.parent
    if current.is_symlink() or not current.is_dir():
        fail(f"目标父路径不是目录: {current}")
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


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as stream:
        while True:
            chunk = stream.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def validate_source() -> None:
    if not PLUGIN_SRC.is_dir() or PLUGIN_SRC.is_symlink():
        fail("源码插件目录不可用。")
    for rel in MANIFESTS:
        path = PLUGIN_SRC / rel
        if path.is_symlink() or not path.is_file():
            fail(f"源码清单缺失: {rel}")
        try:
            json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, ValueError):
            fail(f"源码清单无法解析: {rel}")
    try:
        plugin_manifest = json.loads((PLUGIN_SRC / "plugin.json").read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, ValueError):
        fail("源码 plugin.json 无法解析。")
    if not isinstance(plugin_manifest, dict) or plugin_manifest.get("disabled") is not True:
        fail("源码 plugin.json 必须保持默认停用。")
    for rel in WHITELIST_PLUGIN:
        path = PLUGIN_SRC / rel
        if path.is_symlink() or not path.is_file():
            fail(f"源码缺少白名单文件: {rel}")
    if WRAPPER_SRC.is_symlink() or not WRAPPER_SRC.is_file():
        fail("源码缺少 CLI 包装脚本。")


def parse_manifest(path: Path) -> dict:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, ValueError):
        fail("安装文件清单无法解析。")
    if (not isinstance(value, dict) or value.get("format") != 1
            or value.get("id") != "antigravity-bridge"):
        fail("安装文件清单标识不匹配。")
    files = value.get("files")
    wrapper = value.get("wrapper")
    if not isinstance(files, dict) or not isinstance(wrapper, dict):
        fail("安装文件清单格式无效。")
    if wrapper.get("relative") != ".local/bin/agy-bridge" or not isinstance(wrapper.get("sha256"), str):
        fail("安装文件清单包装入口无效。")
    cleaned: dict[str, str] = {}
    for rel, digest in files.items():
        if (not isinstance(rel, str) or not rel or rel.startswith("/")
                or ".." in Path(rel).parts or rel in (MARKER_NAME, MANIFEST_NAME)
                or not isinstance(digest, str) or len(digest) != 64):
            fail("安装文件清单包含无效路径。")
        cleaned[rel] = digest
    for required in ("plugin.json", "hooks.json", "sidecars/bridge/sidecar.json"):
        if required not in cleaned:
            fail("安装文件清单缺少必需文件。")
    return {"files": cleaned, "wrapper": wrapper}


def verify_plugin_disabled(plugin_dir: Path) -> None:
    try:
        manifest = json.loads((plugin_dir / "plugin.json").read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, ValueError):
        fail("无法读取已安装 plugin.json，拒绝操作。")
    if not isinstance(manifest, dict) or manifest.get("disabled") is not True:
        fail("插件尚未停用，请先在 App 插件管理中停用后再继续。")


def validate_existing_install(home: Path, plugin_dir: Path, wrapper: Path) -> dict | None:
    marker = plugin_dir / MARKER_NAME
    manifest_path = plugin_dir / MANIFEST_NAME
    try:
        entries = list(plugin_dir.iterdir())
    except OSError:
        fail("无法检查现有插件目录。")
    if not marker.exists():
        if entries:
            fail("目标插件目录已有非本项目文件，拒绝覆盖。")
        return None
    if marker.is_symlink() or not marker.is_file():
        fail("安装标识类型异常，拒绝覆盖。")
    try:
        if marker.read_text(encoding="utf-8") != IDENTITY:
            fail("安装标识不匹配，拒绝覆盖。")
    except (OSError, UnicodeDecodeError):
        fail("安装标识不可读，拒绝覆盖。")
    if manifest_path.is_symlink() or not manifest_path.is_file():
        fail("安装文件清单缺失或类型异常。")
    manifest = parse_manifest(manifest_path)
    for rel, digest in manifest["files"].items():
        path = plugin_dir / rel
        if path.is_symlink() or not path.is_file():
            fail(f"已安装文件缺失或被改动: {rel}")
        try:
            if sha256_file(path) != digest:
                fail(f"已安装文件被本地修改: {rel}")
        except OSError:
            fail(f"已安装文件不可读: {rel}")
    actual: set[str] = set()
    for root, dirs, files in os.walk(plugin_dir):
        root_path = Path(root)
        for name in dirs:
            if (root_path / name).is_symlink():
                fail("已安装插件目录包含符号链接。")
        for name in files:
            path = root_path / name
            rel = path.relative_to(plugin_dir).as_posix()
            if rel in (MARKER_NAME, MANIFEST_NAME):
                continue
            if path.is_symlink() or not path.is_file():
                fail(f"已安装目录包含异常文件: {rel}")
            actual.add(rel)
    if actual != set(manifest["files"]):
        fail("已安装插件目录包含非本项目文件，拒绝覆盖。")
    wrapper_digest = manifest["wrapper"]["sha256"]
    if wrapper.is_symlink() or not wrapper.is_file():
        fail("已安装 CLI 包装脚本缺失或类型异常。")
    try:
        if sha256_file(wrapper) != wrapper_digest:
            fail("已安装 CLI 包装脚本被本地修改。")
    except OSError:
        fail("已安装 CLI 包装脚本不可读。")
    verify_plugin_disabled(plugin_dir)
    return manifest


class RuntimeLock:
    def __init__(self, home: Path):
        self.runtime = home / ".agy-bridge"
        self.fd: int | None = None

    def __enter__(self):
        if not self.runtime.exists() and not self.runtime.is_symlink():
            return self
        if self.runtime.is_symlink():
            fail("运行目录是符号链接，拒绝操作。")
        try:
            st = self.runtime.lstat()
        except OSError:
            fail("无法检查运行目录。")
        if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.getuid():
            fail("运行目录不安全，拒绝操作。")
        try:
            self.fd = os.open(self.runtime, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            fcntl.flock(self.fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            if self.fd is not None:
                os.close(self.fd)
                self.fd = None
            fail("Sidecar 仍在运行，请先停止插件或实例。")
        except OSError:
            if self.fd is not None:
                os.close(self.fd)
                self.fd = None
            fail("无法锁定运行目录。")
        return self

    def fd_close(self):
        if self.fd is not None:
            try:
                os.close(self.fd)
            except OSError:
                pass
            self.fd = None

    def __exit__(self, exc_type, exc, tb):
        self.fd_close()
        return False


def build_stage(plugin_parent: Path, wrapper_parent: Path):
    try:
        stage_dir = Path(tempfile.mkdtemp(prefix=".agy-bridge-stage-", dir=str(plugin_parent)))
    except OSError:
        fail("无法创建插件临时目录。")
    stage_wrapper: Path | None = None
    try:
        files: dict[str, str] = {}
        for rel in WHITELIST_PLUGIN:
            source = PLUGIN_SRC / rel
            target = stage_dir / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            raw = source.read_bytes()
            target.write_bytes(raw)
            os.chmod(target, 0o644)
            files[rel] = sha256_bytes(raw)
        wrapper_raw = WRAPPER_SRC.read_bytes()
        fd, wrapper_name = tempfile.mkstemp(prefix=".agy-bridge-stage-", dir=str(wrapper_parent))
        os.close(fd)
        stage_wrapper = Path(wrapper_name)
        stage_wrapper.write_bytes(wrapper_raw)
        os.chmod(stage_wrapper, 0o755)
        wrapper_digest = sha256_bytes(wrapper_raw)
        (stage_dir / MARKER_NAME).write_text(IDENTITY, encoding="utf-8")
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
        return stage_dir, stage_wrapper
    except BaseException:
        shutil.rmtree(stage_dir, ignore_errors=True)
        if stage_wrapper is not None:
            try:
                stage_wrapper.unlink(missing_ok=True)
            except OSError:
                pass
        raise


def install() -> int:
    home = home_dir()
    validate_source()
    plugin_parent = home / ".gemini" / "config" / "plugins"
    plugin_dir = plugin_parent / "antigravity-bridge"
    wrapper_parent = home / ".local" / "bin"
    wrapper = wrapper_parent / "agy-bridge"
    for target in (plugin_dir, wrapper):
        check_no_symlink_components(home, target)
        nearest_writable_parent(target.parent)
    # 正式切换前检查已有安装与停用状态；不覆盖非本项目或本地修改。
    if plugin_dir.exists():
        if plugin_dir.is_symlink() or not plugin_dir.is_dir():
            fail("目标插件路径与现有文件冲突。")
        validate_existing_install(home, plugin_dir, wrapper)
    if wrapper.exists() or wrapper.is_symlink():
        if wrapper.is_symlink():
            fail("CLI 入口是符号链接，拒绝覆盖。")
        if not wrapper.is_file():
            fail("CLI 入口与现有路径冲突。")
        if not plugin_dir.exists():
            fail("已有其他同名文件占用 CLI 入口，拒绝覆盖。")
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
            created_dirs += ensure_dir(plugin_parent)
            created_dirs += ensure_dir(wrapper_parent)
            stage_dir, stage_wrapper = build_stage(plugin_parent, wrapper_parent)
            backup_plugin = plugin_parent / f".antigravity-bridge.bak.{os.getpid()}.{time.time_ns()}"
            backup_wrapper = wrapper_parent / f".agy-bridge.bak.{os.getpid()}.{time.time_ns()}"
            try:
                if plugin_dir.exists():
                    os.rename(plugin_dir, backup_plugin)
                    moved_old_plugin = True
                if wrapper.exists():
                    os.rename(wrapper, backup_wrapper)
                    moved_old_wrapper = True
                os.rename(stage_dir, plugin_dir)
                installed_new_plugin = True
                stage_dir = None
                os.replace(stage_wrapper, wrapper)
                installed_new_wrapper = True
                stage_wrapper = None
            except BaseException:
                if installed_new_wrapper and wrapper.exists():
                    try:
                        wrapper.unlink()
                    except OSError:
                        pass
                if installed_new_plugin and plugin_dir.exists():
                    shutil.rmtree(plugin_dir, ignore_errors=True)
                if moved_old_wrapper and backup_wrapper is not None and backup_wrapper.exists():
                    try:
                        os.rename(backup_wrapper, wrapper)
                    except OSError:
                        pass
                if moved_old_plugin and backup_plugin is not None and backup_plugin.exists():
                    try:
                        os.rename(backup_plugin, plugin_dir)
                    except OSError:
                        pass
                raise
            # 切换成功后清理旧包备份。
            if backup_plugin is not None and backup_plugin.exists():
                shutil.rmtree(backup_plugin, ignore_errors=True)
            if backup_wrapper is not None and backup_wrapper.exists():
                try:
                    backup_wrapper.unlink()
                except OSError:
                    pass
            backup_plugin = None
            backup_wrapper = None
    except SystemExit:
        if stage_dir is not None:
            shutil.rmtree(stage_dir, ignore_errors=True)
        if stage_wrapper is not None:
            try:
                stage_wrapper.unlink(missing_ok=True)
            except OSError:
                pass
        remove_empty(created_dirs)
        raise
    except Exception as exc:
        if stage_dir is not None:
            shutil.rmtree(stage_dir, ignore_errors=True)
        if stage_wrapper is not None:
            try:
                stage_wrapper.unlink(missing_ok=True)
            except OSError:
                pass
        remove_empty(created_dirs)
        fail(f"安装失败，已保留原版本: {type(exc).__name__}")
    info(f"已安装 antigravity-bridge 到 {plugin_dir}")
    info(f"CLI 入口: {wrapper}")
    info("首次安装保持停用；请在 App 插件管理中审阅并启用全局插件及其 Sidecar。")
    return 0


def uninstall() -> int:
    home = home_dir()
    plugin_dir = home / ".gemini" / "config" / "plugins" / "antigravity-bridge"
    wrapper = home / ".local" / "bin" / "agy-bridge"
    for target in (plugin_dir, wrapper):
        check_no_symlink_components(home, target)
    if not plugin_dir.exists():
        info("未发现已安装的 antigravity-bridge，无需卸载。")
        return 0
    if plugin_dir.is_symlink() or not plugin_dir.is_dir():
        fail("目标插件路径类型异常，拒绝卸载。")
    marker = plugin_dir / MARKER_NAME
    if not marker.exists():
        info("未发现本项目的安装标识，保留现有文件。")
        return 0
    if marker.is_symlink() or not marker.is_file():
        fail("安装标识类型异常，拒绝卸载。")
    try:
        if marker.read_text(encoding="utf-8") != IDENTITY:
            fail("安装标识不匹配，拒绝卸载。")
    except (OSError, UnicodeDecodeError):
        fail("安装标识不可读，拒绝卸载。")
    manifest_path = plugin_dir / MANIFEST_NAME
    if manifest_path.is_symlink() or not manifest_path.is_file():
        fail("安装文件清单缺失或类型异常，拒绝卸载。")
    manifest = parse_manifest(manifest_path)
    verify_plugin_disabled(plugin_dir)
    with RuntimeLock(home) as lock:
        # 只删除已停止实例的自有套接字。
        runtime = home / ".agy-bridge"
        if runtime.is_dir() and not runtime.is_symlink():
            for name in ("control.sock", "stop.sock"):
                path = runtime / name
                try:
                    st = path.lstat()
                except FileNotFoundError:
                    continue
                except OSError:
                    continue
                if (stat.S_ISSOCK(st.st_mode) and st.st_uid == os.getuid()
                        and stat.S_IMODE(st.st_mode) == 0o600):
                    try:
                        path.unlink()
                    except OSError:
                        pass
        lock.fd_close()
        try:
            if runtime.is_dir() and not runtime.is_symlink():
                runtime.rmdir()
        except OSError:
            pass
    # 仅移除清单内且当前内容未被用户改动的文件。
    for rel, digest in manifest["files"].items():
        path = plugin_dir / rel
        try:
            st = path.lstat()
        except OSError:
            continue
        if not stat.S_ISREG(st.st_mode) or st.st_uid != os.getuid():
            continue
        try:
            if sha256_file(path) == digest:
                path.unlink()
        except OSError:
            pass
    if wrapper.exists() and not wrapper.is_symlink() and wrapper.is_file():
        try:
            if sha256_file(wrapper) == manifest["wrapper"]["sha256"]:
                wrapper.unlink()
        except OSError:
            pass
    for meta in (marker, manifest_path):
        try:
            st = meta.lstat()
            if stat.S_ISREG(st.st_mode) and st.st_uid == os.getuid():
                meta.unlink()
        except OSError:
            pass
    # 只删除空目录，保留用户修改及无关文件。
    for path in sorted(plugin_dir.rglob("*"), key=lambda item: len(item.parts), reverse=True):
        if path.is_dir() and not path.is_symlink():
            try:
                path.rmdir()
            except OSError:
                pass
    try:
        plugin_dir.rmdir()
    except OSError:
        pass
    info("已卸载 antigravity-bridge；用户修改及无关文件已保留。")
    return 0

if ACTION == "install":
    raise SystemExit(install())
else:
    raise SystemExit(uninstall())
PY
