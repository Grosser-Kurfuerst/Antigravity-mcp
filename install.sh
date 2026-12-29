#!/usr/bin/env bash
# 通过管道安装时，收到完整脚本才调用入口。
bootstrap() {
    set -euo pipefail
    command -v python3 >/dev/null || { echo '需要 Python 3.11+' >&2; exit 1; }
    exec python3 -I -B - "${BASH_SOURCE[0]-}" "$@" <<'PY'
import hashlib
import json
import os
from contextlib import ExitStack
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile

REPO = "Grosser-Kurfuerst/Antigravity-mcp"
SKILL = "delegate-to-antigravity"
# 在发布提交上打包并作为 GitHub Release 附件上传，GitHub 自动提供 digest。
# git archive --prefix=agy-bridge/ -o agy-bridge.tar.gz HEAD plugin bin/agy-bridge scripts/install.sh skills/delegate-to-antigravity
# 首个正式 Release 发布前使用核对过的固定版本。发布后可移除此分支。
INITIAL = "b024cac8512d3837d736ac0599b1226ba309e042"
INITIAL_SHA256 = "295332553bdd0cffc307bfb068871a2e9b763dfc6ddfcfcc626fb9ddf6106a5d"


def download(url, path, *, allow_missing=False):
    result = subprocess.run([
        "curl", "-q", "-fsSL", "--proto", "=https", "--retry", "2",
        "--max-time", "60", "--max-filesize", "8388608",
        "-o", str(path), "-w", "%{http_code}", url,
    ], capture_output=True, text=True)
    if allow_missing and result.returncode == 22 and result.stdout == "404":
        return False
    if result.returncode or result.stdout != "200":
        raise SystemExit(f"下载失败 {url} (HTTP {result.stdout}) {result.stderr.strip()}")
    return True


def fetch(tmp):
    meta = tmp / "release.json"
    if download(f"https://api.github.com/repos/{REPO}/releases/latest", meta, allow_missing=True):
        release = json.loads(meta.read_bytes())
        asset = next((a for a in release["assets"] if a["name"] == "agy-bridge.tar.gz"), None)
        if not asset or not asset.get("digest"):
            raise SystemExit("最新发行版缺少 agy-bridge.tar.gz 或 SHA-256 摘要。")
        url, digest = asset["browser_download_url"], asset["digest"]
        if not isinstance(url, str) or not url.startswith(f"https://github.com/{REPO}/releases/download/"):
            raise SystemExit("发行包地址与仓库不符。")
        print("下载发行版", release["tag_name"], flush=True)
    else:
        print("尚无正式发行版，使用固定版本", INITIAL[:7], flush=True)
        url = f"https://github.com/{REPO}/archive/{INITIAL}.tar.gz"
        digest = "sha256:" + INITIAL_SHA256

    archive = tmp / "package.tar.gz"
    download(url, archive)
    if "sha256:" + hashlib.sha256(archive.read_bytes()).hexdigest() != digest:
        raise SystemExit("发行包 SHA-256 校验失败，已停止安装。")

    # 发布包与 GitHub 归档均有一层顶级目录。仅写普通文件，不还原链接或权限。
    with tarfile.open(archive, "r:gz") as package:
        root = None
        remaining = 32 * 1024 * 1024
        for entry in package:
            path = Path(entry.name)
            if path.is_absolute() or ".." in path.parts or not path.parts:
                raise SystemExit("发行包包含非法路径。")
            root = root or path.parts[0]
            if path.parts[0] != root or not (entry.isdir() or entry.isfile()):
                raise SystemExit("发行包目录结构或文件类型无效。")
            if entry.isfile():
                remaining -= entry.size
                if remaining < 0 or entry.size < 0:
                    raise SystemExit("发行包解压大小无效或超过 32 MiB。")
                dest = tmp / "src" / path
                dest.parent.mkdir(parents=True, exist_ok=True)
                with package.extractfile(entry) as src, dest.open("xb") as out:
                    shutil.copyfileobj(src, out)
    if not root:
        raise SystemExit("发行包为空。")
    return tmp / "src" / root


def run(repo, home, action):
    script = repo / "scripts/install.sh"
    if action == "uninstall":
        subprocess.run(["bash", script, action], check=True)
        print("保留个人委派 Skill。")
        return

    src = repo / "skills" / SKILL
    dst = home / ".agents/skills" / SKILL
    # 先准备独立副本，插件安装失败时不发布 Skill，也不经由旧链接写入。
    with ExitStack() as stack:
        staged = None
        if not os.path.lexists(dst):
            if dst.parent.is_symlink() or dst.parent.parent.is_symlink():
                raise SystemExit("Skill 父目录为软链接，请确认路径后手动安装。")
            if not all((src / name).is_file() for name in ("SKILL.md", "agents/openai.yaml")):
                raise SystemExit("缺少完整的委派 Skill。")
            dst.parent.mkdir(parents=True, exist_ok=True)
            stage = stack.enter_context(tempfile.TemporaryDirectory(dir=dst.parent, prefix=".agy-"))
            staged = shutil.copytree(src, Path(stage) / SKILL)
        subprocess.run(["bash", script, action], check=True)
        subprocess.run([home / ".local/bin/agy-bridge", "--help"], stdout=subprocess.DEVNULL, check=True)
        if staged and not os.path.lexists(dst):
            staged.rename(dst)
            print("已安装委派 Skill", dst)
        else:
            print("已保留现有 Skill 路径，请按需手动合并更新。", dst)
    print("在 App 启用 Antigravity Bridge，确认 Automations 中同名 Sidecar 运行。")
    print("验证连接请执行 ~/.local/bin/agy-bridge projects --json")


def main(source, *args):
    if sys.platform != "linux" or sys.version_info < (3, 11):
        raise SystemExit("需要 Linux 和 Python 3.11+。")
    home = Path(os.environ.get("HOME", ""))
    if not home.is_absolute() or home.is_symlink() or not home.is_dir() or home.stat().st_uid != os.getuid():
        raise SystemExit("HOME 必须是当前用户拥有的绝对目录，不能是软链接。")
    if source and args == ("--local",):
        return run(Path(source).resolve().parent, home, "install")
    if args not in ((), ("install",), ("uninstall",)):
        raise SystemExit("用法: bash install.sh [install|uninstall|--local]")
    if not shutil.which("curl"):
        raise SystemExit("在线安装需要 curl。")
    with tempfile.TemporaryDirectory(prefix="agy-bridge-") as tmp:
        run(fetch(Path(tmp)), home, args[0] if args else "install")


try:
    main(*sys.argv[1:])
except subprocess.CalledProcessError as exc:
    raise SystemExit(exc.returncode)
except (OSError, tarfile.TarError, ValueError, KeyError, TypeError, EOFError) as exc:
    raise SystemExit(f"安装或卸载失败：{exc}")
PY
}

bootstrap "$@"
