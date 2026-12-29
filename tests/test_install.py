import fcntl
import hashlib
import json
import os
import shlex
import shutil
import socket
import subprocess
import tempfile
import unittest
from pathlib import Path

from helpers import (MockUpstream, ROOT, ensure_runtime_dir, make_env,
                     start_sidecar, stop_process, wait_sidecar_ready,
                     write_project_config)

SCRIPT = ROOT / "scripts" / "install.sh"
M1_FILES = ("fulltext.py", "records.py")
M2_FILES = ("scheduling.py",)
M3_FILES = ("sessions.py",)
M1_TO_M3_FILES = M1_FILES + M2_FILES + M3_FILES
PACKAGES = ("upstream", "runtime", "observation", "storage")


def run_install(home: Path, action: str, cwd: Path | None = None):
    return subprocess.run(
        ["bash", str(SCRIPT), action],
        cwd=str(cwd or ROOT),
        env=make_env(home),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=20,
    )


def copy_install_source(repo: Path) -> Path:
    shutil.copytree(ROOT / "plugin", repo / "plugin",
                    ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    (repo / "bin").mkdir(parents=True)
    shutil.copy2(ROOT / "bin" / "agy-bridge", repo / "bin" / "agy-bridge")
    (repo / "scripts").mkdir(parents=True)
    copied_script = repo / "scripts" / "install.sh"
    shutil.copy2(SCRIPT, copied_script)
    return copied_script


def plugin_dir(home: Path) -> Path:
    return home / ".gemini" / "config" / "plugins" / "antigravity-bridge"


def wrapper_path(home: Path) -> Path:
    return home / ".local" / "bin" / "agy-bridge"


def regular_files_snapshot(root: Path) -> dict[str, bytes]:
    snapshot: dict[str, bytes] = {}
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            raise AssertionError(f"快照目录中出现符号链接: {path}")
        if path.is_file():
            snapshot[path.relative_to(root).as_posix()] = path.read_bytes()
    return snapshot


class InstallTests(unittest.TestCase):
    def test_install_help_entry_manifests_and_idempotent_uninstall(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            home = base / "home with space 'and;semi' $dollar \"dq\""
            home.mkdir()
            cwd = base / "another cwd"
            cwd.mkdir()
            write_project_config(home, "p1.json", {"id": "p1", "name": "项目"})
            result = run_install(home, "install", cwd=cwd)
            self.assertEqual(result.returncode, 0, result.stderr.decode())
            plugin = plugin_dir(home)
            wrapper = wrapper_path(home)
            self.assertTrue(plugin.is_dir())
            self.assertTrue(wrapper.is_file())
            self.assertTrue((plugin / ".agy-bridge-install").is_file())
            self.assertTrue((plugin / ".agy-bridge-files").is_file())
            manifest = json.loads((plugin / "plugin.json").read_text(encoding="utf-8"))
            self.assertIs(manifest["disabled"], True)

            # 安装入口固定到该 HOME 的插件绝对路径，不探测 ~/.local/plugin 等其他目录。
            foreign_local = home / ".local" / "plugin"
            foreign_local.mkdir(parents=True)
            (foreign_local / "__main__.py").write_text(
                "print('FOREIGN-LOCAL-PACKAGE')\n", encoding="utf-8")
            foreign_pythonpath = base / "foreign-pythonpath"
            foreign_pythonpath.mkdir()
            (foreign_pythonpath / "__main__.py").write_text(
                "print('FOREIGN-PYTHONPATH')\n", encoding="utf-8")
            wrapper_text = wrapper.read_text(encoding="utf-8")
            self.assertIn(".gemini/config/plugins/antigravity-bridge", wrapper_text)
            self.assertNotIn("../plugin", wrapper_text)
            self.assertNotIn(".local/plugin", wrapper_text)
            self.assertNotIn("script_dir", wrapper_text)
            self.assertNotIn("$0", wrapper_text)

            help_result = subprocess.run(
                [str(wrapper), "--help"], cwd=str(cwd),
                env=make_env(home, {"PYTHONPATH": str(foreign_pythonpath)}),
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=10)
            self.assertEqual(help_result.returncode, 0, help_result.stderr)
            self.assertEqual(help_result.stderr, b"")
            self.assertNotIn(b"FOREIGN-LOCAL-PACKAGE", help_result.stdout)
            self.assertNotIn(b"FOREIGN-PYTHONPATH", help_result.stdout)
            for command in (b"projects", b"sessions", b"start", b"send", b"status", b"wait"):
                self.assertIn(command, help_result.stdout)

            # 清单可解析，并真实运行安装后的 Sidecar 与 Hook 清单命令。
            for name in ("plugin.json", "hooks.json", "sidecars/bridge/sidecar.json"):
                json.loads((plugin / name).read_text(encoding="utf-8"))
            hooks = json.loads((plugin / "hooks.json").read_text(encoding="utf-8"))
            command = shlex.split(hooks["antigravity-bridge"]["Stop"][0]["command"])
            hook_result = subprocess.run(
                command, cwd=str(plugin), env=make_env(home),
                input=json.dumps({
                    "hookEventName": "Stop", "conversationId": "c1",
                    "rootConversationId": "", "fullyIdle": True,
                    "terminationReason": "NO_TOOL_CALL"}).encode(),
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=5)
            self.assertEqual(hook_result.returncode, 0, hook_result.stderr)

            def responder(method, path, headers, body):
                if path.endswith("/GetConversation"):
                    cid = json.loads(body)["conversationId"]
                    return 200, {}, json.dumps({"conversation": {
                        "id": cid, "metadata": {"projectId": "p1"},
                        "annotations": {}, "state": {"runState": "RUN_STATE_IDLE"},
                    }}).encode()
                return 404, {}, b"{}"

            with MockUpstream(responder) as upstream:
                sidecar_manifest = json.loads(
                    (plugin / "sidecars"/"bridge"/"sidecar.json").read_text(encoding="utf-8"))
                proc = subprocess.Popen(
                    [sidecar_manifest["command"], *sidecar_manifest["args"]],
                    cwd=str(plugin / "sidecars" / "bridge"),
                    env=make_env(home, {
                        "ANTIGRAVITY_LS_ADDRESS": upstream.address,
                        "ANTIGRAVITY_CSRF_TOKEN": "token-install",
                    }),
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                try:
                    wait_sidecar_ready(home, proc)
                    projects = subprocess.run(
                        [str(wrapper), "projects", "--json"], cwd=str(cwd),
                        env=make_env(home), stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE, timeout=10)
                    self.assertEqual(projects.returncode, 0, projects.stderr)
                    payload = json.loads(projects.stdout.decode("utf-8"))
                    self.assertTrue(payload["ok"])
                    self.assertEqual(payload["data"]["items"][0]["project_id"], "p1")
                finally:
                    rc, _, err = stop_process(proc)
                self.assertEqual(rc, 0)
                self.assertNotIn(b"token-install", err)

            removed = run_install(home, "uninstall", cwd=cwd)
            self.assertEqual(removed.returncode, 0, removed.stderr.decode())
            self.assertFalse(plugin.exists())
            self.assertFalse(wrapper.exists())
            self.assertTrue(foreign_local.is_dir())
            self.assertTrue((home / ".gemini" / "config" / "projects" / "p1.json").is_file())
            again = run_install(home, "uninstall", cwd=cwd)
            self.assertEqual(again.returncode, 0, again.stderr.decode())
            self.assertTrue((home / ".gemini" / "config" / "projects" / "p1.json").is_file())

    def test_generated_wrapper_pins_plugin_and_checks_home_uid_and_context(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            home = base / "home $price 'quoted' with space"
            home.mkdir()
            installed = run_install(home, "install")
            self.assertEqual(installed.returncode, 0, installed.stderr.decode())
            wrapper = wrapper_path(home)

            fake_local_pkg = home / ".local" / "plugin"
            fake_local_pkg.mkdir(parents=True)
            (fake_local_pkg / "__main__.py").write_text(
                "print('FOREIGN-LOCAL-PACKAGE')\n", encoding="utf-8")
            fake_cwd = base / "cwd with space" / "plugin"
            fake_cwd.mkdir(parents=True)
            (fake_cwd / "__main__.py").write_text(
                "print('FOREIGN-CWD-PACKAGE')\n", encoding="utf-8")
            fake_site = base / "fake-site"
            fake_site.mkdir()
            (fake_site / "__main__.py").write_text(
                "print('FOREIGN-PYTHONPATH')\n", encoding="utf-8")
            ok = subprocess.run(
                [str(wrapper), "--help"],
                cwd=str(fake_cwd.parent),
                env=make_env(home, {"PYTHONPATH": str(fake_site)}),
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=10)
            self.assertEqual(ok.returncode, 0, ok.stderr)
            self.assertIn(b"usage: agy-bridge", ok.stdout)
            self.assertNotIn(b"FOREIGN-", ok.stdout)

            # HOME 不是安装时记录的绝对路径时拒绝运行。
            other_home = base / "other-home"
            other_home.mkdir()
            wrong_home = subprocess.run(
                [str(wrapper), "--help"], cwd=str(home),
                env=make_env(other_home), stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, timeout=10)
            self.assertEqual(wrong_home.returncode, 4)
            self.assertIn(b"HOME", wrong_home.stderr)
            self.assertNotIn(b"FOREIGN-", wrong_home.stdout)
            relative_env = make_env(home)
            relative_env["HOME"] = "relative/home"
            relative = subprocess.run(
                [str(wrapper), "--help"], cwd=str(home), env=relative_env,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=10)
            self.assertEqual(relative.returncode, 4)

            # 当前 UID 不是安装时 UID 时拒绝运行（通过 PATH 中的伪造 id 模拟）。
            fake_bin = base / "fake-bin"
            fake_bin.mkdir()
            fake_id = fake_bin / "id"
            fake_id.write_text("#!/bin/sh\nprintf '65534\\n'\n", encoding="utf-8")
            fake_id.chmod(0o755)
            uid_env = make_env(home)
            uid_env["PATH"] = f"{fake_bin}:{uid_env['PATH']}"
            wrong_uid = subprocess.run(
                [str(wrapper), "--help"], cwd=str(home), env=uid_env,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=10)
            self.assertEqual(wrong_uid.returncode, 4)
            self.assertIn("当前用户", wrong_uid.stderr.decode())
            self.assertNotIn(b"FOREIGN-", wrong_uid.stdout)

            # 源码树入口同样只接受绝对 HOME，并使用 -I -B 从相邻 ../plugin 加载。
            source_env = make_env(home)
            source_env["HOME"] = "relative/home"
            source = subprocess.run(
                [str(ROOT / "bin" / "agy-bridge"), "--help"], cwd=str(home),
                env=source_env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                timeout=10)
            self.assertEqual(source.returncode, 4)
            self.assertTrue((home / ".local" / "plugin" / "__main__.py").is_file())

    def test_install_rejects_foreign_files_same_name_and_symlinks(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            # 目标目录已有非本项目文件。
            home1 = base / "h1"
            home1.mkdir()
            foreign_dir = plugin_dir(home1)
            foreign_dir.mkdir(parents=True)
            (foreign_dir / "keep.txt").write_text("user data", encoding="utf-8")
            result = run_install(home1, "install")
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual((foreign_dir / "keep.txt").read_text(encoding="utf-8"), "user data")
            self.assertFalse(wrapper_path(home1).exists())

            # 插件目标路径是链接。
            home2 = base / "h2"
            home2.mkdir()
            real = base / "real-target"
            real.mkdir()
            link_parent = home2 / ".gemini" / "config" / "plugins"
            link_parent.mkdir(parents=True)
            os.symlink(real, link_parent / "antigravity-bridge")
            result = run_install(home2, "install")
            self.assertNotEqual(result.returncode, 0)
            self.assertTrue((link_parent / "antigravity-bridge").is_symlink())
            self.assertEqual(list(real.iterdir()), [])
            self.assertFalse(wrapper_path(home2).exists())

            # CLI 入口已有其他同名文件。
            home3 = base / "h3"
            home3.mkdir()
            wrapper = wrapper_path(home3)
            wrapper.parent.mkdir(parents=True)
            wrapper.write_text("foreign wrapper", encoding="utf-8")
            result = run_install(home3, "install")
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(wrapper.read_text(encoding="utf-8"), "foreign wrapper")
            self.assertFalse(plugin_dir(home3).exists())

            # CLI 入口是符号链接。
            home4 = base / "h4"
            home4.mkdir()
            wrapper4 = wrapper_path(home4)
            wrapper4.parent.mkdir(parents=True)
            target = base / "wrapper-target"
            target.write_text("target", encoding="utf-8")
            os.symlink(target, wrapper4)
            result = run_install(home4, "install")
            self.assertNotEqual(result.returncode, 0)
            self.assertTrue(wrapper4.is_symlink())
            self.assertEqual(target.read_text(encoding="utf-8"), "target")
            self.assertFalse(plugin_dir(home4).exists())

            # 插件目录存在但为空且 CLI 入口是其他同名普通文件时，不得覆盖命令。
            home5 = base / "h5"
            home5.mkdir()
            empty_plugin = plugin_dir(home5)
            empty_plugin.mkdir(parents=True)
            wrapper5 = wrapper_path(home5)
            wrapper5.parent.mkdir(parents=True)
            wrapper5.write_text("foreign wrapper in empty plugin case", encoding="utf-8")
            result = run_install(home5, "install")
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(wrapper5.read_text(encoding="utf-8"),
                             "foreign wrapper in empty plugin case")
            self.assertTrue(empty_plugin.is_dir())
            self.assertEqual(list(empty_plugin.iterdir()), [])

    def test_install_rejects_symlinked_source_package_before_writing(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            repo = home / "repo"
            installer = copy_install_source(repo)
            package = repo / "plugin" / "storage"
            moved = package.rename(home / "outside")
            package.symlink_to(moved, target_is_directory=True)
            result = subprocess.run(
                ["bash", str(installer), "install"], cwd=repo, env=make_env(home),
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=20)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(b"storage", result.stderr)
            self.assertFalse(plugin_dir(home).exists())
            self.assertFalse(wrapper_path(home).exists())

    def test_upgrade_rejects_local_modification_extra_empty_dir_and_disabled(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            first = run_install(home, "install")
            self.assertEqual(first.returncode, 0, first.stderr.decode())
            plugin = plugin_dir(home)
            wrapper = wrapper_path(home)
            original_cli = (plugin / "cli.py").read_bytes()
            original_plugin_json = (plugin / "plugin.json").read_bytes()
            original_manifest = (plugin / ".agy-bridge-files").read_bytes()

            def help_ok():
                result = subprocess.run(
                    [str(wrapper), "--help"], cwd=str(home), env=make_env(home),
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=10)
                return result.returncode == 0

            self.assertTrue(help_ok())

            # 本地修改的插件文件阻止覆盖，旧版本仍可用。
            (plugin / "cli.py").write_bytes(original_cli + b"\n# local change\n")
            changed = run_install(home, "install")
            self.assertNotEqual(changed.returncode, 0)
            self.assertIn(b"# local change", (plugin / "cli.py").read_bytes())
            self.assertTrue(help_ok())
            (plugin / "cli.py").write_bytes(original_cli)

            # 目录中出现非本项目文件时停止，不覆盖。
            (plugin / "notes.txt").write_text("mine", encoding="utf-8")
            foreign = run_install(home, "install")
            self.assertNotEqual(foreign.returncode, 0)
            self.assertEqual((plugin / "notes.txt").read_text(encoding="utf-8"), "mine")
            self.assertTrue(help_ok())
            (plugin / "notes.txt").unlink()

            # 额外非本包空子目录必须拒绝升级并保留原内容。
            extra_empty = plugin / "extra-empty"
            (extra_empty / "nested").mkdir(parents=True)
            extra_result = run_install(home, "install")
            self.assertNotEqual(extra_result.returncode, 0)
            self.assertTrue((extra_empty / "nested").is_dir())
            self.assertEqual((plugin / "cli.py").read_bytes(), original_cli)
            self.assertTrue(help_ok())
            shutil.rmtree(extra_empty)

            # 升级阶段临时目录创建失败时，旧包和入口保持可用。
            if os.geteuid() != 0:
                parents = home / ".gemini" / "config" / "plugins"
                os.chmod(parents, 0o500)
                try:
                    failed = run_install(home, "install")
                    self.assertNotEqual(failed.returncode, 0)
                finally:
                    os.chmod(parents, 0o755)
                self.assertTrue(help_ok())
                self.assertEqual(
                    (plugin / "cli.py").read_bytes(), original_cli)

            # plugin.json 的 disabled 字段不是默认值时拒绝升级与卸载，
            # 并说明该字段不能代表 App 实时启用状态。
            modified_plugin_json = json.dumps({
                "name": "antigravity-bridge", "displayName": "Antigravity Bridge",
                "description": "派发并观察指定桌面会话的任务", "disabled": False,
            }).encode("utf-8")
            (plugin / "plugin.json").write_bytes(modified_plugin_json)
            manifest_data = json.loads(original_manifest.decode("utf-8"))
            manifest_data["files"]["plugin.json"] = hashlib.sha256(
                modified_plugin_json).hexdigest()
            (plugin / ".agy-bridge-files").write_text(
                json.dumps(manifest_data, ensure_ascii=False, sort_keys=True) + "\n",
                encoding="utf-8")
            disabled_install = run_install(home, "install")
            self.assertNotEqual(disabled_install.returncode, 0)
            self.assertIn("手动停用", disabled_install.stderr.decode())
            self.assertIn("默认值", disabled_install.stderr.decode())
            disabled_uninstall = run_install(home, "uninstall")
            self.assertNotEqual(disabled_uninstall.returncode, 0)
            self.assertIn("手动停用", disabled_uninstall.stderr.decode())
            self.assertTrue(plugin.exists())
            self.assertTrue(wrapper.exists())
            (plugin / "plugin.json").write_bytes(original_plugin_json)
            (plugin / ".agy-bridge-files").write_bytes(original_manifest)

            removed = run_install(home, "uninstall")
            self.assertEqual(removed.returncode, 0, removed.stderr.decode())
            self.assertFalse(plugin.exists())
            self.assertFalse(wrapper.exists())

    def test_uninstall_preserves_modified_user_files_sockets_and_wrapper(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            home = base / "home"
            home.mkdir()
            result = run_install(home, "install")
            self.assertEqual(result.returncode, 0, result.stderr.decode())
            plugin = plugin_dir(home)
            wrapper = wrapper_path(home)

            # 已停止实例遗留的自有套接字可清理，用户文件与无关目录保留。
            runtime = ensure_runtime_dir(home)
            sockets = []
            for name in ("control.sock", "stop.sock"):
                path = runtime / name
                sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                sock.bind(str(path))
                os.chmod(path, 0o600)
                sock.close()
                sockets.append(path)
            (runtime / "user.txt").write_text("keep", encoding="utf-8")

            modified = plugin / "storage" / "files.py"
            modified.write_text(modified.read_text(encoding="utf-8") + "\n# user modified\n",
                                encoding="utf-8")
            (plugin / "user-note.txt").write_text("user note", encoding="utf-8")
            user_empty = plugin / "user-empty" / "nested"
            user_empty.mkdir(parents=True)

            removed = run_install(home, "uninstall")
            self.assertEqual(removed.returncode, 0, removed.stderr.decode())
            self.assertTrue(modified.is_file())
            self.assertIn("# user modified", modified.read_text(encoding="utf-8"))
            self.assertTrue((plugin / "user-note.txt").is_file())
            self.assertTrue(user_empty.is_dir())
            self.assertFalse((plugin / "cli.py").exists())
            self.assertFalse((plugin / ".agy-bridge-install").exists())
            self.assertFalse((plugin / ".agy-bridge-files").exists())
            self.assertFalse(wrapper.exists())
            self.assertFalse((plugin / "sidecars").exists())
            for path in sockets:
                self.assertFalse(path.exists())
            self.assertTrue((runtime / "user.txt").is_file())
            self.assertTrue(runtime.is_dir())

            again = run_install(home, "uninstall")
            self.assertEqual(again.returncode, 0, again.stderr.decode())
            self.assertTrue(modified.is_file())
            self.assertTrue((plugin / "user-note.txt").is_file())
            self.assertTrue(user_empty.is_dir())
            self.assertTrue((runtime / "user.txt").is_file())

        # 用户修改过的 CLI 包装脚本保留，重复卸载安全退出。
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            self.assertEqual(run_install(home, "install").returncode, 0)
            wrapper = wrapper_path(home)
            wrapper.write_text(wrapper.read_text(encoding="utf-8") + "# user edit\n",
                               encoding="utf-8")
            removed = run_install(home, "uninstall")
            self.assertEqual(removed.returncode, 0, removed.stderr.decode())
            self.assertTrue(wrapper.is_file())
            self.assertIn("# user edit", wrapper.read_text(encoding="utf-8"))
            self.assertFalse(plugin_dir(home).exists())
            again = run_install(home, "uninstall")
            self.assertEqual(again.returncode, 0, again.stderr.decode())
            self.assertTrue(wrapper.is_file())

    def test_uninstall_rejects_symlinked_subtree_and_manifest_extra_before_deleting(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            # 把 sidecars 移到备份后用符号链接替换原位置，卸载必须不跟随链接，
            # 且在删除任何文件前拒绝。
            home1 = base / "h1"
            home1.mkdir()
            self.assertEqual(run_install(home1, "install").returncode, 0)
            plugin1 = plugin_dir(home1)
            wrapper1 = wrapper_path(home1)
            backup = home1 / "backup-sidecars"
            os.rename(plugin1 / "sidecars", backup)
            os.symlink(backup, plugin1 / "sidecars", target_is_directory=True)
            backup_manifest = backup / "bridge" / "sidecar.json"
            backup_bytes = backup_manifest.read_bytes()
            rejected = run_install(home1, "uninstall")
            self.assertNotEqual(rejected.returncode, 0)
            self.assertTrue((plugin1 / "sidecars").is_symlink())
            self.assertTrue(backup_manifest.is_file())
            self.assertEqual(backup_manifest.read_bytes(), backup_bytes)
            self.assertTrue((plugin1 / "cli.py").is_file())
            self.assertTrue((plugin1 / ".agy-bridge-install").is_file())
            self.assertTrue((plugin1 / ".agy-bridge-files").is_file())
            self.assertTrue(wrapper1.is_file())

        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            # 清单夹带白名单之外文件时，升级与卸载都必须拒绝且不删除任何内容。
            home = base / "h2"
            home.mkdir()
            self.assertEqual(run_install(home, "install").returncode, 0)
            plugin = plugin_dir(home)
            wrapper = wrapper_path(home)
            smuggled = plugin / "smuggled.txt"
            smuggled.write_text("extra", encoding="utf-8")
            manifest_path = plugin / ".agy-bridge-files"
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            manifest["files"]["smuggled.txt"] = hashlib.sha256(b"extra").hexdigest()
            manifest_path.write_text(
                json.dumps(manifest, ensure_ascii=False, sort_keys=True) + "\n",
                encoding="utf-8")
            rejected_install = run_install(home, "install")
            self.assertNotEqual(rejected_install.returncode, 0)
            rejected_uninstall = run_install(home, "uninstall")
            self.assertNotEqual(rejected_uninstall.returncode, 0)
            self.assertTrue(smuggled.is_file())
            self.assertTrue((plugin / "cli.py").is_file())
            self.assertTrue((plugin / ".agy-bridge-install").is_file())
            self.assertTrue(wrapper.is_file())

    def test_uninstall_holds_runtime_lock_until_done(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            self.assertEqual(run_install(home, "install").returncode, 0)
            plugin = plugin_dir(home)
            wrapper = wrapper_path(home)
            runtime = ensure_runtime_dir(home)
            lock_fd = os.open(runtime, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                blocked_install = run_install(home, "install")
                self.assertNotEqual(blocked_install.returncode, 0)
                blocked_uninstall = run_install(home, "uninstall")
                self.assertNotEqual(blocked_uninstall.returncode, 0)
                self.assertTrue((plugin / "cli.py").is_file())
                self.assertTrue((plugin / ".agy-bridge-install").is_file())
                self.assertTrue(wrapper.is_file())
            finally:
                os.close(lock_fd)
            removed = run_install(home, "uninstall")
            self.assertEqual(removed.returncode, 0, removed.stderr.decode())
            self.assertFalse(plugin.exists())
            self.assertFalse(wrapper.exists())
            self.assertFalse(runtime.exists())

    def test_upgrade_mid_failure_restores_package_and_wrapper_without_temp_files(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            home = base / "home"
            home.mkdir()
            original = run_install(home, "install")
            self.assertEqual(original.returncode, 0, original.stderr.decode())
            plugin = plugin_dir(home)
            wrapper = wrapper_path(home)
            old_files = regular_files_snapshot(plugin)
            old_wrapper = wrapper.read_bytes()

            # 在临时副本中改变新版本内容和入口内容，并只在测试副本中注入
            # 替换命令之后的失败，不向生产脚本添加环境变量故障开关。
            repo = base / "repo"
            copied_script = copy_install_source(repo)
            with open(repo / "plugin" / "__main__.py", "ab") as stream:
                stream.write(b"\n# NEW VERSION\n")
            script_text = copied_script.read_text(encoding="utf-8")
            wrapper_anchor = (
                '    lines = [\n'
                '        "#!/bin/sh",\n'
                '        "set -eu",\n'
            )
            self.assertIn(wrapper_anchor, script_text)
            script_text = script_text.replace(
                wrapper_anchor,
                '    lines = [\n'
                '        "#!/bin/sh",\n'
                '        "# NEW-WRAPPER",\n'
                '        "set -eu",\n',
                1)
            fail_anchor = (
                '                os.replace(stage_wrapper, wrapper)\n'
                '                installed_new_wrapper = True\n'
            )
            self.assertIn(fail_anchor, script_text)
            script_text = script_text.replace(
                fail_anchor,
                fail_anchor
                + '                raise OSError("injected wrapper replace failure")\n',
                1)
            copied_script.write_text(script_text, encoding="utf-8")

            failed = subprocess.run(
                ["bash", str(copied_script), "install"],
                cwd=str(repo), env=make_env(home),
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=20)
            self.assertNotEqual(failed.returncode, 0)
            self.assertIn("安装失败", failed.stderr.decode())
            self.assertNotIn("Traceback", failed.stderr.decode())
            self.assertTrue(plugin.is_dir())
            self.assertEqual(regular_files_snapshot(plugin), old_files)
            self.assertNotIn(b"NEW VERSION", (plugin / "__main__.py").read_bytes())
            self.assertEqual(wrapper.read_bytes(), old_wrapper)
            self.assertNotIn(b"NEW-WRAPPER", wrapper.read_bytes())
            self.assertTrue((plugin / "cli.py").is_file())

            help_result = subprocess.run(
                [str(wrapper), "--help"], cwd=str(home), env=make_env(home),
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=10)
            self.assertEqual(help_result.returncode, 0, help_result.stderr)
            self.assertIn(b"usage: agy-bridge", help_result.stdout)

            plugin_parent = plugin.parent
            wrapper_parent = wrapper.parent
            self.assertEqual([entry.name for entry in plugin_parent.iterdir()],
                             ["antigravity-bridge"])
            self.assertEqual([entry.name for entry in wrapper_parent.iterdir()],
                             ["agy-bridge"])
            for parent in (plugin_parent, wrapper_parent):
                for entry in parent.iterdir():
                    self.assertFalse(entry.name.startswith((
                        ".agy-bridge-stage-", ".antigravity-bridge.bak.",
                        ".agy-bridge.bak.")))

    def _write_manifest(self, plugin: Path, manifest: dict) -> None:
        (plugin / ".agy-bridge-files").write_text(
            json.dumps(manifest, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
            encoding="utf-8")

    def _make_flat_layout(self, home: Path, omitted: tuple[str, ...] = ()) -> Path:
        """还原 M3 的扁平路径，再按指定版本删减文件。"""
        plugin = plugin_dir(home)
        manifest = json.loads((plugin / ".agy-bridge-files").read_bytes())
        files = manifest["files"]
        for package in PACKAGES:
            folder = plugin / package
            for path in list(folder.iterdir()):
                digest = files.pop(f"{package}/{path.name}")
                if path.name == "__init__.py":
                    path.unlink()
                else:
                    path.rename(plugin / path.name)
                    files[path.name] = digest
            folder.rmdir()
        self.assertEqual(len(files), 25)
        for name in omitted:
            (plugin / name).unlink()
            files.pop(name)
        self._write_manifest(plugin, manifest)
        return plugin

    def test_modular_layouts_upgrade_and_uninstall(self):
        for omitted in (M1_TO_M3_FILES, M2_FILES + M3_FILES, M3_FILES, ()):
            for action in ("install", "uninstall"):
                with self.subTest(omitted=omitted, action=action), tempfile.TemporaryDirectory() as td:
                    home = Path(td)
                    self.assertEqual(run_install(home, "install").returncode, 0)
                    plugin = self._make_flat_layout(home, omitted)
                    result = run_install(home, action)
                    self.assertEqual(result.returncode, 0, result.stderr.decode())
                    if action == "install":
                        files = json.loads((plugin / ".agy-bridge-files").read_bytes())["files"]
                        self.assertEqual(len(files), 29)
                        for package in PACKAGES:
                            self.assertIn(f"{package}/__init__.py", files)
                        for name in files:
                            self.assertEqual((plugin / name).read_bytes(),
                                             (ROOT / "plugin" / name).read_bytes())
                            if name.endswith(".py") and "/" in name:
                                self.assertFalse((plugin / Path(name).name).exists())
                    else:
                        self.assertFalse(plugin.exists())
                        self.assertFalse(wrapper_path(home).exists())

    def test_m3_user_directory_named_like_new_package_is_not_owned(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            self.assertEqual(run_install(home, "install").returncode, 0)
            plugin = self._make_flat_layout(home)
            user_dir = plugin / "runtime"
            user_dir.mkdir()
            before = regular_files_snapshot(plugin)
            self.assertNotEqual(run_install(home, "install").returncode, 0)
            self.assertEqual(regular_files_snapshot(plugin), before)
            self.assertEqual(run_install(home, "uninstall").returncode, 0)
            self.assertEqual(list(plugin.iterdir()), [user_dir])
            self.assertTrue(user_dir.is_dir())

    def _downgrade_to_baseline_layout(self, home: Path) -> Path:
        """在临时 HOME 中构造旧版 18 文件布局快照，不依赖 Git 历史。"""
        plugin = self._make_flat_layout(
            home, M1_TO_M3_FILES + ("decision.py", "evidence.py", "dispatch.py", "protocol.py"))
        observation = plugin / "observation.py"
        observation.write_text("# baseline observation snapshot\n", encoding="utf-8")
        manifest_path = plugin / ".agy-bridge-files"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        files = manifest["files"]
        files["observation.py"] = hashlib.sha256(
            observation.read_bytes()).hexdigest()
        self._write_manifest(plugin, manifest)
        return plugin

    def _downgrade_to_r2_layout(self, home: Path) -> Path:
        """在临时 HOME 中构造 R2 的 19 文件布局快照，不依赖 Git 历史。"""
        return self._make_flat_layout(home, M1_TO_M3_FILES + ("dispatch.py", "protocol.py"))

    def test_baseline_layout_upgrade_replaces_tree_and_installed_commands_run(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            self.assertEqual(run_install(home, "install").returncode, 0)
            plugin = self._downgrade_to_baseline_layout(home)
            self.assertTrue((plugin / "observation.py").is_file())
            self.assertFalse((plugin / "decision.py").exists())
            self.assertFalse((plugin / "evidence.py").exists())

            upgraded = run_install(home, "install")
            self.assertEqual(upgraded.returncode, 0, upgraded.stderr.decode())
            self.assertFalse((plugin / "observation.py").exists())
            self.assertTrue((plugin / "observation/decision.py").is_file())
            self.assertTrue((plugin / "observation/evidence.py").is_file())
            manifest = json.loads(
                (plugin / ".agy-bridge-files").read_text(encoding="utf-8"))
            self.assertIn("observation/decision.py", manifest["files"])
            self.assertIn("observation/evidence.py", manifest["files"])
            self.assertIn("runtime/dispatch.py", manifest["files"])
            self.assertIn("protocol.py", manifest["files"])
            self.assertNotIn("observation.py", manifest["files"])
            self.assertEqual(len(manifest["files"]), 29)
            self.assertEqual(
                json.loads((plugin / "plugin.json").read_text(encoding="utf-8"))["disabled"],
                True)

            help_result = subprocess.run(
                [str(wrapper_path(home)), "--help"], cwd=str(home),
                env=make_env(home), stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, timeout=10)
            self.assertEqual(help_result.returncode, 0, help_result.stderr)
            self.assertIn(b"usage: agy-bridge", help_result.stdout)
            hooks = json.loads((plugin / "hooks.json").read_text(encoding="utf-8"))
            command = shlex.split(hooks["antigravity-bridge"]["Stop"][0]["command"])
            hook_result = subprocess.run(
                command, cwd=str(plugin), env=make_env(home),
                input=json.dumps({
                    "hookEventName": "Stop", "conversationId": "c1",
                    "rootConversationId": "", "fullyIdle": True,
                    "terminationReason": "NO_TOOL_CALL"}).encode(),
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=5)
            self.assertEqual(hook_result.returncode, 0, hook_result.stderr)
            # 升级后模块可正常导入并运行入口帮助。
            imported = subprocess.run(
                ["python3", "-I", "-B", str(plugin), "cli", "--help"],
                cwd=str(home), env=make_env(home), stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, timeout=10)
            self.assertEqual(imported.returncode, 0, imported.stderr)

    def test_baseline_layout_direct_uninstall_cleans_old_files_and_preserves_user_changes(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            self.assertEqual(run_install(home, "install").returncode, 0)
            write_project_config(home, "p1.json", {"id": "p1", "name": "项目"})
            plugin = self._downgrade_to_baseline_layout(home)
            removed = run_install(home, "uninstall")
            self.assertEqual(removed.returncode, 0, removed.stderr.decode())
            self.assertFalse(plugin.exists())
            self.assertFalse(wrapper_path(home).exists())
            self.assertTrue(
                (home / ".gemini" / "config" / "projects" / "p1.json").is_file())

        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            self.assertEqual(run_install(home, "install").returncode, 0)
            plugin = self._downgrade_to_baseline_layout(home)
            (plugin / "observation.py").write_text(
                "# baseline observation snapshot\n# user modification\n",
                encoding="utf-8")
            removed = run_install(home, "uninstall")
            self.assertEqual(removed.returncode, 0, removed.stderr.decode())
            self.assertTrue((plugin / "observation.py").is_file())
            self.assertIn("# user modification",
                          (plugin / "observation.py").read_text(encoding="utf-8"))
            self.assertFalse((plugin / "observer.py").exists())
            self.assertFalse((plugin / ".agy-bridge-files").exists())
            self.assertFalse(wrapper_path(home).exists())

    def test_baseline_layout_rejects_mixed_manifest_extra_and_symlink(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            self.assertEqual(run_install(home, "install").returncode, 0)
            plugin = self._downgrade_to_baseline_layout(home)
            manifest_path = plugin / ".agy-bridge-files"
            original_manifest = manifest_path.read_bytes()
            manifest = json.loads(original_manifest)
            mixed = dict(manifest["files"])
            mixed["decision.py"] = hashlib.sha256(b"mixed").hexdigest()
            mixed["evidence.py"] = hashlib.sha256(b"mixed").hexdigest()
            manifest["files"] = mixed
            manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
            before = regular_files_snapshot(plugin)
            for action in ("install", "uninstall"):
                result = run_install(home, action)
                self.assertNotEqual(result.returncode, 0)
                self.assertTrue(plugin.is_dir())
                self.assertEqual(regular_files_snapshot(plugin), before)
            manifest_path.write_bytes(original_manifest)

            # 旧布局下额外文件同样阻止覆盖升级，但保留原树与用户文件。
            extra = plugin / "notes.txt"
            extra.write_text("user", encoding="utf-8")
            result = run_install(home, "install")
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(extra.read_text(encoding="utf-8"), "user")
            self.assertTrue((plugin / "observation.py").is_file())
            extra.unlink()

            # 旧布局下符号链接子树照样拒绝。
            target = Path(td) / "outside"
            target.mkdir()
            os.symlink(target, plugin / "linked")
            result = run_install(home, "install")
            self.assertNotEqual(result.returncode, 0)
            self.assertTrue((plugin / "linked").is_symlink())
            self.assertEqual(list(target.iterdir()), [])


    def test_r2_layout_upgrade_and_direct_uninstall_preserve_contract(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            self.assertEqual(run_install(home, "install").returncode, 0)
            plugin = self._downgrade_to_r2_layout(home)
            self.assertFalse((plugin / "dispatch.py").exists())
            self.assertFalse((plugin / "protocol.py").exists())
            upgraded = run_install(home, "install")
            self.assertEqual(upgraded.returncode, 0, upgraded.stderr.decode())
            self.assertTrue((plugin / "runtime/dispatch.py").is_file())
            self.assertTrue((plugin / "protocol.py").is_file())
            manifest = json.loads(
                (plugin / ".agy-bridge-files").read_text(encoding="utf-8"))
            self.assertEqual(len(manifest["files"]), 29)
            self.assertEqual(
                json.loads((plugin / "plugin.json").read_text(encoding="utf-8"))["disabled"],
                True)
            again = run_install(home, "install")
            self.assertEqual(again.returncode, 0, again.stderr.decode())
            help_result = subprocess.run(
                [str(wrapper_path(home)), "--help"], cwd=str(home),
                env=make_env(home), stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, timeout=10)
            self.assertEqual(help_result.returncode, 0, help_result.stderr)

        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            self.assertEqual(run_install(home, "install").returncode, 0)
            plugin = self._downgrade_to_r2_layout(home)
            (plugin / ".agy-bridge-stage-lock").write_text("user", encoding="utf-8")
            rejected = run_install(home, "install")
            self.assertNotEqual(rejected.returncode, 0)
            self.assertTrue((plugin / "dispatch.py").exists() is False)
            (plugin / ".agy-bridge-stage-lock").unlink()
            removed = run_install(home, "uninstall")
            self.assertEqual(removed.returncode, 0, removed.stderr.decode())
            self.assertFalse(plugin.exists())
            self.assertFalse(wrapper_path(home).exists())

    def test_install_requires_all_modules_and_rejects_manifest_mixed_layout(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            self.assertEqual(run_install(home, "install").returncode, 0)
            plugin = plugin_dir(home)
            for missing in ("runtime/dispatch.py", "protocol.py", "storage/fulltext.py",
                            "storage/records.py", "observation/scheduling.py",
                            "runtime/sessions.py", "upstream/__init__.py"):
                with self.subTest(missing=missing):
                    self.assertEqual(run_install(home, "install").returncode, 0)
                    (plugin / missing).unlink()
                    rejected = run_install(home, "install")
                    self.assertNotEqual(rejected.returncode, 0)
                    self.assertTrue((plugin / ".agy-bridge-install").is_file())
                    self.assertTrue((plugin / "cli.py").is_file())
                    cleaned = run_install(home, "uninstall")
                    self.assertEqual(cleaned.returncode, 0, cleaned.stderr.decode())
                    self.assertFalse(plugin.exists())
            # 混合布局：清单集合不等于任一完整已知布局，升级与卸载都必须拒绝。
            self.assertEqual(run_install(home, "install").returncode, 0)
            manifest_path = plugin / ".agy-bridge-files"
            original = manifest_path.read_bytes()
            for new, old in (("protocol.py", "observation.py"), ("runtime/tasks.py", "tasks.py")):
                manifest = json.loads(original)
                manifest["files"][old] = manifest["files"].pop(new)
                self._write_manifest(plugin, manifest)
                before = regular_files_snapshot(plugin)
                for action in ("install", "uninstall"):
                    with self.subTest(action=action, replaced=new):
                        result = run_install(home, action)
                        self.assertNotEqual(result.returncode, 0)
                        self.assertEqual(regular_files_snapshot(plugin), before)

    def test_rollback_failure_reports_explicitly_and_keeps_recoverable_backups(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            home = base / "home"
            home.mkdir()
            self.assertEqual(run_install(home, "install").returncode, 0)
            plugin = plugin_dir(home)
            wrapper = wrapper_path(home)
            repo = base / "repo"
            copied_script = copy_install_source(repo)
            script_text = copied_script.read_text(encoding="utf-8")
            # 入口替换后注入失败，且让旧入口恢复也失败，验证保留可恢复副本。
            anchor = (
                '                os.replace(stage_wrapper, wrapper)\n'
                '                installed_new_wrapper = True\n'
            )
            self.assertIn(anchor, script_text)
            injected = anchor + '                raise OSError("injected wrapper replace failure")\n'
            script_text = script_text.replace(anchor, injected, 1)
            restore_anchor = (
                '                if (moved_old_wrapper and backup_wrapper is not None\n'
                '                        and lstat_or_none(backup_wrapper) is not None):\n'
                '                    try:\n'
                '                        os.rename(backup_wrapper, wrapper)\n'
            )
            self.assertIn(restore_anchor, script_text)
            script_text = script_text.replace(
                restore_anchor,
                restore_anchor.replace(
                    '                        os.rename(backup_wrapper, wrapper)\n',
                    '                        raise OSError("injected restore failure")\n',
                ),
                1)
            copied_script.write_text(script_text, encoding="utf-8")
            failed = subprocess.run(
                ["bash", str(copied_script), "install"],
                cwd=str(repo), env=make_env(home),
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=20)
            self.assertNotEqual(failed.returncode, 0)
            stderr = failed.stderr.decode()
            self.assertIn("恢复原版本未完成", stderr)
            self.assertNotIn("Traceback", stderr)
            self.assertTrue(plugin.is_dir())
            self.assertTrue((plugin / "cli.py").is_file())
            self.assertFalse(wrapper.exists())
            wrapper_backups = list((home / ".local" / "bin").glob(
                ".agy-bridge.bak.*"))
            self.assertEqual(len(wrapper_backups), 1)
            self.assertTrue(wrapper_backups[0].is_file())


if __name__ == "__main__":
    unittest.main()
