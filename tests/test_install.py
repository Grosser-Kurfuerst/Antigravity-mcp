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


def run_install(home: Path, action: str, cwd: Path | None = None):
    return subprocess.run(
        ["bash", str(SCRIPT), action],
        cwd=str(cwd or ROOT),
        env=make_env(home),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=20,
    )


def plugin_dir(home: Path) -> Path:
    return home / ".gemini" / "config" / "plugins" / "antigravity-bridge"


def wrapper_path(home: Path) -> Path:
    return home / ".local" / "bin" / "agy-bridge"


class InstallTests(unittest.TestCase):
    def test_install_help_entry_manifests_and_idempotent_uninstall(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            home = base / "home with space 'and;semi'"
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

            help_result = subprocess.run(
                [str(wrapper), "--help"], cwd=str(cwd), env=make_env(home),
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=10)
            self.assertEqual(help_result.returncode, 0, help_result.stderr)
            self.assertEqual(help_result.stderr, b"")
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
            self.assertTrue((home / ".gemini" / "config" / "projects" / "p1.json").is_file())
            again = run_install(home, "uninstall", cwd=cwd)
            self.assertEqual(again.returncode, 0, again.stderr.decode())
            self.assertTrue((home / ".gemini" / "config" / "projects" / "p1.json").is_file())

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

    def test_upgrade_rejects_local_modification_preserves_old_on_failure_and_disabled(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            first = run_install(home, "install")
            self.assertEqual(first.returncode, 0, first.stderr.decode())
            plugin = plugin_dir(home)
            wrapper = wrapper_path(home)
            original_cli = (plugin / "cli.py").read_bytes()
            original_plugin_json = (plugin / "plugin.json").read_bytes()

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

            # 插件未停用时拒绝升级与卸载，保留现有文件。
            (plugin / "plugin.json").write_text(json.dumps({
                "name": "antigravity-bridge", "displayName": "Antigravity Bridge",
                "description": "派发并观察指定桌面会话的任务", "disabled": False,
            }), encoding="utf-8")
            disabled_install = run_install(home, "install")
            self.assertNotEqual(disabled_install.returncode, 0)
            disabled_uninstall = run_install(home, "uninstall")
            self.assertNotEqual(disabled_uninstall.returncode, 0)
            self.assertTrue(plugin.exists())
            self.assertTrue(wrapper.exists())
            (plugin / "plugin.json").write_bytes(original_plugin_json)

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

            (plugin / "files.py").write_text(
                (plugin / "files.py").read_text(encoding="utf-8") + "\n# user modified\n",
                encoding="utf-8")
            (plugin / "user-note.txt").write_text("user note", encoding="utf-8")

            removed = run_install(home, "uninstall")
            self.assertEqual(removed.returncode, 0, removed.stderr.decode())
            self.assertTrue((plugin / "files.py").is_file())
            self.assertIn("# user modified",
                          (plugin / "files.py").read_text(encoding="utf-8"))
            self.assertTrue((plugin / "user-note.txt").is_file())
            self.assertFalse((plugin / "cli.py").exists())
            self.assertFalse((plugin / ".agy-bridge-install").exists())
            self.assertFalse((plugin / ".agy-bridge-files").exists())
            self.assertFalse(wrapper.exists())
            for path in sockets:
                self.assertFalse(path.exists())
            self.assertTrue((runtime / "user.txt").is_file())
            self.assertTrue(runtime.is_dir())

            again = run_install(home, "uninstall")
            self.assertEqual(again.returncode, 0, again.stderr.decode())
            self.assertTrue((plugin / "files.py").is_file())
            self.assertTrue((plugin / "user-note.txt").is_file())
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


if __name__ == "__main__":
    unittest.main()
