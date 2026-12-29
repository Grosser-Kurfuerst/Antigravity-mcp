"""隔离 HOME 和下载端，实际执行管道入口与插件安装器。"""

import hashlib
import json
from pathlib import Path
import subprocess
import tarfile
import tempfile
import unittest

from helpers import ROOT, make_env
from test_install import plugin_dir, regular_files_snapshot, wrapper_path

ENTRY = ROOT / "install.sh"
SKILL = Path("skills/delegate-to-antigravity")
ASSET = "agy-bridge.tar.gz"


class BootstrapTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.home = self.root / "home with space"
        self.home.mkdir()
        self.skill = self.home / ".agents" / SKILL
        self.work = self.root / "tmp"
        self.work.mkdir()
        self.env = make_env(self.home, {"TMPDIR": str(self.work)})
        self.env["PATH"] = f"{self.root}:{self.env['PATH']}"
        curl = self.root / "curl"
        curl.write_text("""#!/bin/sh
set -eu
for url do :; done
while [ "$1" != -o ]; do shift; done
case "$url" in
  https://api.github.com/repos/Grosser-Kurfuerst/Antigravity-mcp/releases/latest)
    if [ -f error ]; then cat error; exit 22; fi
    cp release.json "$2" ;;
  https://github.com/Grosser-Kurfuerst/Antigravity-mcp/releases/download/v1/agy-bridge.tar.gz)
    cp agy-bridge.tar.gz "$2" ;;
  *) exit 2 ;;
esac
printf 200
""")
        curl.chmod(0o755)

    def package(self, extra=None, include_skill=True):
        archive = self.root / ASSET
        with tarfile.open(archive, "w:gz") as bundle:
            sources = ["plugin", "bin/agy-bridge", "scripts/install.sh"]
            if include_skill:
                sources.append(SKILL)
            for src in sources:
                bundle.add(ROOT / src, f"agy-bridge/{src}")
            if extra:
                bundle.addfile(extra)
        asset = {
            "name": ASSET,
            "browser_download_url": f"https://github.com/Grosser-Kurfuerst/Antigravity-mcp/releases/download/v1/{ASSET}",
            "digest": "sha256:" + hashlib.sha256(archive.read_bytes()).hexdigest(),
        }
        (self.root / "release.json").write_text(json.dumps({"tag_name": "v1", "assets": [asset]}))
        return archive

    def invoke(self, *args, ok=True):
        command = ["bash", "-s", "--", *args]
        data = ENTRY.read_bytes()
        if args == ("--local",):
            command, data = ["bash", str(ENTRY), *args], b""
        result = subprocess.run(command, cwd=self.root, env=self.env, input=data,
                                capture_output=True, timeout=20)
        self.assertEqual(result.returncode == 0, ok, result.stderr.decode())
        self.assertEqual(list(self.work.iterdir()), [])
        self.assertEqual(list(self.skill.parent.glob(".agy-*")), [])
        return result

    def test_pipe_install_upgrade_preserves_personal_skill_and_uninstall(self):
        self.package()
        self.invoke()
        self.assertTrue(wrapper_path(self.home).is_file())
        self.assertTrue((plugin_dir(self.home) / "hooks.json").is_file())
        self.assertEqual(regular_files_snapshot(self.skill), regular_files_snapshot(ROOT / SKILL))
        (self.skill / "SKILL.md").write_text("个人规则")
        self.invoke("install")
        self.assertEqual((self.skill / "SKILL.md").read_text(), "个人规则")
        self.invoke("uninstall")
        self.assertFalse(wrapper_path(self.home).exists())
        self.assertFalse(plugin_dir(self.home).exists())
        self.assertEqual((self.skill / "SKILL.md").read_text(), "个人规则")

    def test_offline_preserves_live_and_dangling_links(self):
        target = self.root / "someone else"
        self.skill.parent.mkdir(parents=True)
        self.skill.symlink_to(target)
        self.invoke("--local")
        self.assertTrue(self.skill.is_symlink())
        self.assertFalse(target.exists())
        target.mkdir()
        self.invoke("--local")
        self.assertEqual(list(target.iterdir()), [])
        self.assertEqual(self.skill.readlink(), target)

    def test_invalid_release_never_falls_back_or_installs(self):
        archive = self.package()
        archive.write_bytes(archive.read_bytes() + b"corrupt")
        self.assertIn(b"SHA-256", self.invoke(ok=False).stderr)
        meta = self.root / "release.json"
        release = json.loads(meta.read_bytes())
        release["assets"][0]["browser_download_url"] = "https://example.org/unrelated"
        meta.write_text(json.dumps(release))
        self.assertIn("地址与仓库不符", self.invoke(ok=False).stderr.decode())
        meta.write_text('{"assets":[]}')
        self.assertIn(b"agy-bridge.tar.gz", self.invoke(ok=False).stderr)
        (self.root / "error").write_text("403")
        self.assertIn(b"HTTP 403", self.invoke(ok=False).stderr)
        self.assertFalse(self.skill.exists())
        self.assertFalse(plugin_dir(self.home).exists())
        self.assertFalse(wrapper_path(self.home).exists())

    def test_rejects_unsafe_archives_and_incomplete_skill_before_install(self):
        link = tarfile.TarInfo("agy-bridge/plugin/helper")
        link.type = tarfile.SYMTYPE
        link.linkname = str(self.home)
        for extra in (link, tarfile.TarInfo(str(self.home / "escaped")), tarfile.TarInfo("agy-bridge/../escape")):
            self.package(extra)
            self.invoke(ok=False)
        self.package(include_skill=False)
        self.invoke(ok=False)
        self.assertEqual(list(self.home.iterdir()), [])

    def test_plugin_conflict_does_not_publish_skill(self):
        wrapper = wrapper_path(self.home)
        wrapper.parent.mkdir(parents=True)
        wrapper.write_text("existing")
        self.invoke("--local", ok=False)
        self.assertEqual(wrapper.read_text(), "existing")
        self.assertFalse(self.skill.exists())
        self.assertFalse(plugin_dir(self.home).exists())

    def test_invalid_action_and_skill_parent_link(self):
        self.invoke("unknown", ok=False)
        (self.home / ".agents").symlink_to(self.work)
        self.invoke("--local", ok=False)
        self.assertFalse(plugin_dir(self.home).exists())
        self.assertFalse(wrapper_path(self.home).exists())
