# Antigravity Bridge

让 Codex 或 Pi 把任务交给 Antigravity 桌面端的 Gemini。你可以在已有项目中新建会话、接着原会话工作，在桌面查看进度、审批或接手。委派方通过 `agy-bridge` 等待结果并独立验收。

## 一键安装

在 **Antigravity Server 所在的 Linux 主机**上，用运行 Server 的普通用户执行。远程开发时在远端运行。需要 Bash、curl 和 Python 3.11+，无需 Git 或 sudo。

```bash
(set -o pipefail; curl -fsSL https://raw.githubusercontent.com/Grosser-Kurfuerst/Antigravity-mcp/master/install.sh | bash)
```

命令会执行仓库的[安装脚本](install.sh)。脚本下载最新正式 GitHub Release 的 `agy-bridge.tar.gz`，按 GitHub 提供的 SHA-256 摘要校验后安装。首个正式版发布前使用固定版本 [`b024cac`](https://github.com/Grosser-Kurfuerst/Antigravity-mcp/commit/b024cac8512d3837d736ac0599b1226ba309e042) 和脚本内置的校验值。下载或校验失败时停止。

| 组件 | 安装位置 |
| --- | --- |
| 全局插件，含 Sidecar 和 Stop Hook | `~/.gemini/config/plugins/antigravity-bridge/` |
| CLI | `~/.local/bin/agy-bridge` |
| Codex 和 Pi 共用的[委派 Skill](skills/delegate-to-antigravity/SKILL.md) | `~/.agents/skills/delegate-to-antigravity/` |

已有同名 Skill 文件、目录或软链接会原样保留。首次安装后完成两步即可使用。

1. 在 Antigravity App 的插件管理中启用全局插件 **Antigravity Bridge**，在 **Automations** 确认同名 Sidecar 正在运行。
2. 执行 `~/.local/bin/agy-bridge projects --json`，返回 `"ok": true` 即已连通。重新打开 Codex 会话，或在 Pi 执行 `/reload`。

## 让 Agent 安装

也可以在运行 Server 的主机上把下面的提示词交给 Codex 或 Pi。

```text
请为我安装并验证 Antigravity Bridge，包括全局插件、CLI 和委派 Skill。
1. 确认当前主机和用户与 Antigravity Server 一致，检查 Linux、Bash、curl 和 Python 3.11+。若已安装插件，先等任务结束并请我在 App 停用插件。
2. 将 https://raw.githubusercontent.com/Grosser-Kurfuerst/Antigravity-mcp/master/install.sh 下载到临时目录，检查脚本后用 Bash 运行，结束后清理临时目录。保留已有 Skill 和本地修改，不额外安装其他 Skill。
3. 验证 ~/.local/bin/agy-bridge --help，检查 ~/.agents/skills/delegate-to-antigravity/ 下的 SKILL.md 和 agents/openai.yaml，说明如何让当前客户端重新加载。
4. 请我在 App 启用 Antigravity Bridge 并确认 Automations 中同名 Sidecar 运行。等我确认后执行 ~/.local/bin/agy-bridge projects --json，检查 ok 和 data，报告连通性、安装路径及未验证项。
全程不使用 sudo，不改审批设置，不重启 Server，不发送测试消息。
```

## 开始委派

在桌面打开目标项目后，替换示例里的项目名或会话 ID。第一条用于 Codex，第二条用于 Pi。

```text
$delegate-to-antigravity 在项目 my-app 的默认工作区新建会话，用 neon-high 按 docs/plan.md 实施第 1～3 阶段，验收后停止。
/skill:delegate-to-antigravity 在会话 <conversation_id> 中用 neon-xhigh 修复刚才的并发问题，跑回归并独立验收。
```

公开版默认直接派发，按批独立验收，无需额外的实施 Skill。可指定目标端已有的工作流。未指定模型时沿用服务默认设置。详见[委派规则](skills/delegate-to-antigravity/SKILL.md)、[CLI 参数与返回值](docs/design.md#2-对外契约)和[文档索引](docs/README.md)。

## 更新与卸载

先等任务结束，在 App 停用插件并确认 Sidecar 已停止。停用后旧任务 ID 会失效。

- **更新**时重新执行一键安装命令，再到 App 启用插件。个人 Skill 独立保存，请对照[公开版](skills/delegate-to-antigravity/SKILL.md)手动合并更新。若旧版使用软链接，先核对指向，仅移除链接后再安装独立副本。
- **卸载**时执行以下命令。卸载保留委派 Skill 和桌面会话。

```bash
(set -o pipefail; curl -fsSL https://raw.githubusercontent.com/Grosser-Kurfuerst/Antigravity-mcp/master/install.sh | bash -s -- uninstall)
```

## 从本地源码安装

已有完整源码或需要离线安装时，在仓库根目录运行 `bash install.sh --local`，直接使用当前目录的插件、CLI 和委派 Skill。只安装插件和 CLI 可用 `bash scripts/install.sh install`。本地卸载用 `bash scripts/install.sh uninstall`。
