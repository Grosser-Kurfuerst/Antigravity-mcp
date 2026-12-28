# Antigravity Bridge

让 Codex 或 Pi 把任务交给 Antigravity 桌面端的 Gemini。你可以在已有项目中新建会话、接着原会话工作，在桌面查看进度、审批或接手。委派方通过 `agy-bridge` 等待结果并独立验收。

需要 Linux、Python 3.11+。在 **Antigravity Server 所在主机**上，用运行 Server 的普通用户安装和调用。远程开发时，在远端执行以下步骤。

## 让 Agent 安装

在本仓库根目录打开 Codex 或 Pi，复制以下整段提示词。请保留仓库目录，委派 Skill 会链接到这里。插件首次启用需要你在桌面确认。

```text
请在当前仓库为我安装并验证 Antigravity Bridge，包括桌面插件、CLI 和委派 Skill。

1. 核对当前主机和用户与 Antigravity Server 一致，确认 Linux、Python 3.11+。检查 scripts/install.sh 与 skills/delegate-to-antigravity/SKILL.md。升级前，等任务结束并请我在 App 停用插件。不要覆盖同名的其他文件或本地修改。
2. 运行 bash scripts/install.sh install，用 ~/.local/bin/agy-bridge --help 验证入口。按 README 的手动安装示例，把仓库的 skills/delegate-to-antigravity 软链接到 ~/.agents/skills/delegate-to-antigravity。验证链接和 SKILL.md，说明如何让当前客户端重新加载。
3. 检查 Antigravity 已加载的 Skill 目录及 ~/.gemini/config/skills.json 中的配置。优先复用 implementation-review-loop 和 implement-plan-iterations。若本机已安装但未注册，只将缺少的目录链接到 ~/.gemini/config/skills/ 下的同名位置。若本机没有，先完成其余步骤，向我索取可信来源后再补装。不要改写这两个 Skill。
4. 提醒我在 App 启用全局插件 Antigravity Bridge，并在 Automations 确认同名 Sidecar 运行。等我确认后执行 ~/.local/bin/agy-bridge projects --json，检查 ok 和 data，报告插件连通性、各 Skill 的路径及未验证项。
全程不使用 sudo，不改审批设置，不重启 Server，不发送测试消息。
```

## 手动安装

在准备长期保留的仓库根目录执行。插件和 CLI 由安装脚本复制，Codex 与 Pi 通过软链接共用[委派 Skill](skills/delegate-to-antigravity/SKILL.md)。

```bash
(
  set -e
  src="$PWD/skills/delegate-to-antigravity"
  dst="$HOME/.agents/skills/delegate-to-antigravity"
  test -r "$src/SKILL.md"
  bash scripts/install.sh install
  "$HOME/.local/bin/agy-bridge" --help
  mkdir -p "$HOME/.agents/skills"
  if ! [ "$src" -ef "$dst" ]; then ln -sT "$src" "$dst"; fi
)
```

1. 在 Antigravity App 的插件管理中启用全局插件 **Antigravity Bridge**，在 **Automations** 确认同名 Sidecar 正在运行。
2. 运行 `~/.local/bin/agy-bridge projects --json`，返回 `"ok": true` 即已连通。重新打开 Codex 会话，或在 Pi 执行 `/reload`。
3. 如需自动评审或分阶段实施，把另行取得的 `implementation-review-loop` 和 `implement-plan-iterations` 两个 Skill 目录放入 Antigravity 已加载的目录（如 `~/.gemini/config/skills/`）。已有可用副本时跳过。普通委派不依赖它们。

升级或卸载前，先等任务结束并在 App 停用插件，停用后旧任务 ID 会失效。升级时重新执行安装步骤。卸载用 `bash scripts/install.sh uninstall`，再移除确认指向本仓库的委派 Skill 软链接。

## 开始委派

在桌面打开目标项目后，替换示例里的项目名或会话 ID。第一条用于 Codex，第二条用于 Pi。

```text
$delegate-to-antigravity 在项目 my-app 的默认工作区新建会话，用 neon-high 按 docs/plan.md 实施第 1～3 阶段，验收后停止。
/skill:delegate-to-antigravity 在会话 <conversation_id> 中用 neon-xhigh 修复刚才的并发问题，跑回归并独立验收。
```

简单任务直接派发，复杂单阶段选用 `implementation-review-loop`，同批多阶段选用 `implement-plan-iterations`。也可以在请求中指定工作流。详见[委派规则](skills/delegate-to-antigravity/SKILL.md)、[CLI 参数与返回值](docs/design.md#2-对外契约)和[文档索引](docs/README.md)。
