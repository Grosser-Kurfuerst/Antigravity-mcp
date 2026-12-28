---
name: delegate-to-antigravity
description: 仅在用户显式调用 delegate-to-antigravity 时使用。通过 agy-bridge 在 Antigravity 桌面项目中新建或续发任务、接管等待并独立验收。讨论工具或安装 Skill 时不派发。
disable-model-invocation: true
---

# 委派给 Antigravity

在 Codex 用 `$delegate-to-antigravity`，在 Pi 用 `/skill:delegate-to-antigravity`。委派方负责需求、设计决策、验收和用户指定亲自完成的工作。仅在授权范围内自动推进后续批次和修复。禁止从目标 Antigravity 会话递归委派。

## 1. 区分接管、续发和新建

在运行 Antigravity Server 的主机上以同一用户调用 CLI。下文的 `agy-bridge` 优先使用 `$HOME/.local/bin/agy-bridge`。所有命令加 `--json`，成功读 `data`，失败看 `error.code`。退出码 0 只说明拿到了响应。

- **查询或接管已有任务**时，只查进度就用 `agy-bridge status "$task_id" --json` 返回快照。接管等待时凭原 `task_id` 直接进入第 4 节，不发新消息。
- **向已有会话续发**时，沿用原 `conversation_id`，包括延续上下文和打回修复。用 `agy-bridge status --session "$cid" --json` 核对项目、工作区和占用情况。会话 ID 不能代替任务 ID，不能凭最新回复或 `active_task_id` 认领某轮结果。
- **独立新任务**用 `start` 在已确认的项目和工作区新建会话。不要随意复用空闲会话、创建项目或切换 worktree。

用 `agy-bridge projects --json` 和 `agy-bridge sessions --project "$project" --json` 查找目标。按 `next_cursor` 用相同参数加 `--cursor` 翻页。优先用户指定的 ID，其次是已核实的绑定。列表不提供可靠的本地路径映射。名称仅用于筛选，重名、`coverage=partial` 或归属不清时，先用确切 ID 复核，仍有歧义才请用户选择。

`environment_id: null` 表示默认工作区，缺字段表示尚未核实。已有会话沿用原环境。遇到 `busy`、`activity_unknown`、目标冲突或服务不可用时报告原因，不抢占、不换会话重试。区分宿主套接字权限受限与插件未启用。

## 2. 按批选择实施 Skill 和模型

按依赖、风险和用户指定的验收点分批。共同交付一个功能的相邻阶段可以合并。关键接口、并发和生命周期变更宜单独验收。先说明分批理由，前一批通过后再派下一批，不跨越停止点。

用户指定的工作流或普通执行优先。否则每批按实际范围选一次，定向修复时重新判断。

| 本批工作 | 交给 Antigravity 的工作流 |
| --- | --- |
| 文档、简单修改、小修复、单独测试或实验 | 直接写任务 |
| 单个复杂阶段、需要实现与评审的功能、复杂修复或重构 | `implementation-review-loop` |
| 同一批包含多个实施阶段 | `implement-plan-iterations`，其中已包含逐阶段评审 |

**由 Antigravity 执行选中的 Skill。** Bridge 发送普通用户消息，不依赖桌面自动展开斜杠命令。派发前核实目标端能读取的 `SKILL.md` 路径，多阶段还要核实依赖的 `implementation-review-loop`。只在正文开头点名一个工作流。按以下示例替换实际路径，再补齐本批任务。

- `/implement-plan-iterations 请先读取 ~/.agents/skills/implement-plan-iterations/SKILL.md 及其依赖，按该工作流仅实施第 1～3 阶段。逐阶段验证、独立评审、提交，到第 3 阶段结束即停。`
- `/implementation-review-loop 请先读取 ~/.agents/skills/implementation-review-loop/SKILL.md 并执行。仅修复下述并发问题，完成验证和只读评审后停止。`

自动选用的 Skill 缺失时，可改用普通任务，写明逐阶段验证、评审和停止要求，并告知用户。若用户指定的工作流或必需的只读 `reviewer` 不可用，要求目标端停止并报告缺口，不以自审代替独立评审。回收时核实实际执行的工作流、评审结论和未完成项。

按用户指定的模型执行。未指定时常规工作用 `neon-high`，复杂架构、并发或高风险重构用 `neon-xhigh`。用户要求沿用服务默认时省略 `--model`。

## 3. 记录基线，单次派发

每批开发或修复前，在对应工作区记录路径、`git rev-parse HEAD`、`git status --short`、`git diff --stat` 和 `git diff --cached --stat`。保留最初基线，非 Git 任务记录输入和预期产物。无法定位目标工作区时先核实，不拿别的工作区验收。

正文写明目标、方案路径、前序结论、文件范围和禁区、停止点、验收命令与标准、提交要求及应返回的证据。遵循用户和项目的 Git 约定。默认每阶段通过验证和所需评审后仅提交该阶段改动，保留已有修改和暂存。只读任务不改文件、不提交，未经授权不推送。允许工作流要求的只读评审，禁止递归转派实现。

用标准输入传递正文，最多 64 KiB，续发正文不要以连字符开头。正文会在桌面显示，续发时还可能短暂出现在进程参数中，不放入凭据。**每批只选下列一条命令执行一次。**

```bash
# 新建，默认工作区省略 --environment，指定 worktree 才加 --environment "$env_id"
printf '%s' "$prompt" | agy-bridge start --project "$project" --title "$title" --model "$model" --stdin --json

# 续发，expected_env 为 default 或原 worktree 的环境 ID
printf '%s' "$prompt" | agy-bridge send --session "$cid" --expect-project "$project" --expect-environment "$expected_env" --model "$model" --stdin --json
```

立即保存 `data.task_id`、会话 ID、项目、工作区和投递状态，再单独等待。写入后断连时从 `error.task_id` 或 stderr 找预分配 ID，只查原任务。可能已发出却无可靠 ID 时，报告投递未知，禁止重发。不要通过数据库、私有 RPC 或其他通道补发。

## 4. 静默等待和结果回收

运行 `agy-bridge wait "$task_id" --timeout 10800 --json`。长等待期间不推理、不查 Git、不提前验收、不汇报“仍在等待”。仅在用户干预、需要人工操作或明确异常时中断。

- 宿主等待时限应覆盖 CLI 超时并留出余量。Codex 的 `functions.exec` 可设 `yield_time_ms: 10860000`。若 `exec_command` 提前返回 `session_id`，在同一次工具调用内循环用 `write_stdin` 传空字符串续等原进程，保留全部输出和退出码。Pi 的 Bash 工具有时限时，延长工具时限或缩短单次 CLI 等待。
- `wait_outcome=timeout` 只结束本次等待，继续等原 ID。`attention` 时请用户在桌面处理，之后复查原任务。停止本地等待不会取消桌面工作，审批和停止均由用户操作。
- `uncertain` 会立即返回。若刚创建且仅有 `created_only`、已知会话、无明确错误，可在一次工具调用内间隔 1、2、4、8、16 秒用 `agy-bridge status "$task_id" --json` 复查，状态变化即按新状态处理。恢复为执行中则继续阻塞等待。不要紧循环调用 `wait`。
- 仍不确定、失联（`stale=true`）或重启后返回 `task_unavailable` 时，保留原 ID 和原因，暂停自动派发。`background_canceled` 表示后台命令已取消，即使会话恢复 `clear` 也不自动重试。用户另行要求续做时再核对原会话。
- `finished` 还须检查 `state`。`failed` 核实错误和已有产物，`canceled` 不自动重启。只有 `completed` 才回收本轮正文。会话 `IDLE`、进度消息和工具退出都不能代替任务结果。

完成时先取 `data.result.text`。若 `result.next_offset` 非空，按返回值运行 `agy-bridge status "$task_id" --offset "$next_offset" --limit 16384 --json`，依次拼接直至 `null`。核对任务与目标归属、`requested_model`、`actual_model` 和警告。缺页或归属不明时不宣称结果完整，模型不符时如实说明，不自动换模型重发。

## 5. 逐批独立验收

对照本批基线检查 `git log "$baseline"..HEAD`、`git diff "$baseline"..HEAD` 和工作区里的暂存、未暂存及未跟踪文件，亲自运行关键验证或检查产物。Gemini 的完成回复和内部评审不能替代验收。

未通过时将证据、文件位置、修复范围和回归标准发回原会话，取得新的任务 ID 后重新验收整批。同一问题连续两次打回仍未解决时，委派方在原授权内接手。遇人工验收点、取消、状态未知或未解决阻塞时停止推进。

每批通过后简报实际提交、模型和验证结果。所有授权批次结束后，对照初始基线核查累计改动，运行覆盖交付范围的回归，列出修复和未验证项。
