---
name: delegate-to-antigravity
description: 仅在用户显式调用 delegate-to-antigravity 时使用。将任务委派给 Antigravity 桌面会话或接管已有任务。不得根据任务类型、复杂度或耗时自动启用。
disable-model-invocation: true
---

# 委派任务到 Antigravity 桌面端

用户可在 Codex 输入 `$delegate-to-antigravity`、在 Pi 输入 `/skill:delegate-to-antigravity` 或从菜单选用。仅提及 Antigravity 或讨论本 Skill 不触发委派。授权范围内的后续批次、恢复和修复无需重复确认。

将明确的实现、修复、测试或实验交给已有 Antigravity 项目中的 Gemini。委派方负责澄清需求、设计决策、独立验收和用户指定亲自完成的工作。允许工作流要求的只读评审，禁止递归委派实现、自动创建项目或切换工作区。

## 1. 选择会话或接管已有任务

在 Antigravity Server 所在主机上以同一用户调用 `agy-bridge`，优先使用 `$HOME/.local/bin/agy-bridge`。按 JSON 的 `ok` 读取 `data` 或 `error.code`。退出码 0 仅表示取得响应。

| 操作 | CLI |
| --- | --- |
| 查找项目和工作区 | `agy-bridge projects --json` |
| 列出项目会话 | `agy-bridge sessions --project "$project" --json` |
| 核对已有会话 | `agy-bridge status --session "$cid" --json` |
| 新建会话并派发 | `agy-bridge start --project "$project" --title "$title" --stdin --json` |
| 向原会话续发 | `agy-bridge send --session "$cid" --expect-project "$project" --expect-environment "$expected_env" --stdin --json` |
| 查询任务 | `agy-bridge status "$task_id" --json` |
| 等待结果 | `agy-bridge wait "$task_id" --timeout 10800 --json` |

- **已有任务**用可信的原 `task_id` 直接等待，不重新派发。仅查进度时返回任务快照即可。不能用 `conversation_id`、`active_task_id` 或最新回复认领某轮结果。
- **新任务**在已确认的项目和工作区用 `start` 新建会话，不复用无关的空闲会话。默认工作区省略 `--environment`，指定 worktree 时加 `--environment "$env_id"`。
- **续做或打回修复**沿用原 `conversation_id`。先核对会话归属和占用，确认 `activity=clear` 后再用 `send`。`expected_env` 取原环境 ID，`environment_id=null` 时取 `default`，字段缺失时先核实。
- 优先使用用户指定的 ID，其次沿用已核实的绑定。列表按 `next_cursor` 加 `--cursor` 翻页，名称仅供筛选，不从本地路径推断 ID。重名或 `coverage=partial` 时用确切 ID 复核，仍有歧义再请用户选择。
- 遇到 `busy`、`activity_unknown` 或目标冲突时不抢占、不换会话。区分宿主套接字权限受限、插件未启用和上游不可用，按实际错误报告。

## 2. 分批并选择工作流

续做前先核对已有成果和正在执行的任务。按方案顺序、依赖和风险划分批次，简述理由。低风险或共同交付一项功能的相邻阶段可合并。关键接口、并发和生命周期改动宜单独验收。若前序结果决定后续设计，先验收再继续。**不得跨越用户或方案指定的独立验收点和停止点。**

优先遵循用户和项目指定的普通执行或工作流，不可静默替换。没有工作流要求时直接派发普通任务。Bridge 发送普通用户消息，指定 Skill 时在正文写明目标端可读的文件路径和执行要求，不依赖桌面自动展开斜杠命令。指定工作流不可用时停止并报告。

按用户要求为 `start` 或 `send` 加 `--model "$model"`，支持 `neon-high`、`neon-xhigh` 或完整模型 ID。未指定时省略该参数，沿用服务默认设置。

## 3. 记录基线并写清任务

- 保留初始基线。每批开发或修复前记录目标工作区路径、项目 ID、已知的会话 ID、`git rev-parse HEAD`、`git status --short`、`git diff --stat` 和 `git diff --cached --stat`，不新建分支或 worktree。非 Git 项目或纯实验记录输入配置和预期产物。
- 正文须自包含，写清目标、方案路径、前序结论、文件范围与禁区、停止点、验收命令与标准、是否提交及粒度、返回要求。多阶段要求 Antigravity 逐阶段实现、验证并按约定评审和提交，到本批结束即停。
- 是否提交及提交粒度依次遵循用户要求、项目规范和所选工作流。均未指定时保留改动，不自动提交。只读任务禁止修改和提交，探索实验默认不提交临时脚本、日志和数据。
- 保留原有修改与暂存，核对 diff 后仅提交本任务改动，无法分离时报告冲突。遵守 `.gitignore` 和项目提交规范，不提交空改动或验证失败的改动。未经明确授权不得改写历史或 `git push`。
- 正文用 UTF-8，最多 64 KiB，续发时不能以连字符开头。消息在桌面可见，续发正文还可能短暂出现在进程参数中，不放入凭据。

## 4. 单次派发与静默等待

**派发成功后立即阻塞等待。等待期间不进行任何推理，不执行等待以外的操作，直到任务进入终态。** 只有用户主动干预、需要人工操作或出现明确异常时才中断静默等待。耗时长本身不构成异常。

### 派发

- 每批只选一条派发命令，执行一次。将 `printf '%s' "$prompt"` 的输出通过管道交给表中的 `start` 或 `send`。立即记录 `data.task_id`、已知的会话 ID、项目、工作区和 `delivery`，再单独执行 `wait`。
- 派发中断时从 `error.task_id` 或标准错误查找预分配 ID，只查原任务。可能已发出却无可信 ID 时报告投递未知，禁止重发。明确拒绝时报告原因，不通过数据库、私有 RPC 或其他通道补发。

### 静默等待

- 用表中的 `wait` 阻塞等待。不要定时唤醒模型、汇报“仍在等待”、查 Git 或会话日志、审查中间改动、提前准备或执行验收。宿主提前交还控制权时只续等原调用或进程。`wait_outcome=timeout` 仅表示本次等待到期，继续等待原任务 ID。
- **Codex** 使用 `functions.exec` 时，外层 `yield_time_ms` 应覆盖 CLI 等待并留出余量，如 `10860000`。若 `exec_command` 返回 `session_id`，在同一次工具调用内循环用 `write_stdin` 传空字符串续等，保留完整输出和退出码，只向模型返回最终结果或异常。
- **Pi** 使用 Bash 工具时，显式设置比 CLI 等待更长的 `timeout`，或缩短单次 CLI 等待。支持后台完成通知时等通知后读取原进程结果，不轮询命令状态。

### 恢复与终态

- 等待中断后凭原 `task_id` 恢复。`wait_outcome=attention` 时请用户在桌面处理，之后复查原任务。审批和停止由用户在桌面操作，中断本地等待不会取消桌面任务。
- `wait_outcome=uncertain` 会立即返回。仅当刚新建、`delivery=created_only`、会话已知且无明确错误时，在一次工具调用内间隔 1、2、4、8、16 秒用任务 `status` 复查，状态变化即按新状态处理。恢复执行后继续阻塞等待。
- 仍不确定、`stale=true` 或 `task_unavailable` 时保留原 ID 和原因，暂停派发。`background_canceled` 表示后台命令已取消，即使会话恢复 `clear` 也不自动重试。
- `wait_outcome=finished` 时检查 `state`。`failed` 核查错误和已有成果，`canceled` 不自动重启。只有 `completed` 才回收正文。会话 `IDLE`、进度消息和工具退出都不足以判定完成。
- 从 `data.result.text` 开始，按 `result.next_offset` 用 `agy-bridge status "$task_id" --offset "$next_offset" --limit 16384 --json` 逐页拼接，直到偏移为 `null`。核对任务归属、`requested_model`、`actual_model` 和警告。缺页或归属不明时报告结果不完整，模型不符时如实说明，不换模型重发。

## 5. 委派方逐批独立验收

- 对照本批基线检查 `<baseline>..HEAD` 的 `git log`、`git diff --stat` 和 `git diff`，核对提交归属。结合 `git status` 检查未暂存、已暂存和未跟踪文件，排除原有改动。逐阶段检查范围和标准，亲跑关键验证或核查产物。Gemini 汇报、内部评审或工作区干净均不足以判定通过。
- 未通过时向原会话定向打回，附证据、文件位置、修法建议和回归标准。前轮已提交时优先新建修复提交。反复修复仍无进展时停止重试，在授权范围内接手或报告阻塞。用修复任务的新 ID 回收结果，重新验收整批，包含原改动和修复。
- 通过后简报各阶段提交、实际模型及验证结果，按实现质量和新风险调整剩余批次，自动继续。遇指定停止点、人工验收、取消、状态未知或未解决的阻塞时停止。
- 全部授权阶段通过后，对照初始基线检查累计改动，按改动范围和风险执行回归验证，汇总各阶段结论、修复和未验证项。
