# Antigravity Bridge 首版实现计划

本文按开发顺序说明要写哪些文件、如何联调以及每一步怎样验收。对外行为以[需求 A1–A9](requirements.md#5-首版验收)和[命令契约](design.md#2-对外契约)为准，实测依据见[联调记录](validation.md)。以下路径、函数和测试均是目标设计，不能据此认定已交付。

先在隔离项目跑通 **CLI → Sidecar → 只读会话查询** 和 **Stop Hook → Sidecar**。再实现派发与回收。在这两条只读路径通过前，可以用模拟服务开发派发逻辑，不能将它视作桌面联调成功。首版不开发 MCP 服务，不读取 Antigravity 数据库，内部等待 RPC 只保留接口位置。

## 1. 代码布局和实施顺序

使用 Linux、Python 3.11+ 和标准库。一个发行包同时提供命令行入口和全局插件。核心状态只存在于常驻 Sidecar，短命令共享同一实例。下表路径相对仓库根目录。

| 阶段 | 目标文件 | 负责的行为 | 运行代码估算 |
| --- | --- | --- | --- |
| P0 连通性 | `bin/agy-bridge`、`plugin/{__main__,cli,ipc,sidecar,hook}.py`，插件及 Sidecar 清单 | 参数解析、只读查询、通知接收、单实例和连接检查 | 350–550 行 |
| P1 目标与派发 | `plugin/{targets,conversations,tasks}.py`，补齐 CLI 派发分支 | 项目和环境查找、列表分页、会话占位、两条派发路径、受理回执 | 350–550 行 |
| P2 结束与回收 | `plugin/{observer,transcript}.py`，扩展 `tasks.py` | 输入归属、后台活动、Stop 复核、快照和等待 | 400–700 行 |
| P3 异常与交付 | 上述模块、`scripts/install.sh`、`README.md` | 取消与恢复、资源限制、脱敏、安装与卸载 | 200–350 行 |

预计运行代码共 1,300–2,150 行，按最终规模计算，含可复用初稿，不含测试、打包脚本和文档。阶段之间允许提前实现下一阶段所需的最小函数，例如 P0 先提供 `GetConversation` 和读取记录末端的能力。每阶段将相应的 `tests/` 用例与功能一起提交。仅在整体验收通过后发布。

## 2. P0 先跑通真实入口

### 2.1 进程和本机协议

1. `plugin/plugin.json`、`plugin/hooks.json`、`plugin/sidecars/bridge/sidecar.json` 一起部署到 Antigravity 的全局插件目录。先在临时目录测试安装布局。工作区插件不能代替全局 Sidecar，启用流程见[官方说明](https://antigravity.google/docs/sidecars/#sidecars-in-plugins)。
2. `bin/agy-bridge` 从已安装位置定位插件，用 `python3 -I -B <插件目录> cli` 转发参数。Hook 在插件根目录执行 `python3 -I -B . hook`，Sidecar 在自身目录执行 `python3 -I -B ../.. sidecar`。三个分支按需导入模块。CLI 和 Hook 不需要 Server 连接凭据。
3. `ipc.py` 统一计算用户主目录下的 `.agy-bridge/`。Sidecar 检查属主和目录权限 `0700`，独占目录锁后才清理遗留套接字。`control.sock` 处理 CLI 请求，`stop.sock` 只接收通知，均为 `0600`。两端用 `SO_PEERCRED` 核对 UID，拒绝符号链接。退出时只清理自己绑定的套接字。
4. `sidecar.py` 用 `asyncio.start_unix_server` 监听。每个控制连接先由服务端发送协议版本和实例 ID。CLI 核对后发一个请求，服务端返回一个[标准响应](design.md#2-对外契约)并关闭连接。按 UTF-8 JSON 加换行分帧，拒绝超长、截断、未知版本或未知操作。只有控制连接握手，Hook 只写一帧。
5. 第一条真实命令实现 `status --session ID`。Sidecar 通过随附文档的 `ConversationService.GetConversation` 核对返回 ID、顶层身份、归档标志、项目和环境，再取 `state.runState`。仅根据已核实的 ID 定位会话记录。CLI 返回元数据和 `active_task_id`，不返回会话正文。

以下为一次控制连接的首帧、请求和响应示例。六种操作名与子命令相同。`--session` 映射为 `conversation_id`，`--project` 和 `--environment` 映射为 `project_id` 和 `environment_id`，两个预期值使用 `expected_project_id` 和 `expected_environment_id`。位置参数、正文、超时分别映射为 `task_id`、`prompt`、`timeout_seconds`。`--json` 和 `--stdin` 只影响 CLI。

```jsonl
{"version":1,"instance_id":"instanceA"}
{"version":1,"instance_id":"instanceA","request_id":"request1","op":"status","args":{"conversation_id":"conversationA"}}
{"version":1,"ok":true,"data":{"conversation_id":"conversationA","project_id":"projectA","environment_id":null,"run_state":"RUN_STATE_IDLE","active_task_id":null}}
```

`cli.py` 在建连前解析参数并限量读取标准输入。`--json` 下解析错误也必须走 JSON 错误输出，避免 `argparse` 默认直接打印帮助后退出。客户端和服务端都校验参数，不将用户给定的命令、URL、文件路径或 RPC 方法名透传给上游。帮助及输入错误无需插件在线。

### 2.2 Stop Hook 和扩展接口

`hook.py` 启动时记录单调时钟，生成一次性事件 ID。只处理 `hookEventName=Stop`，提取 `conversationId`、可选的 `rootConversationId`、布尔型 `fullyIdle` 和 `terminationReason`。拒绝无效 ID、子会话和类型异常的事件。缺少根 ID 时由 Sidecar 根据已核实的顶层会话匹配。原始正文、路径、错误内容和凭据不进入通知。连接和写入均设短超时，成功或失败都输出 `{}` 并退出，不重试、不修改审批。

Sidecar 按会话将通知送到当前观察窗口。`observer.py` 只需要一个异步接口，下面的 `Activity` 是执行活动证据。

```python
from dataclasses import dataclass
from typing import Protocol

@dataclass(frozen=True)
class Activity:
    fully_idle: bool
    reason: str | None = None

class ActivitySource(Protocol):
    async def next_activity(self) -> Activity: ...
```

每个来源绑定一个会话和一次派发窗口。`StopInbox` 是首版唯一实现。先按事件 ID 去重并按窗口过滤，再把有效事件串行交给观察器。不能仅保存最后一个布尔值而丢失中途取消、错误或恢复运行的证据。未受管会话直接丢弃，新建请求在途时适用 P1 的短暂缓冲规则。

未来若允许采用只读等待 RPC，可在此提供另一种来源。只确认空闲时返回 `Activity(True, None)`，不得补造 `NO_TOOL_CALL`。超时或断连不产生结束信号。首版不提供内部等待 RPC 的客户端、开关、启动探测或自动回退。只用模拟来源检验接口边界。

**P0 验收。** `test_cli.py` 覆盖离线帮助、错误码和 JSON 单对象。`test_ipc.py` 启动真实 Unix Socket，验证双实例、错误属主或模式、断连、超长帧和通知通道拒绝控制请求。`test_hook.py` 按清单启动短进程，核对字段白名单、超时放行和子会话过滤。随后在隔离项目用终端、Codex 和 Pi 分别查询同一手建会话，核实 Sidecar 能读项目配置和记录。用临时测试监听器只观察该会话的一次真实 Stop，核对通知后移除监听器。记录失败的权限边界，不自动提权。

## 3. P1 找到正确目标并且只发送一次

### 3.1 适配器

| 函数 | 数据和行为 |
| --- | --- |
| `targets.projects` | 从本机项目配置读取 `id`、`name`、`projectResources.resources` 和可选的 `environments.environments`。只提取必要字段，显式列出默认环境和已知 worktree。按项目 ID 稳定排序，按页返回。配置不全时标明 `coverage=partial` 和原因 |
| `conversations.sessions` | 调用 `ListConversations`，传 `projectId`、`parentConversationId=""`、`includeArchived=false`、`pageSize` 及可选 `pageToken`。逐项复核归属并过滤。游标绑定操作、项目和筛选参数，空页仍传递下一页游标 |
| `conversations.get` | 复用 P0 的只读方法。`--expect-project` 和 `--expect-environment` 是前置断言，不会移动会话。用 `default` 断言默认工作区时区分空环境 ID 和未知字段 |
| `conversations.create` | 一次 `CreateConversation` 同时提交 `projectId`、`prompt=[{"text":"原文"}]` 及指定的 `environmentId`、`title`、`model`。返回后核对创建目标，保存能证明的投递阶段 |
| `conversations.send` | Sidecar 用参数数组启动随附的 `agentapi send-message --as-user [--model=ID] <会话ID> <正文>`。核对退出状态和回执。如果回执没有目标或输入证明，再查已指定会话中新增的输入。禁止调用 shell、改用系统身份或在异常时改走创建路径 |

HTTP 仅使用 Sidecar 运行环境注入的本机地址和凭据。仅允许回环地址，向随附文档的 `/product.v1.ConversationService/<方法>` 发送 HTTP POST，方法白名单为 `ListConversations`、`GetConversation`、`CreateConversation`。设置超时，禁用代理和重定向。项目配置和 transcript 的结构以 2.43.1 为适配基线，未识别的结构必须显式报错或标记覆盖不完整。项目列表缺失时，可由匹配的可信会话元数据核实指定项目，空列表不构成存在证明。

`start` 和 `send` 统一展开 `neon-high`、`neon-xhigh`，省略模型则省略上游参数。CLI 不接收正文位置参数。当前 `agentapi` 续发要求将文本作为子进程参数，同机有权限的进程可能看见。严禁记录命令行，日志和异常均不回显参数。用多行、前导短横线、引号和末尾换行验证逐字传递，无法无损传递的输入要在写入前拒绝。

### 3.2 登记、占位与受理

1. CLI 握手后生成随机 `request_id`，预先算出 `task_id = instance_id + "." + request_id`。Sidecar 校验同一实例，在任何上游写入前按任务 ID 登记 `TaskRecord`。同 ID、相同操作与参数返回已有记录，参数不同报 `request_conflict`。独立调用产生新 ID，不能按相同正文合并。
2. `send` 在同一事件循环内检查并占用会话，竞争者立刻得到 `busy`。占位后核对目标、`runState` 和记录末端。首次接管按[接管条件](design.md#32-两条派发路径)排除未结束的后台任务。记录步骤边界、输入比对信息和观察窗口，再写入上游。派发前发现变化要重新核实。
3. `start` 在写入前登记项目和创建窗口。该窗口仅短暂保留最小 Stop 元数据，回执到达后按准确会话 ID 认领。多个窗口并行时，一个窗口不能清除另一个窗口仍需的事件。创建期间，无法证明早于本次创建的同项目会话暂不允许续发。收到创建结论后结束缓冲。溢出时标记可能丢失事件，不提前放开在途保护。创建响应丢失且没有确切会话 ID 时保留任务为未知，不能按标题认领，也不能永久阻塞整个项目。
4. 已开始提交的动作由 Sidecar 自己持有。客户端退出只断开连接。Sidecar 收到回执后立即返回快照，不等待模型结束。`created_only` 或 `unknown` 有确切会话 ID 时，继续在原边界复核。后续仅在归属核实且唯一匹配到本轮输入时更新为 `accepted`。已确认的失败不会改写。新建和续发共用以下处理规则。

| 可证明的事实 | 返回和后续动作 |
| --- | --- |
| 输入非法、目标不符、会话忙，尚未写入 | 明确拒绝，释放本次占位。CLI 本地错误退出 2，Sidecar 拒绝退出 3 |
| 上游明确拒绝，且没有创建副作用 | 记录 `delivery=rejected`、`state=failed` 和失败阶段，释放本次占位，返回任务快照 |
| 服务确认提交，或记录已唯一确认本次输入 | `delivery=accepted`，等待核实执行结果。不能将受理直接写成 `completed` |
| 只确认建了会话，不能证明首条消息已提交 | `delivery=created_only`，给出会话 ID。明确首条失败则 `failed`，否则 `uncertain`。不补发或删除 |
| 写入后上游超时、响应丢失或目标冲突 | 保留已知 ID 和事实。投递无法确认时 `delivery=unknown`、`state=uncertain`，仅允许核查原请求。实际目标冲突时停止自动交付 |
| CLI 写出请求后与 Sidecar 失联 | 退出 4，返回预分配 ID 和未知投递提示。只用 `status TASK_ID` 核对。即使查不到记录也不得据此自动重发 |

**P1 验收。** `test_targets.py` 覆盖空项目、重名、跨页、错环境和缺字段。`test_dispatch.py` 用本机模拟 HTTP 服务及替身可执行文件统计实际写入次数，检查重复 ID、并发续发、创建时抢发、回执前到达的事件和两段断线。本地校验和占位拒绝路径写入 0 次，允许的同一请求最多写入 1 次。桌面验证 A1、A2、A3 的普通气泡与模型参数、A5 的并发占位以及 A8 的可观察部分。此阶段先在不同空闲会话验证派发，连续两轮回收留到 P2。

## 4. P2 按任务回收完整结果

### 4.1 每个活动会话只有一个观察器

`tasks.py` 维护三种内存记录。`TaskRecord` 以任务 ID 为键，保存目标、投递事实、输入边界、状态和结果快照。`SessionSlot` 以会话 ID 为键，保存当前占位、活动状态和观察版本。`ResultSnapshot` 一经确认不可改写，保留完整正文、输入和回复步骤、请求模型及实际模型。旧任务查询不能重新取会话最后一条回复。

`observer.py` 在收到 Stop、派发回执、记录变化、重连或主动查询时调度一次复核。仅对活动任务退避复查，合并同时到达的唤醒。可先用 `asyncio.to_thread` 读取文件变化和调用有超时的 HTTP 客户端，无需引入文件监听依赖。异步 I/O 不持锁。每次复核携带任务 ID 和观察版本，返回时发现新输入、其他事件或占位变化，丢弃旧读数并重新核对。新事件到达时不能取消已完成的结果快照。

`transcript.py` 从已核实的数据根和会话 ID 计算 `<会话ID>/.system_generated/logs/transcript.jsonl` 和同目录完整记录的路径，拒绝链接和越界路径，只读普通文件。按完整 JSONL 行和 `step_index` 增量消费，保留末尾半行。记录被替换、截断或编号断裂时从已核实的边界重建。无法证明连续性就报告 `uncertain`。不要在事件循环中同步扫描整个历史文件。

### 4.2 把证据变成状态

按下列顺序复核。每一步只更新当前任务，任何正文交付都要通过最后一步。

1. **匹配输入。** 从本轮边界寻找 `USER_INPUT / USER_EXPLICIT`，解析实际用户请求区段并与原文逐字比对，排除服务添加的元数据。不可直接用包含关系或全文去空白。确认唯一输入后保存 `input_step`，释放临时比对正文。额外输入或相同文本竞争无法消歧时返回 `uncertain / ambiguous_input`。
2. **跟踪后台。** 将后台启动记录中的 `<会话ID>/task-<步骤号>` 加入集合，与 Bridge 的 `task_id` 分开。只有来源为系统、发送者和完成消息中的 ID 对应同一任务时才移除。仍在运行的提醒、工具输出伪造的通知以及其他任务的结束均不移除。历史工具行仍为 `RUNNING` 时以对应的完成通知为准。保存最后一条相关完成通知的步骤号。
3. **识别中断。** 归属明确的 `USER_CANCELED` 对应取消，`ERROR` 或明确执行上限对应失败。没有 Stop 时只将本轮新增取消步骤、会话已停止、无其他输入及无后续执行的组合当作取消证据。单个工具报错或审批拒绝不得结束整轮。证据冲突时继续核对。独立记录仍在执行的后台命令，不能因任务已取消而立即放开会话。
4. **确认正常结束。** 只接受关联的 `NO_TOOL_CALL` 且 `fullyIdle=true`，再次取得 `RUN_STATE_IDLE`，后台集合为空。最终步骤须为本轮输入及最后一条相关完成通知之后的 `PLANNER_RESPONSE / MODEL / DONE`，无工具调用且正文非空。未完成的末行阻止结算。Stop 和正文任一先到时保留候选并复查。新的 `fullyIdle=false`、后台启动或新一轮运行使旧的正常结束候选失效。仅看见尚未更新的旧记录时不能丢弃已收到的 Stop。
5. **提交快照。** 检查 `truncated_fields`。普通记录正文被截断时，按相同会话、步骤号、来源和类型读取 `transcript_full.jsonl`。不完整时报告 `result_incomplete`，正文不可分页交付。记录本轮模型序列和最终模型，指定值与实际值不同则返回警告。最后在同一临界区核对任务和观察版本，提交快照并唤醒等待者。

缺少 Stop、原因不明、归属冲突或文件损坏都不能按等待时长推定成功。已知仍有后台活动时保持 `running`。只收到一侧证据时先进入 `verifying`，由观察器安排短暂的退避复查，避免正常的事件乱序让 `wait` 过早返回。复查预算耗尽仍缺 Stop 时报告 `uncertain / missing_stop`，仍缺正文时报告 `uncertain / result_incomplete`。继续观察，迟到的证据可以消除未知状态。调用方的截止时间不改变这些判断。任务结果与是否允许续发按[占位释放规则](design.md#43-占位释放与重新接入)分别判断。

### 4.3 查询、等待与分页

- `status --session ID` 只报告会话活动。`status TASK_ID` 查任务快照，跨实例 ID 返回 `task_unavailable`。不同任务的结果可按任意顺序读取。
- `wait` 对每次连接单独计算单调时钟截止时间。注册等待者和检查当前状态在同一临界区完成，避免丢失刚发生的唤醒。超时、客户端 EOF 或 Ctrl-C 只移除该等待者。不得把调用超时写入任务状态，也不得取消共享观察协程。
- `wait` 在任务正常完成时返回首页，`status TASK_ID --offset N --limit N` 按 Unicode 码点切片。`next_offset` 等于本页起点加实际返回的码点数，最后一页为 `null`。`truncated=true` 仅表示还有下一页。源文件缺失和传输分页是两种独立情况。
- 脚本先判断 `ok`，再检查 `delivery` 和 `state`。`wait_outcome=finished` 也可能对应 `failed` 或 `canceled`。只有 `state=completed` 才读取 `result.text`。测试是否通过仍由调用方独立验证。

**P2 验收。** `test_transcript.py` 和 `test_observer.py` 按[真实事件顺序](validation.md#桌面插话与-stop-hook)制作脱敏样本，覆盖下表。`test_wait.py` 验证两个客户端共享等待、其中一个断开、超时再等、按任务乱序查询和 Unicode 分页。桌面补齐 A3–A6。A4 在手建会话委派一次小改动并独立运行测试，再续发修正要求，核对两轮工作区变化和桌面正文。

| 回放输入 | 必须观察到的行为 |
| --- | --- |
| 两轮正常回复在步骤 12、18 结束，先查第二轮 | 先返回步骤 18 的 XHigh 回复，再返回步骤 12 的 High 回复 |
| 进度后空闲、长任务提醒、两个后台任务陆续结束 | 未收到最后一项完成通知及后续最终回复前，交付次数为 0 |
| 步骤 55 和 57 收到 `false`，56 出现人工输入，59 收到 `true` | 不返回进度或人工回复。缺少独立归属证据时报告 `ambiguous_input` |
| 正文先到、Stop 先到、末行分两次写入、Stop 重复或迟到 | 完整证据齐备时只提交一次。旧事件、子会话事件和空闲信号单独出现均不能完成任务 |
| 普通正文被截断，完整记录有 8,299 个字符、120 个编号行 | 按默认大小得到 4,096、4,096、107 个字符，拼接后逐字相同。完整记录也损坏时不交付部分正文 |
| 模拟来源仅返回 `Activity(True, None)` | 不推断自然结束，不发起任何内部 RPC |

## 5. P3 验收异常与发布

1. **终止和恢复。** `test_recovery.py` 分别注入命令拒绝、退出码非零、执行器错误、前台取消、后台仍在运行、取消事件全部缺失。测试中断 CLI、Sidecar 重启和 Server 重启。断线期间只读已确认快照，未确认结果保留证据。恢复时核实目标和输入边界，禁止自动补发。Sidecar 重启后旧任务不可恢复，必须明确报告。
2. **资源与保密。** 对控制帧、Hook 输入、单行记录、并发观察数、结果快照和总内存分别设上限。控制帧须容纳允许的最大单页响应，包括 JSON 转义产生的额外字节。用长输入、长会话和慢连接测定配置，并在发布说明列出有效值。超限显式拒绝或报告无法完整回收，不驱逐已经承诺保存的快照。向测试环境注入虚构凭据，扫描日志、标准输出和标准错误，敏感字段命中时阻止泄露。人读模式还要转义不可信的终端控制序列。
3. **打包。** `scripts/install.sh` 将同版本插件及 CLI 安装到用户级位置，先检查依赖、目录归属和冲突，不覆盖其他同名文件。由用户在 App 中审阅并启用。验证从不同工作目录运行、插件禁用后可诊断、重新启用不接管旧任务。卸载只移除本项目的安装和运行文件，保留用户项目、会话和工作区。
4. **发布判据。** 先用 `python3 -B -m unittest discover -s tests -v` 跑离线测试，再按[首版验收](requirements.md#5-首版验收)和[联调计划](validation.md#5-cli-实现后的首版验收)在隔离项目执行真实流程。按 A1–A9 记录版本、入口、预期与实际状态、上游写入次数及脱敏证据。不能用模拟通过替代桌面行为。

**P3 验收。** A7 要实测等待审批、允许后继续、拒绝后正常解释和桌面停止。另用受控故障验证执行器错误，与命令退出非零分开记录。若某条取消路径既无 Stop 也无可归属步骤，正确行为是 `uncertain`，该取消识别用例仍标未通过。A8 分别模拟服务不可用、模型被拒绝、已建会话但首条发送失败、创建后丢失响应与受理后断线，确认没有第二次上游写入。A9 要验证跨终端恢复等待以及重启后的旧 ID 隔离。上述缺口必须列入验收记录。
