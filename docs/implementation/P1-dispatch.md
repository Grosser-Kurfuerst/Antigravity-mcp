# P1 目标与派发

**入口条件。** 已有[共同契约](README.md)中的 CLI、P0 的本机控制通道和通知收件箱。`conversations.get(cid)` 能按确切 ID 验证普通顶层会话，`post(method, body)` 已限定回环地址和凭据。本阶段预计 350–550 行，完成 `projects / sessions / start / send / status`，将任务及观察窗口交给 P2。不得为缺少最终回复的任务虚构完成或擅自释放占位。

## 1. 实现目标适配器

### 项目与环境

`plugin/targets.py` 提供 `projects(project_id, page_size, cursor)` 和 `verify_target(project_id, environment_id)`。从 Server 用户的 `~/.gemini/config/projects/*.json` 读取普通同属主文件，不信任文件名、不跟随链接。2.43.1 脱敏输入与输出示例如下。

```json
{
  "id":"p1", "name":"example",
  "projectResources":{"resources":[{"gitFolder":{"folderUri":"file:///example"}}]},
  "environments":{"environments":[{"id":"w1","name":"test","resources":{"resources":[]}}]}
}
```

```json
{"items":[{"project_id":"p1","name":"example","environments":[{"environment_id":null,"name":"default"},{"environment_id":"w1","name":"test"}]}],"coverage":"complete","next_cursor":null}
```

只取必要字段。未配置 `environments` 时保留默认工作区。目录只作可选展示提示，不按路径等同推断项目或环境，不返回权限、配置或整个资源对象。按 ID 稳定排序，两个同名项目都列出。文件缺失、结构不支持、重复 ID 互相矛盾时，列表返回 `partial` 和原因，对冲突目标禁止写入。无历史会话的有效配置可直接用于新建。

若只有已知项目 ID 且缺少配置，用 `ListConversations(projectId=...)` 找候选，再用 `get` 独立核实归属。显式环境必须能从该项目配置或该环境下的会话证明。配置明确排除目标时拒绝，不用旧会话强行覆盖。找不到有效证据时精确查询和写入报 `target_unverified`，空列表不能证明项目存在。会话自带可信项目和环境时，`send` 无需项目已被全量枚举。

### 会话与分页

`plugin/conversations.py` 在 P0 的 HTTP POST 白名单中增加 `ListConversations` 和 `CreateConversation`。固定路径 `/product.v1.ConversationService/<方法>`，禁止将调用方数据作为方法。`sessions` 先验证项目，再请求以下正文，续页才加 `pageToken`。

```json
{"projectId":"p1","parentConversationId":"","includeArchived":false,"pageSize":20}
```

读取 `conversations[]` 和 `nextPageToken`，按 `id, metadata, annotations, state` 解析。逐项过滤子会话、已归档和其他项目。缺少判别字段时对该项补 `get`，仍无法确认则跳过并注明 `coverage=partial`。按服务顺序返回 `conversation_id, project_id, environment_id, title, run_state`。标题依次取 `annotations.title`、`state.summary` 的短摘要，最终可为空。空页有下一页令牌时也要返回游标。

`next_cursor` 为不透明随机句柄，Sidecar 短期保存对应的操作、项目筛选、页大小及继续位置，避免将服务令牌放在命令行。项目页保存有序 ID 列表和偏移，会话页保存原服务令牌。后续调用重复相同筛选和页大小，在新页继续复核。若配置中的项目消失标 `partial`。游标与条件不符、已失效或来自其他实例时报 `invalid_cursor`，提示从第一页重查。上游列表是动态视图，演示和验收跨页完整性时保持集合不变。

## 2. 实现任务登记和会话占位

`plugin/tasks.py` 中的 `TaskManager` 由 Sidecar 独占。所有状态变动在同一事件循环的无 `await` 段完成。HTTP、进程和文件 I/O 期间只保留逻辑占位，不持互斥锁。不要因一个会话等待远端而串行化其他会话。

| 内存对象 | 键与必要字段 |
| --- | --- |
| 请求登记 | `task_id` → 操作及规范化参数指纹、在途协程或已知回执。保留本实例内的拒绝结论，重复请求不能重新提交 |
| `TaskRecord` | `task_id`、请求与实际目标、`delivery/state/reason`、请求模型、提交时间、输入摘要、基线、已核实步骤和 P2 结果 |
| `Reservation` | `conversation_id` → 请求 ID 和唯一代次。只表示续发正在校验，还没有写入权，不接收会话通知 |
| `SessionSlot` | `conversation_id` → 所属任务 ID、观察版本、`busy/clear/unknown`、后台 ID 集合、收件箱和观察协程 |
| 创建窗口 | `task_id` → 项目 ID、开启单调时间、暂存通知、溢出标志。项目可有多个窗口 |

`dispatch` 校验实例、ID、参数和资源余量，按 `instance_id.request_id` 登记。对操作及规范化的完整参数做稳定指纹比对，明确区分缺键和 `null`。相同 ID 相同参数等待已有回执或返回当前快照，参数改变报 `request_conflict`。用实例内带随机密钥的摘要保存指纹，不记录明文。相同文本的新请求仍是独立委派。提交前拒绝可缓存为请求错误，但不加入可查询的任务表。

创建独立协程并保留强引用，控制连接用 `asyncio.shield` 等待回执。首次上游写入前原子建立 `state=dispatching` 的任务记录。CLI 断开不终止提交。回执一到即返回任务快照，无需等待模型完成。P1 先暴露 `status TASK_ID` 的投递、目标和已知步骤，P2 接管后再交付正文。已知任务仍在处理时返回当前快照，禁止重复启动写操作。

## 3. 两条写路径

### 新建 `start`

1. 校验项目及环境。在写入前建立创建窗口，注册全局通知分发。对暂时找不到受管会话的 Stop，只在有创建请求在途时按窗口短暂保留最小字段。每个窗口独立限 64 条，溢出标 `event_gap`。通知无项目 ID，不能用到达顺序决定归属。
2. 仅一次 POST `CreateConversation`，以下为指定 worktree 的示例。省略环境、标题或模型时对应键不发送。不要先创建空会话再调用 `send`。

```json
{"projectId":"p1","environmentId":"w1","title":"联调","model":"gemini-4-neon-xhigh","prompt":[{"text":"只回复 READY"}]}
```

3. 收到 `conversation.id` 后在同一个无 `await` 段检查正式占位。若已有其他任务的正式占位，报告 `binding_conflict` 并保留双方已知事实，关闭本窗口后返回，不覆盖旧任务。否则立即登记本次创建的正式占位。创建回执优先，同时使同 ID 的任何临时 `Reservation` 失效。绑定收件箱和空基线 `last_step=-1`，将本窗口中 ID 和时间匹配的通知按序移交，再关闭本窗口。此处先保护目标，核实完成前不解释通知、不交付正文。
4. 核对响应元数据、顶层身份和实际归属，需要时补 `get`。请求期间保留正式占位。发现其他项目或环境时报 `target_mismatch` 并保留实际 ID，不改投。无法核实时保留 `uncertain`，停止自动交付，等待核实。
5. 创建响应只有会话信息时按下表的 `created_only` 处理。该 ID 出现唯一匹配的首条普通输入后才能从记录确认受理。若没有 ID，在请求结束时移除短期窗口，保留未知任务。不能通过同名会话认领，也不能永久锁住整个项目。

### 续发 `send`

1. 同步检查同一 `conversation_id` 的正式占位和临时预占。竞争者立即收到 `busy`，不排队。写入独有的临时预占后执行 `get`，核实归属、归档标志和两个预期断言。预期与实际冲突报 `target_mismatch`。若同项目有在途新建，只有能证明在窗口开始前已核实存在的会话可直接续发，其余暂报 `busy`。
2. 上游运行中、取消中或有待完成后台任务视为 `busy`。无旧占位时首次接管要求 `IDLE`、历史连续、最后为无工具调用的完整模型回复且没有未结后台工作。已由本实例确认结束并释放的会话仍需核对末端未变化。有半行、不能排除后台、只有旧进度或归属不明时报 `activity_unknown`。
3. P1 先实现 `transcript.baseline(cid)`。核对同一用户数据根下 `brain/<cid>/.system_generated/logs/` 内 `transcript.jsonl`，正文被截断时按步骤号读 `transcript_full.jsonl`，保留文件身份、末尾完整行字节位置及步骤号。只接受从 0 连续的 `step_index`。将 `GENERIC/RUNNING` 的 `<cid>/task-<步骤号>` 加入集合，只有来自同一 ID 的 `SYSTEM_MESSAGE` 明确报告该 ID 已结束才移除。最后一条必须是 `PLANNER_RESPONSE/MODEL/DONE`，无 `tool_calls` 且有非空 `content`。具体可复用[记录样本](P2-observation.md#可直接生成的回放样本)。记录期望输入摘要。写前复核末端和运行状态，发生变化时拒绝本次请求。
4. 每次 `await` 返回后及最终提交前，都要核对预占代次仍属自己。失效则返回 `busy`，任何退出路径只能清理自己的代次。提交前同步复查创建窗口及正式占位，在无 `await` 段内将预占升级为 `SessionSlot`、开启观察窗口、注册收件箱并登记写操作。此后才允许启动子进程。桌面不受锁约束，后续竞争输入由 P2 判断。
5. 仅在 Sidecar 运行环境中启动子进程，使用 `asyncio.create_subprocess_exec(*argv, ...)`，不经 shell。2.43.1 实验中注入的 `ANTIGRAVITY_AGENTAPI_EXE` 若存在，代表需要 `agentapi` 子命令的宿主程序。否则使用已验证的随附 `agentapi` 可执行包装器，固定到受信任安装位置，不能从当前项目查找。二者启动前选定，执行失败不换另一种重试。

```python
prefix = [host_exe, "agentapi"] if host_exe else [agentapi_wrapper]
argv = [*prefix, "send-message", "--as-user"]
if model is not None:
    argv.append("--model=" + model)
argv.extend([conversation_id, prompt])
```

`model` 已按总纲展开。包装器预期位置为 `~/.gemini/antigravity/bin/agentapi`，启用前在目标安装核对。正文必须作为一个参数传递。先用替身验证换行、引号和 shell 字符不被解释，真实版本未确认能无损传递的选项形前导输入先明确拒绝，不改写正文。仅 CLI 入口使用 stdin，上游参数可被有权限查看进程的用户看到，禁止记录命令行。输出单独限量读取，24 秒无回执时清理本地子进程并等待退出，已派发的桌面工作不取消。按退出状态、JSON 顶层 `error` 和 `response.sendMessage` 解析。实验确认过此键，不能假设存在未核实的消息 ID。校验可用的回执目标，禁止靠全文搜索 ID 证明受理。回执不明确则复核目标会话新增输入。

## 4. 投递状态和 P2 交接

写适配器返回 `WriteReceipt(kind, conversation_id, reason, target_verified)`。`kind` 使用下表的内部枚举。先提取可信的已建 ID 和目标冲突，再判断成功或失败，最后才转换为 CLI 响应。上游原始错误仅在适配器内处理。以下示例是分类用的合成输入，不假定上游另有未实测字段。

| 输入或触发点 | `kind` 和处理 |
| --- | --- |
| 未启动子进程或未尝试写 HTTP 帧，明确无副作用 | `not_sent`，按提交前失败处理。若已登记在途记录，在同一临界区撤销临时任务、缓存本次错误 |
| 创建响应含 `{"conversation":{"id":"c1"}}`，无可核实首条回执 | `created`。先按 ID 保护会话，补查归属并跟踪第一条输入。即使 `runState` 是运行中也不能单独证明这条输入 |
| 已核实创建 ID，另有明确且归属首条的拒绝证据 | `initial_rejected`，保留 ID。仅有创建对象或普通工具错误不能走此分支 |
| `agentapi` 退出 0，JSON 无顶层错误、`response.sendMessage` 为成功对象，目标无冲突 | `accepted`，只证明命令受理，仍须核实输入。`{"response":{"sendMessage":{}}}` 用于模拟正常封装。若版本不能确认该封装表示成功，则走未知再核实输入 |
| 已提交，但有可验证的结构化拒绝且证明未建会话、未入队 | `rejected`。仅允许经版本夹具核准的明确拒绝，禁止匹配错误正文 |
| 请求已尝试写出后的超时、HTTP 5xx、不可解析响应、非零退出、顶层错误或成功对象缺失，且没有更强证据 | `unknown`。只要核实已有新会话 ID，至少按 `created` 记录。收到与预期冲突的目标时另报冲突并停止自动交付 |

2.43.1 暂无已验证的结构化拒绝字段清单。`initial_rejected` 与 `rejected` 用模拟适配器显式返回同名 `kind` 验证状态机。实机没有明确证据就保留 `created` 或 `unknown`，不能凭 HTTP 4xx、退出码或等待时长宣称未投递。续发从已核实的原 ID 开始观察，创建只跟踪已核实的新 ID。

**映射到任务。**

| 证据 | 立即返回 | 占位和后续 |
| --- | --- | --- |
| 未提交即拒绝 | 业务拒绝退出 3，连接不可用退出 4，CLI 自己发现参数有误退出 2 | 撤销本请求的预占或已经升级但确定未写出的正式占位，原有保护不变 |
| 已提交，上游明确拒绝且无副作用 | 退出 0，`rejected / failed`，含阶段和原因 | 释放本次占位，不换模型或会话 |
| 可信回执明确接受或已核实唯一本轮输入 | 退出 0，`accepted / accepted` | 保持占位，等待执行证据。已有更新的执行状态不能被迟到回执降级 |
| 已创建，首条明确失败 | 退出 0，`created_only / failed`，附会话 ID | 不删除、不补发，独立核实会话活动后释放 |
| 已创建，首条未确认 | 退出 0，`created_only / uncertain`，附会话 ID | 在该 ID 上核对输入，确认后转受理 |
| 上游响应丢失、子进程超时或异常输出 | 退出 0，`unknown / uncertain`，保留 ID | 只复核原目标，明确无副作用前不因超时释放。没有 ID 的新建不自动关联 |
| CLI 已尝试写帧但连接中断 | 退出 4，`error.task_id`、`error.delivery="unknown"` | 用原 ID 执行 `status`。即使查不到记录也禁止自动重发 |

不明状态只在后续证据可信时更新，终态不可改写。`begin_observation(record, slot, inbox)` 传递基线、创建窗口、目标及模型、预期输入字节长度和摘要，交给 P2。发送正文在完成提交后释放。请求登记的指纹和观察用的原文摘要用途不同。没有输入证据，不能把旧回复当作本次结果。P1 独立开发时用可控测试接收器验证交接，不在生产分支为测试强制解锁。

## 5. 验收

```bash
python3 -B -m unittest discover -s tests -v
agy-bridge projects --json
agy-bridge sessions --project "$PROJECT_ID" --json
printf '%s' '只回复 START-OK' | agy-bridge start --project "$PROJECT_ID" --environment "$ENV_ID" --model neon-xhigh --stdin --json
printf '%s' '只回复 SEND-OK' | agy-bridge send --session "$SESSION_ID" --expect-project "$PROJECT_ID" --model neon-high --stdin --json
```

后三条依赖已选定的隔离项目、有效 worktree 和另一条有正常历史的空闲手建会话。P3 安装前从仓库根用 `bin/agy-bridge` 替代命令名。真机派发需已获授权，执行会创建消息并消耗额度。

- `test_targets.py` 构造无会话项目、同名不同 ID、两环境、损坏配置、空中间页、游标错用和过期。拒绝错误目标时上游写入计数为 0。
- `test_dispatch.py` 用模拟 HTTP 服务、替身进程和屏障检查请求体、argv、同 ID 冲突、两次并发续发、并行新建、窗口内抢发、先有通知后有回执、CLI 断开。每个可提交请求至多写一次。已受理后丢失响应不能补发。错误身份、未知模型拒绝和静默回退分别测试。
- 创建与续发竞态测试用屏障控制顺序。让新会话先进入列表，续发预占后阻塞 `get`，先投递早到的 Stop，再放行创建回执，最后解除 `get` 阻塞。断言创建任务唯一绑定、通知仅归该任务、续发报 `busy`，`agentapi` 写入次数为 0。再交换两个响应的先后顺序，结论相同。
- 真机检查 A1 的选择、A2 两个工作区、A3 的普通用户气泡、A5 的占位。核对列表、创建和续发返回的目标、投递事实及桌面可见性。记录 `agentapi` 的脱敏回执结构。两轮模型与结果回收留给 P2，失败恢复矩阵留给 P3。

**R3 实施注记。** 最终实现中 `plugin/targets.py` 还包含按实例创建并持有 `limits`/`clock` 的 `CursorStore`、把配置扫描放入 `asyncio.to_thread` 的 `TargetService`（项目核实、跨页回退、精确环境校验和列表分页）；派发流程在 `plugin/dispatch.py` 的 `Dispatcher`，`sidecar.py` 只组装依赖与路由。任务登记、回执收口、回滚和占位变更仍由 `tasks.TaskManager` 的同步方法完成，目标导致的业务拒绝由 `Sidecar.dispatch` 统一转为协议错误。`send` 在两次目标核实返回后立即复核写预占，并在取得共享读信号量后、启动阻塞读取前再次复核；失效预占抛出 `busy` 且不启动阻塞读取。
