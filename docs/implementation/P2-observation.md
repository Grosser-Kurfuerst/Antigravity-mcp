# P2 观察与回收

**入口条件。** 具备[共同契约](README.md)、P0 的 `ActivitySource` 和 P1 的任务表、会话占位及派发基线。实现 `plugin/transcript.py`、`plugin/observer.py` 并补齐 `tasks.py`、`status`、`wait`。预计 400–700 行。目标是无干扰时取回本轮全文，归属不明时避免交付他人回复。这里判断的是模型执行，代码是否正确由调用方检查。

## 1. 交接和数据所有权

`begin_observation(record, slot, inbox)` 接受以下对象。窗口在提交前开启，允许回复和 Stop 早于回执。只有投递及归属可核实时才能提交结果。

| 对象 | 观察器输入或新增字段 |
| --- | --- |
| `TaskRecord` | `task_id, conversation_id, delivery, state, requested_model`，发送正文准确字节长度及实例内摘要，`input_step, reason, last_observed_at, stale`，确认后保存快照 |
| `SessionSlot` | 当前占位任务 ID、`version`、活动状态、后台集合、最后完成通知步骤、观察协程、等待者集合。`version` 随影响判定的事件和占位变更递增 |
| `Baseline` | 续发前最后完整步骤及文件名、设备号、inode、已消费字节数、边界校验信息。新建从 -1 和 0 字节开始 |
| `StopInbox` | 窗口内按序消费 `Activity(fully_idle, reason)`。事件去重、子会话和窗口检查由 P0 完成。溢出或顺序冲突须显式上报 |
| `ResultSnapshot` | 只读的任务、目标、输入和回复步骤、请求与实际模型、模型序列、警告、完整正文、结束原因。按任务 ID 读取，独立于会话后续变化 |

每个受管会话一个观察协程，`status` 与所有 `wait` 共享。`observe` 自己不设调用方的截止时间。主事件循环独占状态变更，文件和网络在锁外读取。先取得任务 ID 和版本，再异步读记录、会话状态及记录末端。核对期间若末端变化、收到新事件或版本不同，丢弃本次候选并重新读取。以可替换的局部解析结果提交，不能提前推进共享读指针。终态和快照在同一临界区写入，然后唤醒所有等待者。

## 2. 实现记录适配器

`TranscriptReader.baseline(cid)` 供 P1 首次接管使用。`refresh(cursor)` 返回连续新步骤、末行是否完整和候选新游标。`read_full(step)` 在指定步骤正文被截断时补齐。2.43.1 的约定如下。

1. 从受信任的用户数据根 `~/.gemini/antigravity/brain/<cid>/.system_generated/logs/` 读 `transcript.jsonl`，完整文件为 `transcript_full.jsonl`。ID 和路径沿用 P0 校验，不能使用 Hook 或命令行提供的路径。读文件时校验类型、属主及链接，限制单行大小。两份记录各自有游标，不能共用字节偏移。
2. 二进制读到 LF 才解码整行，未写完的字节保留到下次。`step_index` 从 0 开始连续，不能用行数、时间戳或模型名字替代步骤号。相同步骤同内容去重，冲突、跳号、替换、缩短或历史变化时重新解析。按文件信息跳过未变化文件，变化时可流式核对旧前缀摘要再解析增量。避免每次查询在主循环扫描完整历史。
3. 重建时检查任务基线和已确认输入的步骤及摘要。无法证明历史仍连续，返回 `uncertain / history_changed`。未关联输入前若派发前历史发生变化，不能移动原边界去寻找另一个相似输入。半行、短暂文件不存在或落盘延迟先进入复核。确认后旧快照不依赖文件继续存在。
4. 首次接管从历史还原尚未结束的后台集合。会话空闲、历史连续、没有半行和未结活动、末轮有普通输入且以无工具调用的完整非空模型回复结束，才返回 `clear`。既往没有 Stop 不妨碍建立新基线。仅当本实例有独立结束证据且末端未变化时才可复用原清空结论。记录不足、未知活动格式返回 `unknown`。此规则不能追认旧任务成功。

### 可直接生成的回放样本

以下为合成的单轮记录，文件使用 UTF-8，每行独立 JSON。创建任务 `c1` 从空基线开始，原文为 `运行测试`。续发测试可在其前面放一对已完成的输入和回复，同时平移所有步骤及后台编号。

```jsonl
{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","content":"<USER_REQUEST>\n运行测试\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nexample\n</ADDITIONAL_METADATA>"}
{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","model":"gemini-4-neon-high","tool_calls":[{"name":"run_command"}]}
{"step_index":2,"source":"MODEL","type":"GENERIC","status":"RUNNING","content":"Tool is running as a background task with task id: c1/task-2\nTask Description: test"}
{"step_index":3,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","model":"gemini-4-neon-high","content":"测试运行中"}
{"step_index":4,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","content":"<SYSTEM_MESSAGE>\n[Message] timestamp=2026-01-01T00:00:01Z sender=c1/task-2 priority=MESSAGE_PRIORITY_HIGH content=Background command is still running after 120s: test\n</SYSTEM_MESSAGE>"}
{"step_index":5,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","content":"<SYSTEM_MESSAGE>\n[Message] timestamp=2026-01-01T00:02:02Z sender=c1/task-2 priority=MESSAGE_PRIORITY_HIGH content=Task id \"c1/task-2\" finished with result:\nCommand exited with code 0.\n</SYSTEM_MESSAGE>"}
{"step_index":6,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","model":"gemini-4-neon-high","content":"3 项测试通过"}
```

- `USER_INPUT / USER_EXPLICIT / DONE` 才可认领。对 `<USER_REQUEST>\n` 与 `\n</USER_REQUEST>` 的单层外框精确取值，只剥离框架换行，外部允许已识别的附加元数据和设置块。保留用户正文中的首尾空格及换行。先检查 `truncated_fields`，必要时读完整记录。格式多义、截断未恢复或额外输入不能靠子串匹配。用长度和同一实例密钥下的摘要比对原始 UTF-8 字节。首个输入不匹配时不能跳过去认领后面的同文输入。匹配后只保留摘要和步骤。
- 仅对已知的 `GENERIC / RUNNING` 工具记录解析独立的后台启动行。要求完整 ID 与当前会话和步骤一致。在 transcript 中仅接受 `SYSTEM_MESSAGE / SYSTEM / DONE` 的系统信封中 `[Message]` 头部给出的发送者，且 `content` 起始为同 ID 的 `Task id "…" finished with result:` 才移除该 ID。不要在命令输出里全局搜索。提醒、其他任务通知和正文里伪造的完成句均无效。历史启动行可一直是 `RUNNING`。无法解释的新后台活动必须阻止正常交付。
- 依序处理样本至步骤 3，注入 `Activity(False, "NO_TOOL_CALL")` 和 `RUN_STATE_IDLE`，预期仍在执行，集合有 `c1/task-2`。步骤 4 后集合不变。步骤 5 后集合清空，仍不能交付步骤 3。步骤 6 后有对应 `Activity(True, "NO_TOOL_CALL")` 和新鲜空闲证据才可交付 `3 项测试通过`。将最终通知移到步骤 5、6 落盘之前，结果应一致。

### 未进入主记录的后台取消

当 transcript 仍有未结后台命令时，在同一观察周期检查同会话 `.system_generated/messages/<UUID>.json`，即使主记录未变也应检查。重启后建立续发基线时使用同一读取逻辑，写入前复核。最多检查 256 个目录项，单文件上限 64 KiB。沿用用户数据根、属主和链接校验，按文件身份、大小和修改时间缓存解析结果，只保留文件标识和任务 ID。缺失、半写、超限或不匹配的记录不解除占位。

匹配 2.43.1 的隐藏低优先级通知。文件名与消息 ID 一致，收件人、来源会话、根会话和工具会话均为当前会话。来源和 `run_command` 工具的步骤号必须与发送者 `<cid>/task-<step>` 对应，且该 ID 在未结集合。正文前两行须为同 ID 的 `Task id "…" was canceled with result:` 和 `Tool execution was canceled`。不依赖未投递标志、文件时间、命令输出或用户输入判定取消。

## 3. 把通知和读取结果汇合

实现纯函数 `decide(evidence) -> Decision`，输入含已验证的任务边界、投递状态、当前 `run_state`、Stop 序列、后台集合、步骤和缺失标志。输出 `state, reason, activity, candidate_reply_step`。只在允许交付的分支传递候选步骤。按以下顺序处理。

| 条件 | 决策 |
| --- | --- |
| 已提交终态 | 固定旧快照。若后台可能残留，单独继续更新会话占位 |
| 投递明确拒绝或已建但首条明确失败 | 沿用 P1 的 `failed`，不向后猜测 |
| 目标、输入或顺序冲突 | `uncertain`，原因取 `target_mismatch / ambiguous_input / history_changed / event_gap`。人工插话在确认前出现且无法独立消歧时不得交付正文，包括插话后原任务看似正常的回复 |
| 输入尚未写出或回执在途 | 保留通知。回执在途为 `dispatching`，已受理为 `accepted`，已确认投递不明保留 `uncertain`。唯一输入能确认投递后再继续 |
| 可归属于本轮的执行器停止 | `USER_CANCELED` → `canceled`。`ERROR / MAX_INVOCATIONS / MAX_FORCED_INVOCATIONS / MAX_TOKEN_BUDGET_EXCEEDED` → `failed`。会话仍在取消或原因与后续执行冲突时先核实。不以工具级 `ERROR`、非零退出码或审批拒绝判定模型失败 |
| 无 Stop 的取消 | 仅当本轮有新 `CANCELED` 步骤、当前会话停止、无后续执行及其他输入，复查一致才报 `canceled / canceled_step`。单个工具取消后继续执行不得终结。仅空闲、沉默或没有正文不能推定取消 |
| 仅后台命令被取消 | 撤销与旧进度对应的普通 Stop，检查最新会话状态。还有后台或模型继续执行时保留观察。无其他活动、无新执行且输入和记录完整时，间隔 0.25 秒再核对通知与空闲，确认后释放占位，返回 `uncertain / background_canceled`，不交付正文。同批看到的回复按可能的进度处理，后续独立的新回复和匹配的正常 Stop 仍可完成。整轮明确取消或失败优先 |
| 等待或执行中 | 仅有可信的显式人工操作请求时用 `needs_input`。2.43.1 未验证独立待审批状态，默认保留 `running`。`RUN_STATE_RUNNING / RUN_STATE_CANCELLING`、有效后台集合或仅有 `fully_idle=false` 均不能成功 |
| 终止证据尚未齐备 | `verifying`，按下述预算复查。未知终止原因保留原枚举并报告 `uncertain / unknown_termination`，没有原因的空闲信号同样不能完成 |
| 正常候选 | 相关 `NO_TOOL_CALL` 且 `fully_idle=true`，新鲜 `RUN_STATE_IDLE`，无后台、输入冲突、半行或更新活动。最后有效步骤必须是本轮输入和最后一条相关完成通知之后的 `PLANNER_RESPONSE / MODEL / DONE`，没有工具调用，正文非空。核实全文后才能 `completed` |

**事件顺序。** 单调时钟只排除窗口外事件，不能证明回复归属。只收到正常 Stop 时保存候选，不能因为读到旧的运行状态或尚未落盘的完成通知就消耗掉它。后续新的 false、已核实的新执行轮次或新后台活动才使旧正常候选失效。记录与信号的先后关系不能核实时保留未知。迟到的旧 true 不允许覆盖新一轮的活动。出现人工输入后，归属不明和整个会话是否已空闲分开计算。

**复查和超时。** 派发后立即检查。无变化时按 1、2、4、8、32 秒轮询，之后保持 32 秒。Stop、回执和主动查询可提前唤醒，观察到新证据时重置退避，释放会话后停止。发现结束候选后按 0.25、0.5、1、2、4 秒快速复查，取消步骤首次复查间隔为 0.25 秒。五次复查仍缺要件，报告 `uncertain` 和 `missing_stop / result_incomplete / input_unverified`。受理后空闲但一直没有输入、或运行转空闲却无终止记录也要进入此路径。计数只在相关新证据到达时重置，查询本身不重置。未解决的未知保留低频复核，补到新证据后可重新判断。此预算与每个 `wait` 的截止时间无关，不因超时判成功、取消或释放。

**上游核验。** 观察器在首次、外部版本变化（活动或回执）、失联恢复、结束复查到期、输入或结束证据变化时查 `GetConversation`，同轮只查一次。正常执行中无变化或仅新增普通工具调用时跳过。以单调时钟保留独立的 32 秒上限，和本地轮询、快速复查共用一次等待，取最近的截止点。版本冲突丢弃的候选不得延后上游核验。任务查询只唤醒，`status --session` 仍直接查上游。跳查时旧 `IDLE` 不得设置 `fresh_idle`，不得清除失联或确认终态。

**会话占位。** 只在提交前已明确拒绝、上游已证实无副作用，或整个会话已核实无活动时释放本次占位。后者要求空闲、无未结后台、无新执行及可信的完整结束证据。已取消但仍有后台命令时保留跟踪。人工插话造成的归属不明在整会话结束后冻结为 `uncertain`、允许下次续发，旧结果永不追认。活动未知报 `activity_unknown`，不能用强制解锁或超时解决。用户可在桌面接管，待后续独立轮次确认全部结束后解除限制。

## 4. 保存、分页和等待

1. 正文 `truncated_fields` 包含 `content` 时，按同一会话、相同步骤号、来源和类型读完整记录。再核对状态、工具调用和截断标志。若完整记录仍缺失、超限或冲突，报告 `uncertain / result_incomplete` 或 `resource_limit`。不拼接不完整片段，不抓工具原始日志。文本含服务凭据时阻断交付并报 `sensitive_result`。
2. 记录按步骤顺序首次出现的各模型 ID，最终回复的 `model` 为 `actual_model`。请求字段存展开后的完整 ID。最终模型未知时置 `null`，可核实且不匹配则 `warnings` 加 `model_mismatch`，保留实际正文，不自动重派。仅对已归属的输入及回复报告实际模型。
3. 在同一临界区检查观察版本，写入终态并唤醒等待者。`status TASK_ID` 每次只对冻结的 `text` 计算 `page=text[offset:offset+limit]`。若 `offset+len(page)<len(text)`，返回 `truncated=true` 和相加后的 `next_offset`，否则为 `false/null`。起点等于长度返回空末页，超出长度报 `invalid_offset`。越界依赖已知长度，由 Sidecar 拒绝并退出 3。
4. `wait` 在同一临界区检查状态并登记等待者。已终态立即 `finished`，需人工时 `attention`，未知时 `uncertain`，其余等待状态更新后再检查。以本次单调截止时间限制等待，届时仍未满足条件返回 `timeout` 和原状态。`--timeout 0` 只看当前快照。`completed` 必须附正文首页，等同 `status TASK_ID --offset 0 --limit 4096`。其余状态不得返回正文。客户端读取超时要覆盖服务端等待期限及传输余量，不能统一使用握手超时。
5. 连接断开、取消等待或 CLI 收到 Ctrl-C 只移除该等待者。不得让 `asyncio.wait_for` 直接取消共享观察任务。按会话查询不读历史任务正文。快照保留至 Sidecar 退出，后续轮次、模型变化和文件改写都不能影响旧结果。

## 5. 验收

运行 `python3 -B -m unittest discover -s tests -v`。使用可控时间，不让测试真的等待数分钟。

| 测试 | 构造与断言 |
| --- | --- |
| `test_transcript.py` | 回放上例、同文竞争、元数据和前后空白、分次写入末行、截断、跳号、同号改写、两份文件错位。证据损坏不交付正文 |
| `test_observer.py` | 上例变体加入第二个后台任务、仍运行提醒、工具输出伪造的通知。调换 Stop 和正文到达次序，重复、漏掉或插入子会话 Stop。无误报且完整证据只结算一次 |
| `test_observer.py` | 进度 false 后插入第二个普通输入，人工回复 false，原后台报告 true。期望 `ambiguous_input`，整体结束后允许续发。只给 `Activity(True, None)` 不得成功 |
| `test_wait.py` | 两个等待者，取消一个、另一个继续。先超时再等待，期间查询另一会话。发消息计数不增加。用 8,299 个含非 BMP 字符的码点做全文，默认页长依次为 4,096、4,096、107，拼接逐字一致。断言 `wait` 的完成页与默认 `status` 的首页完全相同 |
| `test_tasks.py` | 步骤 12 为 High、18 为 XHigh，先取第二轮再取第一轮，正文和实际模型分别对应 18、12。晚到的旧状态及插话不改快照 |

真实验收补齐 A3–A6。手建会话先约定随机函数名、样例和唯一标记。High 续发只要求复述先前标记并完成小改动、运行测试，消息不含标记值。核实第一轮回复逐字包含该标记。XHigh 续发修正，再独立重跑测试、核对两轮结果。另跑有进度和事后随机值的后台命令、桌面人工插话及长回复。保留实际模型、步骤、等待结果与独立核对结论，不能把预设标记写成生产关联逻辑。

**R2/R3 实施注记。** `plugin/observation.py` 已删除，历史基线与实时增量解析统一在 `evidence.py`，决策函数在 `decision.py`，异步观察循环在 `observer.py`，单同步提交入口在 `tasks.py`。`TranscriptReader` 为每次读取维护全文索引（步骤偏移、长度、摘要和文件身份），追加时校验旧前缀并只解析新增行，旧前缀验证结果按文件身份、证明与可信摘要集合有界复用并随候选版本回滚；终态任务释放历史基线全文见证；写前与提交前仍核对文件身份、末端和冲突副本；不保存整文件内容。
