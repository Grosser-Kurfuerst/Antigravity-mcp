# Antigravity Bridge 实现手册

首版让终端、Codex 和 Pi 在同一台 Linux 主机上运行 `agy-bridge`，把任务发送到 Antigravity 桌面 App 所连 Server 的普通项目会话。用户能在原会话看到普通用户气泡、处理审批和接手。调用方凭任务 ID 跨进程等待、取回该轮完整答复并自行验收工作。

**使用方法。** 从零开发时按 P0 到 P3 执行。接手某一阶段时读本页和对应阶段文件，再核对前序交付即可。本文集包含实现所需契约与测试输入，不要求取得原对话、实验目录或其他设计资料。文中的路径和示例均为开发目标，测试命令在相应文件实现后运行。已在 2.43.1 上进行接口实验和 CLI 真机验收，剩余问题见下文。

## 阶段索引

- [P0 基础与连通性](P0-foundation.md) — 说明进程入口、协议、插件清单、只读查询和 Hook 通信。
- [P1 目标与派发](P1-dispatch.md) — 说明项目识别、会话归属、并发占位、上游调用和投递回执。
- [P2 观察与回收](P2-observation.md) — 说明记录解析、终止判断、任务归属、等待与结果快照。
- [P3 恢复与发布](P3-release.md) — 说明异常恢复、资源与隐私保护、安装流程和整体验收。
- [R0～R3 首版缺陷修复与架构重构](refactoring.md) — 说明缺陷复现、修复步骤、模块拆分及各阶段的验收标准。
- [S1～S3 代码精简](simplification.md) — 说明精简范围、分阶段实施步骤、决策差分与回归验收标准。

| 阶段 | 前置产物 | 交付条件 | 预计运行代码 |
| --- | --- | --- | --- |
| P0 | 空仓库或可复用初稿 | 三个进程能启动，真实 CLI 与 Hook 分别接入同一个 Sidecar，目标会话可只读核对 | 350–550 行 |
| P1 | P0 的传输、只读接口和通知接收 | 六条命令中先打通两种列表、两种派发和状态查询。受理即返回，有副作用的请求最多提交一次 | 350–550 行 |
| P2 | P1 的任务表、输入边界与观察窗口 | 独立观察、等待、全文分页、乱序读取两轮结果，缺失证据不交付正文 | 400–700 行 |
| P3 | P2 的完整主流程 | 故障注入、真实联调、安装卸载、A1–A9 逐项有结论 | 200–350 行 |

总量约 1,300–2,150 行，不计测试、打包脚本和文档。按最终归属统计一次，允许 P0/P1 先写后续文件中需要的最小函数。每阶段先用隔离测试验证，再做其真机检查。若暂时没有桌面权限，记录未验证项，可继续离线开发。只有 P3 的完整验收通过才可发布。

## 实施现状

M4 将 14 个业务模块移入四个 Python 包。插件根目录保留 `__main__.py`、`cli.py`、`sidecar.py`、`hook.py` 四个入口文件和 `ipc.py`、`protocol.py`、`limits.py`、`privacy.py` 四个共享模块。前面各阶段文档中的扁平路径对应当时版本，查阅当前实现时按下表定位。

| 目录 | 主要职责 |
| --- | --- |
| [upstream/](../../plugin/upstream/) | `targets.py` 查找目标、核对归属和管理分页游标。`conversations.py` 调用会话服务，`agentapi.py` 以用户身份续发 |
| [runtime/](../../plugin/runtime/) | `dispatch.py` 在异步核实目标后复核写预占。M3 的 `sessions.SessionRegistry` 维护会话占位与续发证明，`tasks.ResultBudget` 管理结果预算，`TaskManager` 统一提交状态并唤醒等待者 |
| [observation/](../../plugin/observation/) | M2 的 `scheduling.py` 计算轮询与核验时机。`evidence.py` 累积事实，`decision.py` 判断终态，`observer.py` 读取候选、复核版本并同步提交 |
| [storage/](../../plugin/storage/) | M1 的 `records.py` 解析记录，`fulltext.py` 按会话处理全文索引、截断对齐和回滚。`transcript.py` 负责主记录、后台取消通知与续发基线，`files.py` 提供文件访问 |

安装包共 29 个文件，含 22 个原有 Python 模块、4 个仅含包说明的 `__init__.py` 和 3 个 JSON 清单。安装器支持从基线（18 个文件）、R2（19）、R3（21）、M1（23）、M2（24）和 M3（25）升级或直接卸载。详见 [M4 离线验收](../validation.md#10-m4-目录重组离线验收)。

离线验证命令为 `python3 -B -m unittest discover -s tests -v`（R3 验收时在隔离环境通过 228 项）和 `bash -n scripts/install.sh`；F1～F10、性能和安装布局证据见[验证记录 §7](../validation.md#7-r0r3-缺陷修复与重构离线验收记录)。首轮真机验收发现的长回复回收、后台停止问题已通过专项复验。A1～A9 的逐项结论和复验范围见[验证记录 §9](../validation.md#9-cli-真机验收)。

## 架构和不变量

```text
终端 / Codex / Pi → agy-bridge → control.sock → Sidecar → ConversationService
                                                   ├──→ agentapi
                     Stop Hook → stop.sock ────────┤
                                                   └──→ 只读项目配置和 transcript
```

- Linux、Python 3.11+、标准库。全局插件由 App 启用和启动，三个进程在 Server 主机以同一用户运行。首版一个用户只绑定一个 Server。CLI 不启动服务，Hook 不做查询，Sidecar 独占任务表。无需远程监听端口、独立 API Key、MCP 或常驻客户端。
- 仅调用随附说明的 `ConversationService` 三个方法和随附 `agentapi send-message --as-user`。不读 Antigravity 数据库，不调用未公开 `LanguageServerService`，不探测、不自动回退。仅保留 P0 定义的 `ActivitySource` 接口。不创建项目，不改变审批或执行权限，不实现程序化取消、归档、删除、自动重派或自动验收代码。
- `conversation_id` 标识桌面会话。`task_id` 标识其中一次派发。每个实例、请求分别生成 `secrets.token_hex(16)`，任务 ID 为 `<instance_id>.<request_id>`。编号与后台命令 ID、transcript 步骤号分开。旧实例 ID 不可用于恢复新任务。
- 会话 ID、项目 ID、环境 ID 按不透明字符串处理，首版只接受 `[A-Za-z0-9_-]{1,128}` 完整匹配，不能按标题、名称或路径猜测。`environment_id=null` 表示已核实的默认工作区。未知归属省略相应字段，写入前必须核实目标。

## CLI v1

语法为 `agy-bridge <子命令> [参数] [--json]`。根命令和各子命令的 `--help` 离线可用。禁用参数缩写，拒绝未知、重复和互斥参数。默认输出供人读，显示重要 ID、状态、可读原因、警告和可用的正文页或后续游标。给脚本使用的输出遵循下表。省略可选项时，除明确的默认值外不传该字段。

| 子命令 | 参数 | 请求 `args` 的键 | `data` |
| --- | --- | --- | --- |
| `projects` | 可选 `--project ID`、`--page-size N`、`--cursor TOKEN` | `project_id, page_size, cursor` | 项目页，含环境 |
| `sessions` | 必填 `--project ID`，可选同上分页参数 | `project_id, page_size, cursor` | 项目下普通顶层会话页 |
| `start` | 必填 `--project ID --stdin`，可选 `--environment ID`、`--title TEXT`、`--model MODEL` | `project_id, prompt, environment_id, title, model` | 新建任务快照 |
| `send` | 必填 `--session ID --stdin`，可选 `--expect-project ID`、`--expect-environment ID`、`--model MODEL` | `conversation_id, prompt, expected_project_id, expected_environment_id, model` | 续发任务快照 |
| `status` | 位置参数 `TASK_ID` 与 `--session ID` 二选一，仅按任务可带 `--offset N`、`--limit N` | `task_id, offset, limit` 或 `conversation_id` | 任务快照或会话状态 |
| `wait` | 必填位置参数 `TASK_ID`，可选 `--timeout SECONDS` | `task_id, timeout_seconds` | 任务快照和 `wait_outcome` |

- 正文只从 `--stdin` 读取到 EOF。按 UTF-8 严格解码字节，拒绝 NUL、纯空白、超过 64 KiB 的输入，保留原始换行和空格。标题为非空单行，最多 512 字节。模型接受 `neon-high`、`neon-xhigh` 或完整模型 ID，前两者分别映射为 `gemini-4-neon-high`、`gemini-4-neon-xhigh`。完整 ID 按 `[A-Za-z0-9][A-Za-z0-9._-]{0,127}` 校验，不维护易过期的列表。省略时不传模型，禁止强制改为默认模型。
- `start` 省略环境表示项目默认工作区。`send` 只能断言原归属，省略断言仍要校验会话自身。特殊值 `--expect-environment default` 映射为显式 `null`，与未提供该键区分。
- 分页大小 1–100，默认 20。结果按 Unicode 码点分页，`offset` 默认 0，可取 0 至全文长度，`limit` 默认 4,096，可取 1–16,384。`timeout_seconds` 为非负整数秒，默认 30，0 为立即检查。拒绝小数、负值及 JSON 布尔值冒充整数。
- `--json` 的 stdout 只写一个 UTF-8 JSON 对象加换行，包含参数错误。诊断用 stderr，不输出堆栈和上游原文。`--help` 及进程中断除外。成功使用 `{"version":1,"ok":true,"data":{}}`，错误使用 `{"version":1,"ok":false,"error":{"code":"busy","message":"会话仍在执行"}}`。错误可附已知 ID 和投递状态。客户端不解析自然语言判断成败。

| 退出码 | 触发条件及处理 |
| --- | --- |
| 0 | 拿到列表或快照。投递未知、已建会话、上游拒绝、任务取消、等待超时都可有快照。继续看业务字段 |
| 2 | 参数、正文或编码错误。CLI 未连接或写入，`invalid_argument` |
| 3 | 服务端提交前拒绝、无该任务或参数与已有登记冲突。读取 `error.code` |
| 4 | 连接、权限、协议或传输错误。派发帧可能写出时附预分配 `error.task_id` 和 `error.delivery="unknown"`，只能查原 ID |
| 130 | Ctrl-C 只结束本次调用。若派发可能发生，尽力在 stderr 留下预分配 ID，不自动重试 |

## 跨阶段数据契约

控制连接使用 P0 的握手与单请求帧。P1 负责生成以下业务数据，P2 补齐结果、等待和证据。结构中举例的项目与会话 ID 为合成值。

```json
{
  "version": 1, "ok": true,
  "data": {
    "task_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    "project_id": "p1", "environment_id": null, "conversation_id": "c1",
    "delivery": "accepted", "state": "completed", "reason": "NO_TOOL_CALL",
    "input_step": 13, "reply_step": 18, "run_state": "RUN_STATE_IDLE",
    "requested_model": "gemini-4-neon-xhigh", "actual_model": "gemini-4-neon-xhigh",
    "observed_models": ["gemini-4-neon-xhigh"], "warnings": [],
    "wait_outcome": "finished",
    "result": {"text": "3 项测试通过", "truncated": false, "next_offset": null}
  }
}
```

- 列表统一返回 `items, next_cursor, coverage`。`coverage` 为 `complete` 或 `partial`，后者附 `reason`。只有 `next_cursor=null` 才表示当前来源已翻完。会话状态至少含 `conversation_id, project_id, environment_id, run_state, activity, active_task_id`。`activity` 是 `busy / clear / unknown`，没有活动委派时 `active_task_id=null`。不通过会话 ID 返回任务正文。
- 任务快照始终含 `task_id, state, reason, requested_model, actual_model, observed_models, warnings`，无法确认的模型和原因填 `null`，列表初始为空。`delivery` 在派发结论产生后才出现，取 `accepted / rejected / created_only / unknown`。目标字段只填已核实信息，预期目标可放 `requested_target`。已知时附 `input_step, run_state, last_observed_at, stale, pending_background`，时间用 UTC RFC3339，后台计数为非负整数。仅 `completed` 有 `reply_step` 和 `result`。仅 `wait` 附 `wait_outcome`。
- `state` 的非终态为 `dispatching, accepted, running, needs_input, verifying, uncertain`，不可改变的终态为 `completed, canceled, failed`。`completed` 表示拿到了正常最终回复，代码和测试由调用方独立检查。`wait_outcome` 为 `finished` 时必须再检查是哪一个终态。其余取值为 `attention, uncertain, timeout`。一次等待结束不改任务状态。
- 提交前失败不生成可查询的业务任务，已提交的请求有独立记录。任何投递不确定性都不授权重发。快照、等待者和占位只在一个 Sidecar 生命周期内有效。

## 测试约定

仓库根目录运行 `python3 -B -m unittest discover -s tests -v`。测试用 `tempfile.TemporaryDirectory` 和自建模拟服务，子进程使用隔离 HOME 和显式的虚构凭据，禁止继承真实连接地址、令牌和工作区。用 `unittest.IsolatedAsyncioTestCase`、可注入单调时钟和事件屏障控制竞态。单测按阶段文件给出的样例生成记录，禁止提交原始会话和个人配置。真机验收只在独立测试项目进行，记录版本、入口、脱敏步骤和结果。完整判据在 P3。
