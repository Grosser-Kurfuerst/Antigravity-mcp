# P0 基础与连通性

**目标。** 从空仓库按[共同契约](README.md)建好 CLI、常驻 Sidecar 和一次性 Stop Hook。交付 `status --session ID` 的只读闭环，证明真实沙箱能调用命令、读取指定会话和接收通知。预计 350–550 行。此时禁止派发，无需实现任务回收、安装器或额外的公开诊断命令。

## 1. 先建立可运行的包

```text
bin/agy-bridge
plugin/
  __main__.py    cli.py          ipc.py          sidecar.py
  hook.py        observer.py     conversations.py
  plugin.json    hooks.json      sidecars/bridge/sidecar.json
tests/
  test_cli.py    test_ipc.py     test_hook.py    test_conversations.py
```

`bin/agy-bridge` 是可执行脚本。源码树中按自身真实位置找到同级源码包 `../plugin`，安装后由安装器写入受信任的绝对插件目录。用 `exec python3 -I -B "$plugin_dir" cli "$@"`，不依赖当前工作目录。`plugin/__main__.py` 只接受 `cli`、`hook` 和 `sidecar` 三种入口，按分支延迟导入同目录模块。目录作为 Python 入口时位于导入路径首位。Hook 最先记录 `time.monotonic_ns()`，无须加载服务端依赖。

三个文件按下列顺序分别写入插件根目录的 `plugin.json`、`hooks.json` 和子目录的 `sidecars/bridge/sidecar.json`。首版默认停用，无自动审批或额外授权声明。Hook 工作目录是插件根，Sidecar 工作目录是清单所在目录。

```json
{"name":"antigravity-bridge","displayName":"Antigravity Bridge","description":"派发并观察指定桌面会话的任务","disabled":true}
```

```json
{"antigravity-bridge":{"Stop":[{"type":"command","command":"python3 -I -B . hook","timeout":2}]}}
```

```json
{"display_name":"Antigravity Bridge","command":"python3","args":["-I","-B","../..","sidecar"],"restart_policy":"on-failure"}
```

只在开发包内部按模块名导入，避免从工作区查找同名脚本。若接手已有草稿，核对 `__main__.py` 是否正确区分三个分支、`sidecar.py` 是否存在、客户端和服务端是否都使用 `control.sock`。旧草稿中的 `watch.sock` 和只保存最后一条通知的实现不能作为最终契约。

## 2. 先建立本机信任边界

`ipc.py` 提供 `runtime_paths()`、`listeners()`、`connect(path, timeout)`、`check_peer(sock)`、单帧读写函数。运行目录固定为 `Path.home() / ".agy-bridge"`，CLI 与 Hook 只连接，不能自行建目录或启动 Sidecar。

1. Sidecar 以 `0700` 建目录，用 `lstat` 核实是当前 UID 拥有的真实目录。用 `O_DIRECTORY | O_NOFOLLOW` 打开后核对 inode，`flock(LOCK_EX | LOCK_NB)` 独占至退出。第二实例失败退出，不能替换任何文件。
2. 取得锁后只清理该目录下属主正确、模式 `0600` 的遗留 Unix 套接字。非套接字、链接和未知属主均报错。按 `control.sock`、`stop.sock` 分别绑定 `AF_UNIX/SOCK_STREAM`，权限 `0600`。保存路径与 inode，清理时仅移除仍属本实例的对象，最后释放锁。路径超出系统限制时给出 `runtime_path_too_long`。
3. 客户端连接前复核目录和文件类型、模式及 UID，连接后双方取 `SO_PEERCRED` 并核对实际对端 UID。同 UID 属于同一信任域。`asyncio.start_unix_server` 使用已绑定套接字，若版本支持自动清理则关闭该选项，确保单一清理责任。
4. 一个连接一条调用。初始建议上限为控制帧 1 MiB、通知帧 2 KiB，均含换行。`json.dumps(..., ensure_ascii=False, allow_nan=False)` 后 UTF-8 编码，按 LF 分割。读到 EOF 无 LF、非法编码、重复键、非对象、缺字段、未知字段及超长数据时拒绝。控制端不得处理第二帧。通知端不返回业务数据。
5. 连接与首帧各限 2 秒。接收一个完整请求后，控制端仍可监听 EOF，断连只取消等待者。CLI 发送完请求保留连接直至收到响应。`SIGINT/SIGTERM` 关闭监听、通知等待者、结束观察和释放锁，不停止桌面任务。日志只写版本、就绪能力、计数和错误码。

## 3. 定义命令和握手

`cli.py` 用 `argparse` 注册总纲六个子命令及参数。解析前识别 `--json`，覆盖 `ArgumentParser.error` 统一输出错误，禁止布尔值、未知枚举和超限整数混入请求。读取标准输入时至多读取正文上限加一字节。`cli.main(argv) -> int` 负责把下表字段和错误码映射到总纲退出码。未完成的命令在 P0 开发包返回 `not_implemented`，不得模拟成功。

以下三帧依次由 Sidecar、CLI、Sidecar 发出。`instance_id` 是当前进程启动时生成的随机值。客户端每次调用生成不同的 `request_id`，检查响应版本和结构。服务端只允许共同契约中的操作和参数，先复核版本、实例及参数再查会话。CLI 在本地保存派发请求的预分配 ID，供后续处理响应丢失。

```jsonl
{"version":1,"instance_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
{"version":1,"instance_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","request_id":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","op":"status","args":{"conversation_id":"c1"}}
{"version":1,"ok":true,"data":{"conversation_id":"c1","project_id":"p1","environment_id":null,"run_state":"RUN_STATE_IDLE","activity":"unknown","active_task_id":null}}
```

`sidecar.handle_control(reader, writer)` 只负责解帧、校验、调用异步 `dispatch(op, args, request_id)` 和编码。不在锁内等服务、文件或子进程。P0 的空闲会话尚未完整核实历史活动，返回 `unknown`。明确运行或取消中返回 `busy`。错误映射如下。

| 条件 | 稳定错误与退出码 |
| --- | --- |
| 本地校验失败 | `invalid_argument`，2，不建连 |
| 服务端拒绝业务请求、未实现、非顶层或归档 | `invalid_request / not_implemented / target_unavailable`，3 |
| 目标不存在或不能核实 | `target_unavailable / target_unverified`，3，不读取任意会话目录 |
| 套接字不存在、无权限、版本或实例不匹配、无响应 | `unavailable / permission_denied / protocol_mismatch / transport_error`，4 |
| 上游连接不可用且无任务快照 | `upstream_unavailable`，4，提示检查 App 和插件状态，禁止返回原始错误 |

## 4. 实现只读会话适配器

`conversations.py` 将连接能力留在 Sidecar 内。`get(cid) -> Conversation` 调用 `post(method, body)`，P0 只放行 `GetConversation`。P1 才扩展到 `ListConversations` 和 `CreateConversation`。

- 从进程环境读 `ANTIGRAVITY_LS_ADDRESS`（无协议的 host:port）及 `ANTIGRAVITY_CSRF_TOKEN`。仅接受 `127.0.0.1`、`[::1]`、`localhost` 和 1–65535 的显式端口。localhost 仅连接回环 IP。缺失时报能力不可用，禁止另找进程凭据。
- 在 `asyncio.to_thread` 内使用 `http.client.HTTPConnection`，请求 `POST /product.v1.ConversationService/GetConversation`，正文 `{"conversationId":"c1"}`。头为 `Content-Type: application/json`、`Connect-Protocol-Version: 1`、`x-antigravity-csrf-token: <运行时值>`。不用代理、重定向和自动重试。读取设 10 秒超时、响应体上限 4 MiB，关闭连接。只读请求的非 200 或格式异常转为固定错误。写请求须先让 P1 适配器保留提交阶段和能核实的副作用，不得从 HTTP 状态码推断是否已投递。
- 2.43.1 可按 `response.get("conversation", response)` 取对象。要求 `id` 一致，`metadata.projectId` 非空、`parentConversationId` 为空、`rootConversationId` 若存在且非空须等于自己，`annotations.archived` 不为真。已识别的 Protobuf JSON 对象允许省略默认标量，已核实的 `metadata` 内 `environmentId` 缺省或空串按默认工作区处理。整体元数据缺失或字段类型异常不能推定默认。状态来自 `state.runState`。

```json
{"conversation":{"id":"c1","metadata":{"projectId":"p1"},"annotations":{"title":"测试会话"},"state":{"runState":"RUN_STATE_IDLE"}}}
```

- 保留 `RUN_STATE_IDLE / RUN_STATE_RUNNING / RUN_STATE_CANCELLING` 的原值。其他值标活动未知、禁止续发。仅在目标校验通过后检查 `~/.gemini/config/projects/*.json` 能否解析指定项目、`~/.gemini/antigravity/brain/<cid>/.system_generated/logs/transcript.jsonl` 和同目录完整记录能否读取。只读普通文件，拒绝父目录或文件符号链接、路径越界和属主异常。能力不足时在状态中附 `warnings`，不能谎报可派发。P1、P2 再补齐业务解析。

## 5. Hook 到活动接口

`hook.notify(started_ns)` 读取至多 1 MiB 加一字节，超限即丢弃。只接受 `hookEventName=Stop`、合规会话 ID、真正的布尔 `fullyIdle` 和大写枚举字符串 `terminationReason`。可选根 ID 缺省转空串，非空且不等于目标时丢弃。只复制下例字段，`event_id` 每次随机生成 32 位小写十六进制，`started_ns` 取进程启动时本机单调时钟。示例中首行为 stdin，次行为发往 `stop.sock` 的独立通知。

```jsonl
{"hookEventName":"Stop","conversationId":"c1","fullyIdle":false,"terminationReason":"NO_TOOL_CALL","lastUserInput":"应丢弃","transcriptPath":"应丢弃"}
{"conversation":"c1","root":"","fully_idle":false,"reason":"NO_TOOL_CALL","started_ns":123000,"event_id":"cccccccccccccccccccccccccccccccc"}
```

Hook 不读文件、不查服务、不发业务指令。连接及写入各限 150 毫秒，通知失败不落盘、不重试。包括输入无效、无插件或连接失败，均输出单个 `{}`、退出 0，不回显 stderr 中的输入。配置中的 2 秒是宿主兜底。Sidecar 再校验一次字段和时钟，不处理未来时间、窗口之前的事件、非顶层会话或同 ID 重复事件。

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

`observer.StopInbox` 每个观察窗口一个实例，持有会话 ID、开启时刻、已见事件 ID 和有界 FIFO。`receive(stop)` 同步校验，按到达顺序放入，窗口内时钟倒退或相同时间无法判序时显式标记冲突，不盲目覆盖。`next_activity` 消费一次，取消等待不能清空其他事件。每窗最多 64 条待处理信号、1,024 个去重 ID，超限报告 `event_gap` 并触发重新核对，不能因最后一个 true 结算。无受管窗口立即丢弃，P1 仅为待绑定新建作例外。

首版仅实现 `StopInbox`。扩展接口允许未来等待来源只报告 `Activity(True, None)`。缺少终止原因不能制造 `NO_TOOL_CALL`。没有内部 RPC 适配器、启用选项或故障回退。

## 6. 验证和交接

```bash
python3 -B -m unittest discover -s tests -v
bin/agy-bridge --help
printf '%s\n' '{"hookEventName":"Stop","conversationId":"c1","fullyIdle":true,"terminationReason":"NO_TOOL_CALL"}' | python3 -I -B plugin hook
```

- `test_cli.py` 用真实进程检查帮助、输入错误、单对象 stdout、退出码、中文输入和非仓库工作目录。`test_ipc.py` 使用临时 HOME 启动两个实例，检查第二个无法抢占、错误模式和链接被拒、坏帧不影响下个连接、禁用后退出 4、停机清理。用模拟 peer 凭据覆盖 UID 不符。
- `test_hook.py` 按清单的 cwd 和命令启动进程。监听临时套接字核对上述字段，测试错误事件、子会话、重复 ID、false→取消→true 依次消费、无监听、超时、超长输入、恶意路径、通知通道不能派发。若测试入口没有注册观察器，验证接收后无留存。
- `test_conversations.py` 用回环模拟服务断言路径、头和正文。覆盖包装及裸响应、目标不符、归档、子会话、缺状态、损坏文件、超时和重定向。确保没有对第二地址的连接。
- 真机在授权的隔离项目中用 App 审核并启用全局测试包。把插件放到 `~/.gemini/config/plugins/antigravity-bridge/`，已有同名目录时不覆盖。桌面建立普通测试会话，记录 ID。在终端、Codex 和 Pi 的实际执行环境各跑 `bin/agy-bridge status --session "$SESSION_ID" --json`，确认同实例、目标一致和记录可读。用测试专用代码在该实例为这一 ID 临时注册收件箱，仅计数、记录布尔值及原因。桌面发一条无工具的简答请求，确认顶层 Stop 可送达，撤下注册和测试包。不能用工作区 Hook 或外部进程能读文件代替。

交给 P1 的产物为 `dispatch` 分支、可注入的 `post/get`、`StopInbox`、套接字夹具和实机证据。沙箱拒绝、运行目录差异或插件没有读取权限时报告实际限制，不修改用户审批策略。
