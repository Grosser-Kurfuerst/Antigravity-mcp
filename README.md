# Antigravity Bridge

Antigravity Bridge 让终端、Codex、Pi 等编程助手通过同一个命令行工具 `agy-bridge`，把任务交给同机 Antigravity 桌面端的 Gemini。你可以在桌面 App 的同一条会话里查看进展、审批、补充要求或接手。

Sidecar 和 Stop Hook 以全局插件形式安装，由 App 启用和启动。Sidecar 是常驻本机进程，负责派发、观察会话并保留进程内任务和结果快照；命令退出后，其他终端或助手仍可凭任务 ID 查询同一个 Sidecar 实例。

## 当前状态与验收范围

**CLI 和插件已通过核心场景的桌面验证。** 在 Antigravity Server 2.43.1 上已验证不同工作区的新建会话、普通用户气泡、Neon High 和 XHigh 多轮续发，以及 Codex 中断等待后由 Pi 取回同一后台任务的最终结果。

**后台停止已通过专项真机复验。** 在桌面只停止后台命令、没有整轮结论时，Bridge 核对取消通知与会话空闲后返回 `uncertain / background_canceled`，不交付进度正文，允许续发。若命令还在执行或无法核实取消通知，仍会保留占位。详见[复验记录](docs/validation.md#轮询与后台停止专项真机复验)。

**长回复回收和续发已通过专项真机复验。** 在原先无法续发的会话中，CLI 用三种页长逐字取回了 9,239 个字符，并在下一轮正确取回校验词。若完整记录缺失或与截断标记冲突，Bridge 仍会拒绝交付正文。详见[复验记录](docs/validation.md#长文回收与续发专项真机复验)。

**Server 重启后续发已通过专项真机复验。** [本次测试](docs/validation.md#server-重启与原会话续发专项真机复验)中，Server 退出时也停止了 Sidecar 和后台命令。桌面重新连接后，旧任务 ID 返回 `task_unavailable`，原会话和上下文保留。若连接中断或任务返回 `uncertain`，请先在桌面核对原会话，勿直接重发任务。

当前验证环境的 App 不允许创建同名项目，该项真机测试不适用。同名会话已实测可按 ID 区分。详见[真机验收记录](docs/validation.md#9-cli-真机验收)和[首版验收用例](docs/implementation/P3-release.md#5-a1a9-整体验收)。

## 安装、启用与卸载

要求 Linux、Python 3.11+，使用当前普通用户运行，**不需要也不会使用 root 或系统服务**。安装只写入以下用户目录内目标，不修改工作区配置、登录脚本、全局审批或其他插件：

- 插件目录：`~/.gemini/config/plugins/antigravity-bridge/`
- 命令入口：`~/.local/bin/agy-bridge`

```bash
bash scripts/install.sh install
# 将 ~/.local/bin 加入 PATH，或直接使用 ~/.local/bin/agy-bridge
agy-bridge --help
```

安装脚本会预检平台、Python 版本（`python3 -I -B` 运行）、用户目录可写、目标路径无符号链接冲突以及三份插件 JSON 清单；按白名单复制运行文件，并生成固定到该 HOME 插件绝对路径的 CLI 包装脚本（不探测其他目录，启动前核对 HOME 绝对路径和安装用户 UID，不依赖当前工作目录或 `PYTHONPATH`），写入安装标识和文件清单，并在同文件系统临时目录准备好后切换。已有非本项目文件、额外子目录、本地修改或链接冲突时会停止，不覆盖；只有安装标识、清单、全部文件及现有 CLI 均核实为本项目上次安装时，才允许升级替换命令入口。升级失败会恢复原包和原入口，旧版本继续可用。磁盘路径包含空格、引号、`$` 等特殊字符时仍按参数边界处理。

初次安装保持插件停用（`plugin.json` 中 `disabled: true`）。该字段只是安装时的默认值，不能用来检测 App 中的实时启用状态；脚本不会自动启用插件或修改你的决定。安装后请在 Antigravity App 的插件管理中审阅并启用全局插件及其 Sidecar，核对自动化运行状态，再用 `projects --json` 和 `status --session ID --json` 检查实际运行。若凭据已过期且宿主无法恢复，请从 App 重新启用插件；重新启用或重启会丢失进程内任务，旧任务 ID 不再可用，程序不会自行提取凭据。

升级和卸载前需要先在 App 插件管理中手动停用插件并确认实例已停止；脚本会校验安装标识、清单、文件哈希、路径安全与运行目录锁，但不能凭 `disabled: true` 检测 App 的实时启用状态。满足条件后执行：

```bash
bash scripts/install.sh uninstall
```

卸载会完整核对安装标识、清单和文件路径、属主及类型（不跟随符号链接），只移除本包写入且未被用户修改的文件、已停止实例的自有套接字以及本项目自建的空目录；用户修改过的文件、自建空目录、项目、会话及其他文件会保留，不删除整个配置根。卸载期间持有运行目录锁直到文件处理结束，重复卸载安全退出。

## 命令行用法

以下示例中的 `PROJECT_ID`、`ENV_ID`、`SESSION_ID`、`TASK_ID` 都从上一步 JSON 的 `data` 中取得；不要把标题、名称或路径猜成 ID。任务正文从标准输入读取，`--json` 适合脚本和编程助手。

```bash
agy-bridge projects --json
agy-bridge sessions --project "$PROJECT_ID" --page-size 1 --json
printf '%s' '读取工作区标记并报告，不修改文件' | \
  agy-bridge start --project "$PROJECT_ID" --environment "$ENV_ID" \
  --title 'Bridge 联调' --model neon-high --stdin --json
printf '%s' '沿用已讨论的函数名和样例，增加实现与测试并运行测试' | \
  agy-bridge send --session "$SESSION_ID" --expect-project "$PROJECT_ID" \
  --model neon-high --stdin --json

# 保存返回的 data.task_id，先看 ok 和 delivery；不要因未知或超时重复发送
agy-bridge wait "$TASK_ID" --timeout 0 --json
agy-bridge wait "$TASK_ID" --timeout 60 --json
agy-bridge status "$TASK_ID" --json
```

完整命令、参数和返回字段见[系统设计](docs/design.md#2-对外契约)及[实现手册](docs/implementation/README.md)。

## 行为约定

- **审批与人工操作。** Bridge 不代替用户批准、拒绝、取消、归档或删除，也不改变执行权限。需要审批或人工处理时，桌面 App 中完成操作；只有在观察证据中存在明确待处理信号时才报告 `needs_input`，没有信号时保持真实运行状态。允许后继续、拒绝后模型正常解释可以作为 `completed` 交付；正在取消只有结合取消记录、停止、无续行和无新插话才可判为 `canceled`，不交付中间文本。仍有后台命令时禁止向同一会话续发。
- **超时与重等。** `wait --timeout` 默认 30 秒，`0` 为立即检查。单次等待超时退出码为 0，返回 `wait_outcome=timeout`，不取消任务、不改变任务状态、不增加发送次数；之后可用同一个任务 ID 再次 `wait`。CLI 对 `wait` 的响应等待时间会覆盖所请求超时并留出余量。
- **分页。** `projects` 和 `sessions` 的 `--page-size` 为 1–100，默认 20；通过 `next_cursor` 翻页，`next_cursor=null` 才表示来源已翻完。`status TASK_ID` 支持 `--offset` 和 `--limit`，按 Unicode 码点分页，`limit` 为 1–16,384，默认 4,096；重复查询旧任务返回稳定快照，不受后续会话记录变化影响。
- **模型与回退。** `neon-high`、`neon-xhigh` 分别展开为完整模型 ID；省略 `--model` 时不传模型，不强制改成默认值。任务记录 `requested_model`、`observed_models`，最终回复的模型作为 `actual_model`；实际模型与请求不一致时保留回复并给出 `model_mismatch` 警告。模型被明确拒绝时任务为 `rejected / failed`，不切换模型重试；任何投递未知或超时都不授权自动重发。
- **禁用、重启与失联恢复。** 插件必须由用户在 App 中启用或停用；停用或 Sidecar 退出会关闭本机监听并结束或中断等待，已建立连接尽力返回 `unavailable`，否则按 EOF 处理。新 Sidecar 实例不恢复旧任务，旧任务 ID 返回 `task_unavailable`（退出码 3），不能用新会话结果代替旧任务。Server 失联但 Sidecar 存活时，在途任务保留已有事实与快照并标 `stale=true`，暂停新的上游写入；恢复后只读核对项目、环境、会话 ID、输入边界和记录连续性，无法证明连续时保持未知。已完成的旧结果仍可读取；不会擅自重发或把其他会话当作目标。
- **隐私与安全。** 只调用 Antigravity 随附说明中的 `ConversationService` 三个方法和随附 `agentapi send-message --as-user`，不读取 Antigravity 数据库、不调用私有 RPC、不修改全局配置。返回的标题、摘要、模型、诊断和最终正文都会检查是否包含已知服务凭据：命中时阻止相应字段返回，完整回复命中时报 `uncertain / sensitive_result` 且不返回正文。日志只记录稳定错误码和计数，不记录环境变量、请求正文、原始上游错误或记录内容；人读输出转义 ESC 和危险控制字符。
- **进程参数提示。** `agentapi` 续发会短暂把任务正文作为子进程参数传递，同一主机上具备相应权限的用户可能通过进程列表看到；请勿在任务正文中放入不希望在主机内暴露的敏感信息。CLI 入口本身从标准输入读取正文，不把正文放进 CLI 命令行。

退出码：`0` 成功或拿到任务快照（未知、已建、失败、取消、等待超时均继续看业务字段）；`2` 参数/正文/编码错误；`3` 业务拒绝、任务不可用或请求冲突；`4` 连接、权限、协议、传输或上游不可用；`130` 用户 Ctrl-C 中断本次调用，不自动重试。派发在写出请求后断开时，错误中尽力附带预分配 `task_id` 和 `delivery="unknown"`，只能查询原 ID。

## 验证

离线测试使用临时 HOME、本地模拟 HTTP/Unix 服务、模拟 `agentapi` 和真实 Hook 子进程，不访问真实 Antigravity 或用户配置：

```bash
python3 -B -m unittest discover -s tests -v
python3 -B -m unittest discover -s tests -p 'test_regressions.py' -v
bash -n scripts/install.sh
```

其中 `tests/test_recovery.py` 覆盖失联恢复、等待断线/终止和重启拒绝旧 ID；`tests/test_limits.py` 覆盖并发连接、文件读取并发、字节预算、极限转义与凭据阻断；`tests/test_transcript.py` 覆盖全文增量索引、重复刷新、追加/半行/冲突/重写和 32/64/128 轮性能计量；`tests/test_regressions.py` 覆盖 F1～F10 回归；`tests/test_install.py` 覆盖隔离 HOME 下的安装、入口固定与 HOME/UID 校验、18/19/21 文件布局升级与直接卸载、冲突/链接/清单夹带拒绝、升级中途失败回滚、运行目录锁和重复卸载。离线版本、规模、性能与安装证据见[验证记录](docs/validation.md#7-r0r3-缺陷修复与重构离线验收记录)。

详见[需求文档](docs/requirements.md)、[系统设计](docs/design.md)、[首版实现计划](docs/implementation/README.md)、[联调记录与验证计划](docs/validation.md)和[文档索引](docs/README.md)。
