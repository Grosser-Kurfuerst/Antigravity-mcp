# Antigravity Bridge 代码精简实施方案

**状态为已实施。** 基线为 R3 后的 `127f736`。目标是让同一条业务规则只需改一处，减少为旧测试替身保留的分支，保持 [CLI v1](README.md#cli-v1) 和已验证的任务行为。本文可从现有仓库直接执行。历史验收见[验证记录 §7](../validation.md#7-r0r3-缺陷修复与重构离线验收记录)，S3 验收见[验证记录 §8](../validation.md#8-s3-测试精简与最终离线验收记录)。

## 1. 范围和顺序

| 阶段 | 交付内容 | 预计净减 |
| --- | --- | --- |
| S1 | 统一项目分页、记录读取器和会话边界类型，清除失效字段 | 运行代码 140～225 行 |
| S2 | 合并任务决策、事件回放和主记录校验中的重复规则，简化状态提交 | 运行代码 185～285 行 |
| S3 | 合并重复测试数据和文件写入函数，复验整条链路 | 测试代码约 70～120 行，单独统计 |

基线 `plugin/*.py` 共 8,477 行，`tests/*.py` 共 14,021 行，均含注释和空行。运行代码预计净减 325～510 行，约剩 7,967～8,152 行。**8,000 行左右是估计值。** 保留有助于理解边界的注释和显式分支，禁止通过挤短排版、搬到其他目录或删减测试来达标。新回归用例可能抵消测试净减量。

从仓库根目录开始，先记录 `git status --short`、`git rev-parse HEAD` 和第 5 节全量测试结果。环境须允许创建本机 Unix 套接字及在回环地址启动模拟 HTTP 服务。若代码已偏离基线，先核对相关差异，保留后续修复。按 S1 → S2 → S3 执行，每阶段先补缺失的边界测试，在改动前确认预期，再改实现。若发现原有行为与契约冲突，单独记录、复现和处理，避免混入等价重构。

**全过程保持以下边界。**

- 沿用 Linux、Python 3.11+ 标准库、CLI、Sidecar 和 Stop Hook。保留只要求 `next_activity()` 的 `ActivitySource`。不新增运行模块、依赖、内部 RPC 或数据库访问，不调整上游白名单、安装布局和权限。
- 六条命令的参数、JSON 键的存在性、错误码、退出码、模型选择和正文分页保持一致。同一请求最多一次上游写入，提交前拒绝零写入，投递未知不能重发。
- 分别判断任务是否结束、回复属于哪一轮、会话能否续发。仅 `completed` 暴露 `reply_step` 和 `result`。保留单会话占位、不可改写的终态、目标冲突、隐私过滤、容量和并发限制。
- 只用临时 HOME、合成记录、模拟上游和本地替身。保留 18/19/21 文件安装与升级测试。A1～A9 真机验收另行记录，离线通过不改变其状态。

## 2. S1 统一内部接口

### 2.1 项目分页

`plugin/targets.py` 中，模块函数 `projects` 和 `TargetService.projects` 各自实现了续页。保留服务方法作为唯一异步入口。把页内筛选、覆盖范围、下一页偏移和游标生成收进一个同步函数，只接受已加载的目录、实例级 `CursorStore`、项目 ID 序列、偏移和页大小等必要参数。删除同步入口中的重复读盘和临时游标仓库。将 `tests/test_targets.py` 的同步调用迁至服务或拆成目录解析与分页断言。

1. 续页先验证游标的实例、操作、项目、页大小和有效期，再异步加载当前目录。首页保留配置冲突拒绝、缺配置时按项目核实的回退和原有排序。不要把 `sessions` 的上游令牌并入项目分页。
2. 按首页固定的 ID 序列切片，使用最新目录取值。丢失项目时保留已有原因并追加 `project_disappeared`，返回 `partial`。偏移按切片长度推进，禁止用可见条数推进或从下一页补齐。

**验收。** 以 p1～p5、每页 2 项建页。首页后删除 p3、p4 并新增 p6，第二页为空且仍给游标，第三页仅 p5 且游标为空。覆盖部分目录已有原因、过期及跨实例游标、错误参数、缺配置回退和慢目录读取期间其他请求可响应。

### 2.2 读取器和会话结束边界

生产实现以 `plugin/transcript.py` 的 `TranscriptReader` 为准。先对齐替身，再删除 `plugin/observer.py`、`plugin/dispatch.py` 和 `plugin/tasks.py` 的旧接口分支。

| 位置 | 具体改动 |
| --- | --- |
| 测试替身 | 修改 `tests/test_dispatch.py` 的 `FakeTranscript`、`tests/test_limits.py` 的 `SlowReader` 和 `tests/test_observer.py` 的 `CountingReader`，让 `baseline(clear_witness=None)` 可接收具名参数并按测试意图转发或断言。仅测派发且原先不启动观察的用例，显式传 `observer_factory=lambda *_: None`，保留已有的观察计数和故障注入。涉及真实观察的替身优先继承读取器。并发测试的 `SlowReader` 使用无文件游标，需显式模拟该游标的验证结果或改用临时记录 |
| `Observation._reader_call` 和 `_read_cycle` | 传绑定方法，使用同步读取器和 `RefreshResult.rows/complete/cursor/missing`。阻塞 I/O 继续经 `asyncio.to_thread` 和现有信号量执行。直接调用索引快照、恢复、全文证明重置和获取方法。去除读取器方法名反射、同步或异步签名猜测及 `steps` 回退。保留上游异步调用与活动来源接口 |
| `Observation._verify_full_witnesses` | 本轮新证明逐项做 `verify_full_witness`，其余历史证明一次交给 `verify_full_prefixes`。从全部已采信证明汇总步骤摘要传入 `trusted`，包括已在本轮精确核验的步骤。删除旧版单条方法的签名探测和循环回退。校验失败或异常不得当作已通过 |
| `TaskManager.release_slot`、`Dispatcher.send/status_session` | 会话可续发时只保存带会话、项目、环境、主记录游标和全文证明的 `ClearWitness`。收紧字典和参数类型，去掉裸 `TranscriptCursor`、任意对象存储及读取时补造归属的分支。删除 `_supports_clear_baseline`，显式传入已有证明或 `None`。保留无证明时从完整历史建立基线的入口 |

下列检查即使代码相似也要保留各自执行时点。

- 观察轮次在读取步骤后及取得会话状态、核验全文后分别校验主记录。主记录变化或占位版本失效时丢弃旧候选，恢复全文索引、缓存与前缀证明，按原边界重放 Stop。全文失效时撤销依赖它的事实。已经核实的目标冲突不随回滚消失。
- `status --session` 只在目标、空闲状态和文件边界仍匹配时复用 `clear`。向空闲会话追加完整桌面轮次后，查询显示 `unknown`，保留原证明供 `send` 核验旧前缀和追加内容。无效证明或目标冲突不得降级为无证明后在同一请求中继续写入。
- `send` 每次异步核实后、拿到读信号量时和最终绑定前都复核预占。预占失效返回 `busy`，不能被读取异常转换成 `activity_unknown`。保留两次会话查询、写前 `verify_unchanged` 及最终同步绑定。

### 2.3 清理无调用的成员

全仓检索定义、具名参数、字符串调用、测试和文档示例。候选包括 `StopInbox.pop_ready/wait_ready`、`EvidenceState.input_main_row`、`RefreshResult` 的 `steps/line_complete/next_cursor/partial` 别名、`MISSING_REASONS`、`TaskRecord.notify_task_id` 和只被清空的 `TaskRecord.result`。删除后者时同步移除 `snapshot` 的旧回退和赋空代码。保留正文来源 `result_text`、对外 `result` 和请求去重使用的 `RequestEntry.result`。保留 [Stop 探针](../stop-probe.md) 使用的注册与注销入口。

**S1 验收。** 除分页用例外，验证原地取消后续发、追加桌面轮次后续发、项目或环境冲突、全文改写、等待信号量时预占失效。正例只写一次，写前拒绝零写入。补一个批量校验失败或抛错的反例，确认不交付旧正文。保留并发读上限、仅实现 `next_activity` 的替代来源、失联及快照测试。运行第 5 节通用检查。

## 3. S2 合并重复业务规则

### 3.1 纯决策

先按第 4 节建立对照，再修改 `plugin/decision.py`。保持 `Evidence`、`DecisionPolicy`、`Decision` 和 `decide` 的输入输出。沿用现有判断顺序，提取少量带业务含义的函数，不引入规则引擎。

1. 合并 `end_candidate` 中返回值相同的取消与普通路径，保留 `NO_TOOL_CALL` 对未结后台和待补通知的特殊处理。删除 `_decision` 和 `_terminal_decision` 未使用的参数，以及只取默认值的内部传参。保留外层回执在途、失联和禁止升级投递的检查。
2. 把“缺证时复查、耗尽后转未知”收成一个函数。典型输出为 `verifying / None / unknown / missing`，耗尽时变为 `uncertain / 指定原因 / unknown / unknown`，四项依次为状态、原因、活动、复查策略。只合并这两种输出完全相同的分支。尚未看到输入的 `accepted`、`created_only` 和 `unknown` 各自保留原来的等待状态与复查策略。
3. 正常 Stop 下，半行、缺文件和缺新鲜空闲状态共用缺证返回。无有效 Stop 的取消路径中，前面已因半行或缺文件返回，删除后面重复的反向判断及不可达分支。保留取消二次确认、审批、未知结束原因及迟到 Stop 的恢复。
4. 显式取消与失败可共享生成结束决定的代码，保留各自的运行状态条件。终态、回执在途、拒绝和失联优先级不变。目标冲突不得被匹配输入恢复为已投递。插话可使原任务保持未知并在整段会话结束后释放占位。

### 3.2 事件回放和记录读取

- `plugin/evidence.py` 中让 `_recompute_inputs` 清空派生的输入字段后，按原步骤顺序重用 `_append_input_event`。同样将后台开始、未知后台和完成通知提取为单事件更新函数，供顺序追加和 `_recompute_background` 共用。重算从 `initial_pending` 的副本起步，保留历史模式与本轮归属模式的区别。普通追加不排序或回放全部历史，迟到、撤销只重算受影响的部分。
- `plugin/transcript.py` 中合并单行 JSON 解析和步骤连续性检查。共享函数接收上一有效步骤与摘要、错误码，返回去重后的行及新边界。仅忽略紧邻且同号同摘要的副本，拒绝冲突、跳号、倒序与布尔步骤号。保留 `baseline` 对空文件和半行的拒绝，`refresh` 只消费完整行并保留未完成边界。两条路径分别沿用 `activity_unknown` 与 `history_changed`，超限处理保持原样。
- 复用完整普通末轮判断及 `_baseline_from_rows`。从已知结束边界恢复时，若有追加，必须有边界后的新输入与无工具的最终回复。若无追加，保留凭已验证边界继续的路径，包括取消结束的会话。两条路径都保留主记录和全文核验。

### 3.3 观察与提交

在 `plugin/observer.py` 中只计算一次目标冲突、历史失效和允许发布模型信息等公共条件。分别保留重试计时依据 `_stamp` 与是否发布变化的 `needs_commit`。查询唤醒不能重置补证预算。保留 `ObservationCommit` 对保持原值、明确清空和赋新值的区分，禁止把所有空值统一处理。

在 `plugin/tasks.py` 的 `commit_observation` 中合并两处分配新版本、唤醒等待者和按需释放占位的尾部步骤。先核对任务、占位和版本。旧终态只更新会话活动及释放资源，不改任务结果。新完成任务仍须核对正文、步骤、敏感内容和最终容量。核验到提交之间不插入 `await`，不能重复扣减或释放其他任务的额度。

**S2 验收。** 第 4 节差分零差异。用 `tests/test_evidence.py` 的快照比较整批、逐步、迟到补读、撤销再补读的最终事实，另核对历史变化、输入归属和未结后台集合。保留 400 轮顺序追加不触发整体重算的断言。验证半行跨刷新、重复行跨游标、同号冲突、回滚后重新验证、终态迟到回执和多等待者唤醒。执行第 5 节通用检查及三次核心回归。

## 4. 决策差分检查

在仓库根目录运行以下一次性命令。它从 Git 读取固定版本的纯决策文件，用两版各自的类型构造相同输入，逐项比较七个输出字段。首次在未改动的基线上自检，S2 和最终验收各执行一次。若后续已另行修复决策语义，先确认并记录新的对照提交。正常单测不依赖 Git 或历史副本。

```bash
python3 -I -B - <<'PY'
from itertools import product
from pathlib import Path
from runpy import run_path
from subprocess import check_output
from tempfile import TemporaryDirectory
from types import SimpleNamespace

with TemporaryDirectory() as directory:
    path = Path(directory) / "before.py"
    path.write_bytes(check_output(["git", "show", "127f736:plugin/decision.py"]))
    old = SimpleNamespace(**run_path(str(path)))
new = SimpleNamespace(**run_path("plugin/observation/decision.py"))

def outcome(module, stop, run, delivery, inputs, extra, exhausted, confirmed):
    events = () if stop is None else (module.Activity(*stop),)
    fields = dict(delivery=delivery, input_step=inputs, stops=events,
                  run_state=run[0], fresh_idle=run[1], last_step=2, reply_step=2)
    fields.update(extra)
    policy = module.DecisionPolicy(retry_budget_exhausted=exhausted,
                                   cancel_confirmed=confirmed)
    d = module.decide(module.Evidence(**fields), policy)
    return (d.state, d.reason, d.delivery, d.activity, d.release_slot,
            d.candidate_reply_step, d.recheck)

stops = [None, (False, None, 1), (False, None, 2), (True, None, 2)]
stops += [(True, reason, 2) for reason in
          ("NO_TOOL_CALL", "USER_CANCELED", "ERROR", "WAITING_FOR_APPROVAL", "OTHER")]
runs = [("RUN_STATE_IDLE", True), ("RUN_STATE_IDLE", False),
        ("RUN_STATE_RUNNING", False), ("RUN_STATE_CANCELLING", False), (None, False)]
variants = [{}, dict(partial_line=True), dict(transcript_missing=True),
            dict(pending_background=1), dict(background_unknown=True),
            dict(result_incomplete=True, pending_background=1),
            dict(canceled_step=2, reply_step=None), dict(ambiguous_input=True),
            dict(target_mismatch=True), dict(input_unverified=True)]
cases = product(stops, runs, ("accepted", "created_only", "unknown"), (0, None),
                variants, (False, True), (False, True))
for count, case in enumerate(cases, 1):
    before, after = outcome(old, *case), outcome(new, *case)
    if before != after:
        raise SystemExit(f"{case!r}\n{before!r} != {after!r}")
print(count, "cases matched")
PY
```

预期输出 `10800 cases matched`。组合包括边界输入，不能代替 `tests/test_decision.py` 中的明确预期或异步回放。遇到差异时保留首例，按原判断顺序定位原因，补成固定断言，不能更新对照结果来消除失败。

## 5. S3 测试精简与最终验收

本阶段只改测试及验收记录。先迁移 `tests/test_limits.py`、`test_recovery.py`、`test_observer.py`、`test_tasks.py` 和 `test_wait.py` 中重复的输入、回复及文件追加函数。

- 直接使用 `tests/helpers.py` 的 `make_user_input`、`make_reply`、`make_tool_planner`。尤其注意 `test_tasks.py` 旧签名是 `reply_row(step, model, text)`，迁移为 `make_reply(step, text, model=model)`，用原有两轮不同模型和正文断言检查参数顺序。
- 分别追加主记录和全文用 `append_main_rows`、`append_full_rows`。确需一起写的测试共用一个函数，先写主记录，仅在 `full_rows is None` 时复用主记录。显式空列表表示暂时没有全文。保留半行、损坏文件和乱序追加的独立构造。
- 保留测试用例名称、子场景、原始预期和独立写入计数。真实子进程、受控时钟与事件屏障各有用途。只合并输入和时序完全相同的夹具，避免统一成带大量开关的模拟框架。

**每阶段通用检查。** 以下命令从仓库根目录运行。全量测试必须成功，原 228 项均应仍被发现，无新增跳过。按阶段复核差异和验收结果，精确暂存相关文件并检查 `git diff --cached`，通过后独立提交，记录提交号、净行数、测试结果和未验证项。

```bash
python3 -B -m unittest discover -s tests -v
bash -n scripts/install.sh
wc -l plugin/*.py plugin/*/*.py
wc -l tests/*.py
git diff --check
git diff --cached --check
```

**S2 和 S3 追加检查。** 三次均须独立通过，保留原 36 项核心回归及 F1～F10 的正反例。S3 再执行第 4 节命令，并核对全量测试中的安装和性能结果。

```bash
for run in 1 2 3; do
    python3 -B -m unittest discover -s tests -p 'test_regressions.py' -v || exit 1
done
```

**最终通过条件。** 32、64、128 轮冷启动各自主记录和全文最多全扫描一次，全文读取量不超过文件大小两倍，解析次数不超过轮数的五倍。未变文件不重新扫描，追加只解析新增完整行，前缀冲突和候选回滚仍可检出。旧布局可升级或直接卸载，混合布局仍拒绝。S3 提交前核对 `git diff --stat 127f736 -- plugin tests` 与分组行数，计入新增文件。在[验证记录](../validation.md)追加本次实测值和剩余风险，保留 R3 历史数据。任何回归都先修复并重跑，不能按净减行数抵消。
