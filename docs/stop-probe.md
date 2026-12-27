# P0 真机 Stop 计数验证挂接

本文只用于独立真机验收，不是公开功能。正式 Sidecar 不注册任何观察窗口，`Stop` 通知没有受管会话时立即丢弃，不落盘也不保留；CLI 没有 watch 命令，`plugin/__main__.py` 也不提供额外入口。

## 最小测试挂接方法

在由仓库复制出的**临时测试包**里，只对明确目标会话临时注册一个有界收件箱。不要修改正式源码或提交目标会话 ID。

1. 在测试包的 `plugin/sidecar.py` 中，找到 `_run()` 里的 `app = Sidecar()`，在其后加入以下测试代码，并把 `PROBE_CID` 换成桌面手建测试会话的确切 ID：

```python
# --- 仅临时测试包，验收后撤下；不属于正式包 ---
PROBE_CID = "替换为桌面手建会话ID"
probe_inbox = StopInbox(PROBE_CID)
app.register_inbox(probe_inbox)


async def _stop_probe() -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 120  # 最多观察 120 秒
    for count in range(1, 5):  # 最多记录 4 条
        remaining = deadline - loop.time()
        if remaining <= 0:
            break
        try:
            activity = await asyncio.wait_for(probe_inbox.next_activity(), remaining)
        except (TimeoutError, asyncio.TimeoutError):
            break
        _log(f"test-stop count={count} fully_idle={activity.fully_idle} reason={activity.reason}")
# --- 挂接结束 ---
```

2. 在同一个 `_run()` 中，两个监听服务就绪并打印 `ready` 之后、`await stop_event.wait()` 之前，加入：

```python
tasks.add(asyncio.create_task(_stop_probe()))
```

3. 用测试包完成 App 授权启用和只读查询；在桌面为该顶层会话发送一条无工具的简答请求。查看 App 捕获的 Sidecar 日志，应出现 `test-stop count=1 fully_idle=true reason=NO_TOOL_CALL`（布尔值和原因按实际事件为准）。该探针只记录目标会话的计数、`fully_idle` 和 `reason`，窗口最多等待 120 秒或 4 条事件，`StopInbox` 自身另有每窗 64 条待处理信号和 1,024 个去重 ID 上限。

4. 验收后撤销上述临时代码，并停用、撤下测试包。不能用工作区钩子或外部进程直接读取记录代替真实 App 沙箱中的 Hook 送达验证。
