# Antigravity Bridge

Antigravity Bridge 旨在让 Codex、Pi 等编程助手通过 MCP（模型上下文协议），把开发任务交给 Antigravity 桌面端的 Gemini。你可以在桌面端的同一条会话里查看进展、补充要求，或随时接手。

项目复用桌面端已连接的 Antigravity Server。计划将 Sidecar 和 Stop Hook 打包成一个全局插件。Sidecar 是由 Antigravity 启动的本机进程，负责向指定项目派发任务。Stop Hook 在执行循环结束时发出通知，Bridge 再结合会话状态和对话记录取回本次回复。

## 典型场景

1. 你在 Antigravity 里和 Gemini 讨论好方案，再让 Codex 在原会话中委派实现和测试，无需复制聊天记录。
2. Gemini 执行期间，你可以在桌面端查看改动、处理权限请求，或直接补充要求。
3. Codex 取回本次任务的回复，独立检查代码和测试结果。发现问题时，它可以在原会话中请 Gemini 继续修复。

## 当前进度

已在 Antigravity Server 2.43.1 上用临时 Sidecar 验证了两条路径。在已有项目中新建会话后，桌面端会自动显示。续发消息可以显示为普通用户输入。在用户手动创建的会话中，Neon High 和 XHigh 已接续完成两轮代码修改和测试。

目前尚未提供可安装的 MCP 服务。首版不读取 Antigravity 数据库，也不调用未公开的 Language Server RPC。后台命令运行期间会话可能显示空闲，用户取消时也可能缺少通知。无法确认执行结果时，Bridge 应保留可供核对的任务信息，避免把进度或其他轮次的回复交给调用方。

详见[需求文档](docs/requirements.md)、[系统设计](docs/design.md)、[联调记录与验证计划](docs/validation.md)和[文档索引](docs/README.md)。
