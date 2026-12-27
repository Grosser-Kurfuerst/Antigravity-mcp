# Antigravity Bridge

Antigravity Bridge 旨在让 Codex、Pi 等编程助手通过 MCP（模型上下文协议），把开发任务交给 Antigravity 桌面端的 Gemini。你可以在桌面端的同一条会话里查看进展、补充要求，或随时接手。

项目计划复用桌面端已连接的 Antigravity Server，让编程助手既能在指定项目中新建会话，也能接着你和 Gemini 已经讨论好的方案继续工作。

## 典型场景

1. 你在 Antigravity 里和 Gemini 讨论好方案，再让 Codex 在原会话中委派实现和测试，无需复制聊天记录。
2. Gemini 执行期间，你可以在桌面端查看改动、处理权限请求，或直接补充要求。
3. Codex 取回本次任务的回复，独立检查代码和测试结果。发现问题时，它可以在原会话中请 Gemini 继续修复。

## 当前进度

已在 Antigravity Server 2.43.1 上用临时 Sidecar 验证了两条路径。在指定的已有项目中新建会话后，桌面端会自动显示。向该项目的已有会话续发时，消息显示为普通用户输入，并能逐轮指定 Neon High 或 XHigh。

目前只测试了短文本对话，尚未提供可安装的 MCP 服务。下一步将验证桌面端手动创建的会话、真实代码修改，以及用户插话或后台任务运行时能否准确取回本次委派的结果。

详见[需求文档](docs/requirements.md)、[联调记录与验证计划](docs/validation.md)和[文档索引](docs/README.md)。
