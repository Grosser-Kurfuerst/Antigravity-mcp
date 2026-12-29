# 文档索引

- [安装与使用](../README.md) — 提供给 Agent 的安装提示词、插件与 Skill 手动安装步骤和委派示例。
- [Antigravity 委派 Skill](../skills/delegate-to-antigravity/SKILL.md) — 说明会话选择、实施工作流选择、静默等待、结果回收和独立验收。
- [Antigravity 桌面端任务委派需求](requirements.md) — 说明通过 CLI 委派开发任务的使用场景、首版范围、交互要求与验收标准。
- [Antigravity Bridge 系统设计](design.md) — 说明 CLI 命令契约、插件分工、任务状态与故障恢复。
- [Antigravity Bridge 实现手册](implementation/README.md) — 汇总插件目录与模块职责、共同契约、阶段文档和验收顺序。
- [首版缺陷修复与架构重构实施方案](implementation/refactoring.md) — 说明回归场景、完成判据、模块拆分、性能与安装兼容性及各阶段验收标准。
- [代码精简实施方案](implementation/simplification.md) — 说明内部接口、任务决策和测试夹具的精简步骤与等价性验证方法。
- [联调记录与验证计划](validation.md) — 汇总接口实验、桌面真机验收、模块重构与历史安装包兼容性验证。
- [P0 真机 Stop 计数验证挂接](stop-probe.md) — 说明仅适用于 P0 独立测试包、明确目标会话、有界并在结束时注销的 Stop 计数验证方法。
