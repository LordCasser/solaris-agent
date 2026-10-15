# Grow：提示词与扩展机制的原始源码研究

固定提交：`0a0dd07cd3aa35d39365ae971df8f9b316185c9d`（2026-10-15 获取）；静态阅读，未重跑仓库测试。此版本比 2026-10-12 历史对照使用的 Grow 7b7d56ab 更新。

## 1. Prompt 不是一块全量替换的字符串

PromptContext 分为稳定 system head 与可变 Agent role。head 只含 mandatory foundation 和 primary/subagent audience；Agent 政策、工具指导、memory capability 与角色正文被有意放在可变层。实现：[crates/codegen/agent/src/prompt/context.rs](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/prompt/context.rs#L25-L155)。

- render_with_renderer：mandatory-core + 对应 audience，去空段后拼接。
- render_role_with_renderer：Extend 模式加 standard guidance；Full 模式省略这份可选指导，但并不移除强制 foundation/audience。然后加 authored role，再加 session extensions。
- 角色层注释明确对应 append-only system.role 的 Timeline control context。
- AGENTS.md 从根到 CWD 收集，作为 user reminder；主会话与子会话均可获得项目指令，不能把它当静态 system head 的一部分。

原始模板入口：[crates/codegen/agent/src/prompt/template.rs](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/prompt/template.rs#L1-L17)。模型实际会收到什么还取决于 renderer 的可用工具名、行为切换和 Timeline 投影，不能仅统计某一篇 Markdown 的 token。

构建时接线：[crates/codegen/agent/src/builder.rs](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/builder.rs#L890-L925)；行为模板目录：[crates/codegen/shell/prompts/behaviors/plan/base.md](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/prompts/behaviors/plan/base.md)。在撰写 Solaris 提示词设计时，应分别记录不变规则、角色选择、行为模式、项目材料和本轮动态输入，而不是把所有材料都拼在最前面。

## 2. 插件是资源与执行入口集合

LoadedPlugin 有稳定 id、root/canonical_root、scope/origin、trusted/enabled、skills/commands/agents 路径、hooks、MCP、LSP 配置与 inline 资源等字段。PluginRegistry 保存 session 使用的插件快照，并提供所有权查找；这是 Grow 自有模型，不是 Cordis Service/Fiber。

实现：[crates/codegen/agent/src/plugins/registry.rs](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/plugins/registry.rs#L1-L225)；manifest/discovery 分别在 [crates/codegen/agent/src/plugins/manifest.rs](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/plugins/manifest.rs) 和 [crates/codegen/agent/src/plugins/discovery.rs](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/plugins/discovery.rs)。

重要条件：registry 构造中显式 enabled 且没有 disabled 才启用；启用与信任不是一回事。MCP owner 索引只登记 enabled + trusted 的插件。源码开头的概述不替代具体条件判断，分析以代码为准。

## 3. 信任与热更新边界

项目插件含 hook 脚本、MCP 命令等执行面，trust key 是插件根 canonical path，粒度不是整个 worktree。未信任项目插件的 skills/agents 可发现元信息，但 hooks/MCP/scripts 被阻止。来源：[crates/codegen/agent/src/plugins/trust.rs](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/plugins/trust.rs#L1-L60)。这是一套来源/执行接纳政策，不应被写成进程隔离沙箱。

local_refresh 针对受信任本地安装把 live source 重拷到 managed snapshot；远端 Git 安装另走 update_repo。未 force 的快速比较使用相对路径与长度集合，能发现增删/改名/长度变化，但同路径同长度编辑可漏检。源码明确写出这个边界：[crates/codegen/agent/src/plugins/local_refresh.rs](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/plugins/local_refresh.rs#L57-L64)、[crates/codegen/agent/src/plugins/local_refresh.rs](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/plugins/local_refresh.rs#L129-L168)。

重拷采用临时目录、旧快照移开、promote、失败恢复；不等同于任意在途 hook、MCP 子进程或 Agent 运行栈都无缝热替换。对应测试可从同文件 refresh_promote_failure_rolls_back_to_prior_snapshot 等用例及 [crates/codegen/shell/tests/test_trusted_local_plugin_refresh_e2e.rs](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/tests/test_trusted_local_plugin_refresh_e2e.rs) 复查。本轮只阅读，不宣称通过。

## 4. 外部工具与 Hook 的执行责任

OpenSpec 已定义 MCP 传输生命周期、恢复去重标记、取消、旧请求不得重置新服务等合同。Hook 则先按事件、匹配、启用和策略形成 Execute/Skip 计划。

规范：[openspec/specs/extension-runtime/spec.md](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/openspec/specs/extension-runtime/spec.md#L1-L85)；Hook 实现：[crates/codegen/hooks/src/dispatcher.rs](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/hooks/src/dispatcher.rs)；插件 Hook 适配：[crates/codegen/agent/src/plugins/hooks_adapter.rs](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/plugins/hooks_adapter.rs)。

“支持 MCP”不自动等于支持完整多轮用户交互；“有 plugin reload”不自动等于 Cordis 式依赖传播和资源卸载。做能力比较时必须逐项检查，不按同名名词判等价。

## 5. 当前已写规范与已实现功能的区别

MCP 多轮交互任务文件记录：rmcp 3.5.1 依赖/API 适配与 SDK probes 已完成，但宿主接点 gate、生产 discovery、交互及 TUI 仍有未勾选任务。可保留计划体验的实现项仍未勾选。

原始记录：[openspec/changes/add-mcp-multi-round-elicitation/tasks.md](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/openspec/changes/add-mcp-multi-round-elicitation/tasks.md)、[openspec/changes/retain-plan-for-later-review/tasks.md](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/openspec/changes/retain-plan-for-later-review/tasks.md)。这些是仓库记录的进度，不是本轮执行测试所得结论。

## 6. Solaris 候选借鉴（推论）

可讨论：稳定/可变提示词分层、配置与工具可见性一致、插件身份/来源/信任独立建模、迟到结果绑定实际实例、研究规范与完成证据分开。不能直接断言 Solaris 必须使用 Rust、Rhai、Grow Timeline 或现有 TUI；这些选择尚未由本轮需求确定。
