# `core/context/` — 上下文组装、逻辑单元与选择性压缩计划

本目录负责把持久化对话消息、技能/提示词与压缩视图投影成发往模型的稳定消息前缀，并承载 Layer 4 逻辑单元切分（`u_<N>` 原子单元与 `c_<N>` 压缩摘要锚点）及严格分区计划校验。对应模块入口为 [../context.rs](../context.rs)。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [messages.rs](messages.rs) | 按既定层次组装系统消息（基础护栏、全局 `workspace_instructions`、Profile 指令、Layer 4b 工具 `usagePrompt`、常驻 `<deferred_tools>` 引导、技能内容与按需能力段落如 `task-board.md`），结合活跃 `CompactionView` 投影模型输入消息序列，并提供 `fold_tool_history_to_text` 为 `SidebandToolsMode::Disabled` 确定性折叠历史工具调用与回执 |
| [units.rs](units.rs) | 将历史消息切分为闭区间 `LogicalUnit`（配对 `assistant(toolCalls)` + 全部 `tool` 回执归为同一原子单元，不拆散未闭合工具步），并维护单元物理索引映射 |
| [compaction_plan.rs](compaction_plan.rs) | 定义 `compaction_plan_schema()`，校验旁路规划模型返回的 `spans` 严格覆盖、无重叠/无空洞、且净 Token 严格下降，生成新代次 `CompactionView` 锚点 |
