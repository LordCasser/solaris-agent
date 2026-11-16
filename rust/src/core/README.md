# core：执行组合与单一提交边界

`core/` 是按执行职责划分的能力集合：选择并启动 session 的主工作，推进单个 turn，生成模型上下文，管理模型请求与尝试，执行工具调用并配对回执，投影调用方只读视图。

## 架构位置与职责边界

- 职责参照 [arch_example/core](../../../arch_example/core/README.md)：
  - [execution](execution/README.md) 组合四种策略，
  - [conversation](conversation/README.md) 推进具体 turn，
  - [model.rs](model.rs) 管请求尝试，
  - [tool](tool/README.md) 管外部动作和配对，
  - [context](context/README.md) 生成模型上下文，
  - [surface](surface/README.md) 生成 SDK 只读视图。

边界要点：records 是已提交事实的语义层，storage 管物理追加，session 在原资格和停止顺序上采用变更。core 的异步等待不应持锁跨越远端 I/O，返回后必须复核原执行身份。日志和观察事件不决定业务成功。`core` 不另建调度器：server、session 和 core 共享同一份执行事实。

本目录的父模块声明在 crate 根相邻的 [../core.rs](../core.rs)，本目录不含 `mod.rs`。`model.rs` 是父模块声明，连接 `model/{attempt,request}` 子模块，职责见 [arch_example/core/model](../../../arch_example/core/model/README.md)。

## 当前功能

F1 generation、F4 interactive、F5 工具层与 F6 workflow 所需子集已实现：

- [context](context/README.md)：generation 围栏基线与 interactive 直线投影（前缀恰好一次；assistant `toolCalls` 与 tool 回执的配对字段随历史进入下一请求）；F10-1 起含压缩规则层（预算、闭合区间、摘要输入与采用校验、压缩记录重放）。
- [model](model/README.md)：按采样身份（channel 或 workflow 命名配置）冻结 request（含有效工具 schema）、执行单 attempt；请求上限取声明采样与模型上限的较小值。
- [conversation](conversation/README.md)：主 conversation 记录、0 号前缀消息、物理有序消息（单条与成组追加共享一次计数递增）与 turn 记录形状（F4/F5）。
- [execution](execution/README.md)：generation、interactive 与 workflow 三条执行策略，共享请求冻结、派发、取消等待点；interactive 按"模型轮次→工具批"循环推进（F5），workflow 按检查点调用宿主 `advance` 并经公开句柄推进隔离调查（F6）。
- [surface](surface/README.md)：session/submission 只读投影与消息物理下标分页（含 F3 停止/检查点形态与 F5 tool 消息呈现）。
- [tool](tool/README.md)：定义注册、批次语义（end 独占/串行/预算/目标对话）、授权派发、证据、有界投影与回执配对（F5/F6）。
- [prompts](context/prompts/README.md)：L0 文本资产。

## 文件

文件 | 当前功能

- [`context.rs`](context.rs)
  - 连接 compaction、messages、prompts（crate 内可见）；职责见 [context/README.md](context/README.md)。
- [`conversation.rs`](conversation.rs)
  - 连接 main 与 delegation，导出主 conversation 与 turn 的记录构造/读取（crate 内可见）；职责见 [conversation/README.md](conversation/README.md)。
- [`execution.rs`](execution.rs)
  - 连接 generation、interactive、`r#loop`、workflow；导出四条策略（generation/interactive/workflow/loop）、公开句柄 `WorkflowContext` 与共享的 `prepare`/`dispatch`/`channel_sampling`/`stop_text`；职责见 [execution/README.md](execution/README.md)。
- [`model.rs`](model.rs)
  - 连接 attempt 与 request 子模块，导出 request/attempt 构造（crate 内可见）；职责见 [model/README.md](model/README.md)。
- [`surface.rs`](surface.rs)
  - 连接 usage（空占位）与 views，导出视图函数与 `DEFAULT_LIMIT`；职责见 [surface/README.md](surface/README.md)。
- [`tool.rs`](tool.rs)
  - 模块声明：
  - 连接 registry/arguments/dispatch/evidence/projection/receipt/batch/read_artifact/end 与 mcp（空占位），导出 `Batch`/批次入口、闭合、证据取值、end 文本与 registry 函数；职责见 [tool/README.md](tool/README.md)。

## 子模块文档

- [context/](context/README.md) — 按冻结历史准备模型输入，含 [prompts/](context/prompts/README.md)
- [conversation/](conversation/README.md) — 主 conversation 与 turn 记录形状、[委派](conversation/delegation/README.md)（F7）
- [execution/](execution/README.md) — 主驱动入口与四类策略（generation、interactive、loop、[workflow](execution/workflow/README.md)）
- [surface/](surface/README.md) — 只读活动/事实/用量投影
- [tool/](tool/README.md) — 参数、派发、证据、回执与可选 MCP 接入

[上一级](../README.md)
