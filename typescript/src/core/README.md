# `core/` — 核心执行组合层

`core/` 是 Solaris Agent 的统一核心执行组合层，承载全部 5 层能力：统一 11 相位 ReActLoop、非侵入式 `conversation.sideband`、闭合单元选择性压缩与精确召回、单一自动重叠五车道 `ToolScheduler`、成对合成跨对话协作以及纯同步只读表面视图。

## 架构位置与职责边界

在整体分层中，`core/` 位于 [session/](../session/README.md) 之下、[records/](../records/README.md) 与 [llm/](../llm/README.md) 之上：

- **结构化端口解耦**：`core/` 不反向导入 `session/`；所有持久化提交、跨对话协作操作、交互通道创建与凭证解析均通过 `session/` 注入的结构化宿主端口完成。
- **异步 I/O 与提交临界区分离**：模型流式采样、并发工具执行与异步后台压缩均在无锁异步状态下执行，仅在原子状态收口点请求会话提交锁。

## 子模块导航

本目录无直接 `.ts` 源码文件，按职责划分为 9 个子模块：

| 子目录 | 架构职责 |
|---|---|
| [execution/](execution/README.md) | 统一 11 相位 `ConversationTurnDriver`、三维解耦配额与看门狗（`quotas`）及双水位单飞压缩协调器（`compaction`） |
| [sideband/](sideband/README.md) | 对话级三阶段非侵入 `sideband` 原语（100% Prefix KV Cache 复用）与单次有效封口的 `SidebandCommit` |
| [context/](context/README.md) | 不可分割 `ContextUnit` 切分、`CompactionPlan` 连续分区与净收益校验及 `CompactionView + RawTail` 消息组装 |
| [recall/](recall/README.md) | 闭合单元坐标精读（0 模型调用）与词法检索及可选辅助合成 |
| [conversation/](conversation/README.md) | 合成收件箱排空（`inbox`）与 [delegation/](conversation/delegation/README.md) 跨对话协作工具及有向等待图 |
| [model/](model/README.md) | 冻结模型请求与上下文预算、单次 `attempt` 执行、流式预览观察、v5 调度投影与技能目录披露 |
| [tool/](tool/README.md) | 工具注册表、五车道 `TurnScheduler`、`SchedulingTurn`、`submit_turn_output`、`ask_user`、`approvalGate`、证据附件、延迟发现与 MCP 客户端 |
| [surface/](surface/README.md) | 无 IAM 过滤的纯同步只读表面视图投影（会话、输入、响应、预算、活动、工具事实/事件与用量） |
| [prompts/](prompts/README.md) | 随包分发的 7 份系统提示词文本资产（`foundation/`、`scheduling/`、`runtime/`、`compaction/`、`interaction/`） |
