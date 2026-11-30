# 架构演进 Layer 1：统一 Conversation 核心底座、声明式 Profile 与跨对话结构守卫

## Why

当前 `0.3.0` 基线存在三处阻碍向通用自洽 Agent 运行时演进的根本结构耦合：

1. **业务形态硬编码进内核通道**：SDK 将执行能力切分为 `generation`、`workflow`、`interactive`、`loop` 四套互不相通的固定通道接口与存储键空间（如根 `'conversation'`、委派 `conversation:child:<parentTurnId>:<key>` 与 `WorkflowRecord.investigations`），导致连续对话、严格结构化交付与多智能体协作无法在同一套底座上自由组合，定时循环等纯宿主调度逻辑侵入内核。
2. **业务鉴权越界侵入运行时**：SDK 承担了业务层主体身份 `Principal`、三态授权回调 `authorize`（`allow | deny | unknown`、`auth_blocked`）与单调数据血缘 `sources` 撤权复核，将宿主应用状态机与 Agent 执行机制深度缠绕，污染了读取、摘要、召回与统计全链路。
3. **配额模型与长会话演进冲突**：以输入树累计上限为核心的预算无法区分“单轮推理防失控软预算”、“单步网络/工具存活性看门狗”与“整会话累计资源水位”，且缺乏与能力开关同源装配的双层工具提示词架构。

遵循 **Gall 定律（复杂可工作的系统必然演进自简单可工作的最小系统）**，Layer 1 作为全套五层演进路线图的地基，不急于引入复杂的异步五车道调度、旁路采样或人工审批队列，而是率先收敛出一个**概念纯粹、零业务 IAM 耦合、零固定通道割裂、可独立编译与端到端闭环验收的最小多 `Conversation` 运行时核心**。

## What Changes

- **移除四类硬编码通道，收敛为统一的 `Session` 与 `ConversationRegistry`**：
  - 废除公开 API 与持久化模型中的 `generation`、`workflow`、`interactive`、`loop` 四套通道声明与专属会话包装。周期触发（原 `loop`）与 HTTP/SSE 传输完全交还宿主应用编排。
  - 引入统一的会话级注册中心 `ConversationRegistry`，以正交持久键 `conversation:<conversationId>` 管理根对话与动态派生的全部 `Conversation` 实例；统一生命周期状态为 `'idle' | 'active' | 'paused' | 'closed'`，提供显式驻留策略 `retention: 'persistent' | 'ephemeral'`、动态前台焦点指针 `foregroundConversationId`（支持 `setForeground` 原子切换）以及满足四项预检不变量的动态重挂载 `reparent`。
- **引入声明式 `Profile` 与三模式 `CompletionPolicy`**：
  - 用声明式 `Profile` 统一表达系统指令、模型选择、有效工具集、上下文策略、委派配额与完成契约。
  - `CompletionPolicy` 划分为语义清晰的三类模式：`open`（自然结束轮次）、`strict`（必须调用内置 `submit_turn_output` 工具并通过 JSON Schema + 宿主 `validate(candidate, ctx)` 门控，取代原 `workflow` 专属 `end` 工具）与 `collaborative`（面向长期驻留协作对话，支持自然收束或结构化提交）。`validate` 拒绝时原地写入 `isError: true` 的 `role: 'tool'` 引导回执，严禁回删已采样消息，确保远端 Prefix KV Cache 零失效。
- **剥离 SDK 侧业务 IAM 与数据血缘鉴权，收敛为纯粹的 `Conversation` 间结构与协作合法性守卫**：
  - **BREAKING**：移除 `Principal`、`submitter`、三态 `authorize`、`auth_blocked` 及消息/附件/统计上的 `sources` 撤权过滤逻辑。业务身份认证与资源访问控制完全交由宿主在调用 SDK 前或业务工具 `execute` 内部按自身业务状态裁决。
  - SDK 严格聚焦并强制执行跨 `Conversation` 的结构与协作不变量：有根树无环性、代数深度双重边界（`maxDepth` 与单调递减 `remainingDepth`）、瞬时活跃子对话并发水位 `maxActiveChildren`（已 `closed` 子对话立即释放配额）、仅限后代范围的取消权限（`not-descendant`）、非自指且状态合法的协作寻址、工具集出生冻结快照 `birthTools` 单调子集隔离，以及 `assistant(tool_calls)` 与 `role: 'tool'` 严格配对闭合。
- **建立双层工具注册与 Layer 4a / Layer 4b 提示词同源装配机制**：
  - 明确区分 SDK 内置运行时工具（`submit_turn_output`、`read_artifact`、`conversation_*` 等，其 Layer 4a 提示词与对应能力配置开关严格同源挂载，能力关闭时工具 Schema 与提示词同时物理缺席）与宿主业务领域工具（支持可选 `usagePrompt`，其 Layer 4b 提示词严格随当前 `activeBinding.tools` 确定性序动态注入）。
- **建立三维解耦配额体系**：
  - 将配额正交拆分为：① 按单次活跃轮次计量、每次回到 `Idle` 自动归零的软自主预算（`maxTurnSteps`、`maxTurnModelCalls`、`maxTurnToolCalls`、`turnDurationMs`）；② 单步存活性看门狗（`streamIdleTimeoutMs`、`toolExecutionTimeoutMs`）；③ 可选的会话级累计安全水位（`maxSessionTokens`，触发可恢复 `Paused(quota_paused)` 而非会话永久报废）。

## Non-Goals

- Layer 1 保持确定性的有界工具批同步收束执行，不引入五车道重叠调度与跨步 `Directive` 合并（由 **Layer 2** 交付）。
- Layer 1 不引入 `conversation.sideband` 旁路采样原语与合成工具对协作模型（由 **Layer 3** 交付；Layer 1 保留基础父子生命周期与结构守卫闭环）。
- Layer 1 不改造闭合单元选择性压缩（由 **Layer 4** 交付）。
- Layer 1 不引入人工审批与提问通道 `InteractionChannel`（由 **Layer 5** 交付）。
- 不引入任何 Pass-Through 告警直通路由机制。

## Impact

- **版本与兼容性**：属于 `0.x` 阶段声明式重大架构演进（目标里程碑 `0.4.0` 的第一底座切片）。在闭环实施归档前保持现有 `openspec/specs/` 的 `0.3.0` 基线不动，所有契约增量集中在本变更目录演进。
- **后续演进衔接**：
  - 后继 Layer 2：[2026-11-28-layer-2-scheduler-and-directives](../2026-11-28-layer-2-scheduler-and-directives/proposal.md)
  - 后继 Layer 3：[2026-11-28-layer-3-sideband-and-collaboration](../2026-11-28-layer-3-sideband-and-collaboration/proposal.md)
  - 后继 Layer 4：[2026-11-28-layer-4-selective-unit-compaction](../2026-11-28-layer-4-selective-unit-compaction/proposal.md)
  - 后继 Layer 5：[2026-11-28-layer-5-hitl-interaction-channel](../2026-11-28-layer-5-hitl-interaction-channel/proposal.md)
- **架构设计权威参考**：[01. 系统架构与核心概念模型](../../../docs/design/runtime/01-system.md)、[05. Conversation 生命周期与注册管理](../../../docs/design/runtime/05-conversations.md)、[11. 执行配额、超时与安全守卫](../../../docs/design/runtime/11-execution-boundaries.md)、[15. 构建模型上下文](../../../docs/design/runtime/15-context.md)、[02. SDK 编程接口参考](../../../docs/design/service/02-api.md)、[03. 声明式 Profile 与会话形态编排指南](../../../docs/design/service/03-channels.md)。
