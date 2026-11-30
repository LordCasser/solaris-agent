# TypeScript 实施 Layer 1：统一 Conversation 核心底座、声明式 Profile 与跨对话结构守卫

## Why

本变更是根共同提案 [2026-11-28-layer-1-conversation-core](../../../../openspec/changes/2026-11-28-layer-1-conversation-core/proposal.md) 在 `@solaris/agent`（TypeScript / Node.js >= 24 原生 SDK）上的实施落地提案。

当前 `typescript/src/` 存在与 `0.3.0` 四固定通道及业务 IAM 强耦合的三组包袱：
1. **四套独立通道实现树**：`definitions/{channel,generationChannel,interactiveChannel,workflowChannel,loopChannel}.ts`、`session/{generation,interactive,workflow,loop,continuation}.ts`、`records/{loop,checkpoint}.ts` 与 `core/execution/{workflow/*,interactive/*,loop/*}` 分裂维护，根对话 `'conversation'` 与子对话 `conversation:child:<parentTurnId>:<key>` 存储键不统一；
2. **全链路业务鉴权与 `sources` 血缘传染**：`records/readSources.ts`、`session/{factRead,credential,inputList}.ts`、`core/surface/{factScope,usageScope}.ts` 与 `core/model/skillText.ts` 在每次历史读取、工具事实分页、技能披露和统计汇总时执行三态 `authorize` 与 `sources` 复核；
3. **旧树累计配额与单一 `end` 工具**：`core/execution/treeQuota.ts` 按输入树累计扣减，而 `core/tool/end.ts` 绑死在 `workflow` 调查对象上。

遵循 Gall 定律，本层复用 `storage/{lock,journal,journalIndex}.ts`、`records/timeline.ts`、`llm/protocol.ts` 与 `core/tool/{arguments,evidence,projection,registry,mcp}.ts` 成熟底座，在 TypeScript 侧率先收敛出零固定通道、零 SDK 业务 IAM、模块边界清晰的最小可工作多 `Conversation` 运行时。

## What Changes

- **公开定义与包根导出重构（`src/index.ts`、`src/definitions/`）**：
  - 新增 `src/definitions/profile.ts`（定义 `ProfileDefinition`、`CompletionPolicy`、`RetentionPolicy`、`TurnQuotaOptions`、`WatchdogOptions`、`SessionLimitOptions`）；更新 `src/definitions/tool.ts` 增加可选 `usagePrompt?: string`；
  - 移除 `src/definitions/{channel,generationChannel,interactiveChannel,workflowChannel,loopChannel}.ts` 及所有 `Principal`、`Authorizer`、`Submitter` 类型声明；包根 `src/index.ts` 导出统一的 `createAgentServer`、`Session`、`Conversation`、`ConversationRegistry` 与 `ProfileDefinition`。
- **正交持久记录与 `ConversationRegistry` 落地（`src/records/`、`src/session/`）**：
  - 新增 `src/records/conversation.ts` 与 `src/session/registry.ts`：在单事件循环内存快照与 `Journal.append` 间同步维护 `session:meta`（含 `foregroundConversationId`）、`conversation:<cid>`、`conv:<cid>:msg:<seq>` 与 `conv:<cid>:branch:<branchId>`；实现 `setForeground` 与四项同步预检的 `reparent`。
  - 移除 `src/records/{loop,checkpoint,readSources}.ts`、`src/session/{generation,workflow,loop,interactive,continuation,factRead}.ts` 及 `src/core/execution/interactive/submitter.ts`，将表面纯同步读取统一收束至 `src/session/session.ts` 与 `src/core/surface/`（移除 `factScope.ts`/`usageScope.ts` 中的 `authorize`/`sources` 遮罩）。
- **`CompletionPolicy`、双层提示词同源装配与三维配额（`src/core/`）**：
  - 用 `src/core/tool/submitTurnOutput.ts` 取代 `src/core/tool/end.ts`：实现 `'open' | 'strict' | 'collaborative'` 三模式门控，宿主 `validate` 返回拒绝时在原批次写入 `isError: true` 的 `role: 'tool'` 回执，保持已采样 `assistant` 引用不变。
  - 重构 `src/core/model/request.ts` 与 `src/core/prompts/`：建立与能力开关共址的 Layer 4a 内置工具指引构造器，以及按 `activeBinding.tools` 确定性顺序拼接的 Layer 4b 业务工具 `usagePrompt` 段；同步更新 `scripts/check-package.mjs` 校验新增内置提示词资产。
  - 用 `src/core/execution/quotas.ts` 取代 `src/core/execution/treeQuota.ts`：维护每次回到 `'idle'` 自动归零的单轮计数器、基于 `AbortController` 的 `streamIdleTimeoutMs` / `toolExecutionTimeoutMs` 看门狗、以及触发 `'paused'`（`quota_paused`）的 `maxSessionTokens` 水位守卫。

## Impact

- **关联根规范契约**：实现 [conversation-runtime](../../../../openspec/changes/2026-11-28-layer-1-conversation-core/specs/conversation-runtime/spec.md) 及其对 `session-service`、`session-configuration`、`tool-conversations`、`conversation-delegation`、`usage-statistics`、`timeline-branches`、`model-catalog` 的全部修订与四旧通道退役条款。
- **后续 TypeScript 分层衔接**：为 [2026-11-28-ts-layer-2-scheduler-and-directives](../2026-11-28-ts-layer-2-scheduler-and-directives/proposal.md) 提供统一的 `Conversation` 执行宿主与 `Journal` 正交记录底座。
