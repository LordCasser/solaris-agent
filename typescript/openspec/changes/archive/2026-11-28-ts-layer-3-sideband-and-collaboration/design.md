# TypeScript Layer 3 实施设计：sideband 快照一致性、合成消息线协议与无环唤醒

本文件规定 [2026-11-28-layer-3-sideband-and-collaboration](../../../../openspec/changes/2026-11-28-layer-3-sideband-and-collaboration/design.md) 在 `typescript/src/` 中的模块设计与协议实现细节。

## 1. 模块落点与职责拆分

- `src/core/sideband/sideband.ts`：封装 `runConversationSideband(conversation, spec)`：
  1. 同步读取目标 `Conversation` 最新闭合边界 `snapshotSeq` 对应的不可变消息前缀引用以及 `conversation.stagedBackfills` 数组浅拷贝，构造零竞态只读请求视图；
  2. 组装模型载荷时直接引用目标对话最近一次冻结绑定的 `system` 前缀与 `lockedTools` 数组（字节级复用），将 `tool_choice` 固定设为 `'none'`，追加本次 `directivePrompt`；
  3. 登记 `purpose: 'sideband'` 的 `attempt` 记录（计入 `maxSessionTokens` 水位与 `usage.ts`，但不递增 `quotas.ts` 的单轮 `turnSteps`/`turnModelCalls`）。
- `src/core/sideband/commit.ts`：构造单次有效（调用结束后即置为已封口以防异步逃逸误用）的 `SidebandCommit` 实例，将 `recordSyntheticExchange`、`commitCompactionView`（校验 `branchId === currentBranchId && snapshotSeq > coveredThroughSeq`）与 `setConversationMeta` 收集为单一 `JournalRecord[]` 批次交由 `journal.append` 串行落盘。
- `src/records/synthetic.ts` & `src/llm/protocol.ts`：
  - 持久层在逻辑 `assistant` 消息上显式存储 `synthetic: true` 布尔标记，严格不污染外部 `role: 'user'` 消息；
  - `llm/protocol.ts` 在投影 wire payload 时：若当前模型协议启用了 reasoning 字段兼容或模型曾产出 reasoning，则为所有 `synthetic: true` 的 `assistant` 消息附加 `reasoning_content: ""`，避免 DeepSeek Reasoner 等网关返回 `400 Missing reasoning_content`。
- `src/core/conversation/delegation/{ask,send,observe,waitGraph}.ts`：
  - 删除混合的 `delegation/message.ts`；
  - `send.ts` 在目标处于 `'idle'` 且 `retention === 'persistent'` 且 `autoWake !== false` 时，在 `journal.append` 入箱成功后同一回调微任务触发 `targetDriver.ensureRunning()`，自动拉起新一轮 `BoundaryCommit` 排空信箱与 `stagedBackfills`；
  - `waitGraph.ts` 提供 `tryAcquireWaitEdge(callerId, targetId)` 与幂等释放句柄 `release()`（放在 `try ... finally` 块确保任何唤醒或异常路径 100% 释放等待边）。
