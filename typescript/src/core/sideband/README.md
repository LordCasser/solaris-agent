# `core/sideband/` — 非侵入式 Conversation `sideband` 原语

`core/sideband/` 实现 Layer 3 的核心原语 `runConversationSideband` 及单次有效封口的提交句柄 `SidebandCommit`，为 `conversation_ask`、宿主 `conversation.probe` 与 Layer 4 选择性跨度压缩提供统一的非侵入式只读采样与受控回写通道。

## 架构位置与职责边界

本模块位于 [core/execution/](../execution/README.md) 与 [session/](../../session/README.md) 之间，依赖 [core/context/](../context/README.md)、[core/model/](../model/README.md) 与 [records/synthetic.ts](../../records/synthetic.ts)：

- **三阶段无锁并发语义**：
  1. `captureSnapshot`：在当前最新闭合边界捕获不可变快照（`snapshotSeq` + 有效 `CompactionView` + 已暂存但未刷入的 `stagedBackfills`），确保连续两次 `conversation_ask` 后者可见前者留痕。
  2. `isolatedSample`：在提交锁之外执行一次隔离模型采样；当目标模型未覆盖时，原样复用目标对话的 `systemPrefix`、有效历史前缀与 `lockedTools`，并传入 `toolChoice: 'none'` 以实现 100% Prefix KV Cache 命中；支持可选 `outputSchema` JSON Schema 校验，且不消耗目标对话前台单轮步数配额。
  3. `onComplete(output, commit)`：先在提交锁外执行宿主 `onComplete` 回调并立即永久封口（`seal()`）该 `SidebandCommit` 实例（彻底消除宿主回调重入 `commitMutex` 死锁风险），随后在单会话提交锁内做分支与生命周期 CAS 校验并原子提交暂存变更。
- **零侵入主循环**：绝不中断、不阻塞也不篡改目标对话正在进行的前台推理或工具调用；对已关闭（`closed`）对话仍允许只读 sideband 采样且拒绝任何回写。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [sideband.ts](sideband.ts) | 定义 `SidebandSpec`、`SidebandOutcome`、`SidebandPort`、`SidebandModelChoice`，实现 `runConversationSideband` 三阶段调度、KV 前缀对齐装配、`outputSchema` 校验与 `sideband:<cid>:<runId>` 审计记录落盘 |
| [commit.ts](commit.ts) | 定义公开 `SidebandCommit`、`SidebandSnapshot` 接口与 `SidebandCommitController`：提供单次封口保护与 `recordSyntheticExchange`、`commitCompactionView`（`branchId` + `snapshotSeq > coveredThroughSeq` CAS）、`setConversationMeta` 三类受控写动作 |
