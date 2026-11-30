## ADDED Requirements

### Requirement: ContextUnit 归并索引与 CompactionPlanSchema 旁路配方的模块落点
TypeScript 实现 SHALL 在 `src/core/context/units.ts`、`src/core/context/compactionPlan.ts` 与 `src/core/execution/compaction.ts` 中落地 [context-compaction](../../../../../../openspec/changes/2026-11-28-layer-4-selective-unit-compaction/specs/context-compaction/spec.md) 的单元压缩契约：
1. 上下文压缩 MUST 复用 `src/core/sideband/sideband.ts`（`tool_choice: 'none'` 保留 `lockedTools`）与 `CompactionPlanSchema` 驱动，不得另建绕过 `SidebandCommit` 的裸写通道；
2. 每个 `Conversation` 实例维护唯一单飞句柄 `inFlightCompaction`：后台触发分支 MUST 内部消化传输/校验失败而不产生未捕获 Promise 拒绝，阻塞触发分支（`BlockingCompact`）遇到非空 `inFlightCompaction` 时直接 `await` 同一 Promise。

#### Scenario: 后台压缩采样遇到网络错误时静默降级零 unhandledRejection
- **WHEN** `0.75` 水位触发的后台压缩 `sideband` 因瞬时网关 502 失败，而前台主推理正在正常执行工具
- **THEN** `compaction.ts` 安全清理 `inFlightCompaction` 句柄且 Node.js 进程零 `unhandledRejection` 事件，前台轮次不受中断

## MODIFIED Requirements

### Requirement: 摘要材料由context纯投影且reader复用
`src/core/context/units.ts` 与 `src/core/context/messages.ts` SHALL 以无副作用纯函数从同一分支快照构造压缩候选闭合单元投影与 `recall_context` 检索切片，保证压缩输入与召回读取共享完全一致的单元定界逻辑。

#### Scenario: 压缩输入单元切分与 recall_context 坐标还原逐条对应
- **WHEN** `units.ts` 派生出 `u_1..u_10` 并折叠 `u_2..u_4` 后由 `recall.ts` 读取 `u_2..u_4`
- **THEN** 召回精读还原的消息集合与压缩前 `u_2..u_4` 投影逐字一致

### Requirement: records 从固定快照派生 answer step 闭合前缀
`src/records/closure.ts` 与 `src/core/context/units.ts` SHALL 从固定的分支提交快照确定性识别最后一个完整配对闭合的 `ContextUnit` 序号 `snapshotSeq`，排除任何尚未写入全部 `role: 'tool'` 回执的在途批次。

#### Scenario: 存在未配对在途批次时闭合边界精确停在上一完整单元
- **WHEN** 快照末尾存在刚登记准入但尚未进入 `PairReceipts` 的工具声明
- **THEN** 派生出的 `snapshotSeq` 严格指向该未闭合批次之前的最后一个完整闭合单元

### Requirement: 压缩纯规则与采用一次
`src/core/context/compactionPlan.ts` 的连续区间完备性与净收益校验 MUST 为确定性纯函数；`SidebandCommit.commitCompactionView` 在 `Journal.append` 串行提交帧内检查 `branchId` 一致且 `snapshotSeq > coveredThroughSeq`，确保任何候选至多被采纳落盘一次，过期异步候选自动丢弃。

#### Scenario: 两个不同快照序号的压缩候选先后到达提交点时仅采纳推进更远者
- **WHEN** `snapshotSeq = 12` 的压缩视图已先行落盘，随后 `snapshotSeq = 8` 的旧候选进入 `commitCompactionView`
- **THEN** CAS 校验同步拒绝旧候选且不触发多余磁盘写入

### Requirement: 阻塞摘要沿执行端口原子采用并固定 ask 来源
`BlockingCompact` 相位与手动 `conversation.compact()` 均 SHALL 统一沿 `runConversationSideband` -> `SidebandCommit.commitCompactionView` 原子落盘生效，后续组装模型上下文时直接将 `CompactionView(<= coveredThroughSeq)` 与 `RawTail(> coveredThroughSeq)`（含期间已合入的 `conversation_consulted` 等合成记录）无锁拼接。

#### Scenario: 压缩期间发生的旁路咨询合成记录在压缩落盘后保留于 RawTail
- **WHEN** 在 `snapshotSeq = 10` 启动压缩期间，对话在 `seq = 11` 合入了一条 `conversation_consulted` 记录，随后 `coveredThroughSeq = 10` 的压缩落盘
- **THEN** 下一次组装模型上下文时，`seq = 11` 的咨询记录作为 `RawTail` 完整保留在折叠前缀之后
