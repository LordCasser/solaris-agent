# TypeScript Layer 5 实施设计：非破坏性待回复队列、槽位归还与托管超时看门狗

本文件规定 [2026-11-28-layer-5-hitl-interaction-channel](../../../../openspec/changes/2026-11-28-layer-5-hitl-interaction-channel/design.md) 在 `typescript/src/` 中的模块设计与事件循环资源管理细节。

## 1. 模块职责与单事件循环不变量

1. **`src/session/interactions.ts` 的非破坏性读与原子 `resolve`**：
   - 内存索引维护 `Map<string, InteractionRecord>` 与活跃等待器 `Map<string, Deferred<InteractionSettlement>>`。
   - `listPending(filter)` 与 `get(id)` 直接从内存已提交 `Map` 同步构造深冻结/新拷贝 DTO，零异步 I/O、零状态副作用；即使宿主调用 `listPending()` 一百次并在中途崩溃重启，磁盘与重放后的内存中该条目依然是 `status: 'pending'`。
   - `subscribe({ replayPending = true, signal })` 先按 `createdAt` / `commitSeq` 顺序向新订阅者非破坏性投递当前全部 `pending` 快照，再衔接后续实时创建与结案事件，解决宿主网关断线重连瞬间的竞态漏单窗口。
   - `resolve(interactionId, resolution)`：
     - 先在同步帧检查当前记录状态：若已为 `'resolved'` 且 `canonicalJson(existing.resolution) === canonicalJson(resolution)`，立即幂等返回现有记录而不重复 `Journal.append`；若载荷不同或状态已为 `'expired' | 'cancelled'`，同步抛出 `new ServiceError('interaction-already-settled', ...)`；
     - 校验 `resolution` 符合该交互单 `kind` 的响应 Schema 后，调用 `await journal.append([updatedRecord])`，待 `fsync` 与内存 `adopt` 完成后才 resolve 对应的内存 `Deferred` 唤醒工具流。
2. **`src/core/tool/approvalGate.ts` 与 `turnScheduler.ts` 并发槽位归还协议**：
   - 当 `ConcurrentPool` 为某调用分配槽位准备执行时，若 `approvalPolicy` 返回 `true`：调度器先持久化 `interaction:<id>` 并将该调用状态切换为 `'awaiting_approval'`，**立即释放刚占用的并发槽位并触发 `scheduleNextWave()`** 让后续无需审批的工具立即补位执行；
   - 待 `Deferred` 返回批准（`approved: true`）后，该调用作为高优先已获批项重新申请 `ConcurrentPool` 槽位进入宿主 `execute`；若返回拒绝或超时过期，则直接生成 `isError: true` 结果进入完成缓冲，全程零宿主 `execute` 调用。
3. **定时器生命周期与超大延迟安全处理**：
   - Node.js `setTimeout` 最大安全毫秒数为 `2_147_483_647`（约 24.8 天）；托管看门狗对超过单次上限但合法的有限 `expiresAt` 采用分段重挂策略，并在 `resolve`、`cancel` 或 `session.close()` 时 100% `clearTimeout`，绝不遗留阻止 Node.js 事件循环自然退出的悬挂句柄。
