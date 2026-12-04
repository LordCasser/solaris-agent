# 08 · 崩溃恢复、时间线分支与跨会话安全点分叉

> 对应共同合同：[session-service@0.15.0](../../openspec/specs/session-service/spec.md) · [timeline-branches@0.6.0](../../openspec/specs/timeline-branches/spec.md)

本层规范 `SESSION_SCHEMA_VERSION = 6` 零副作用版本预检、进程 `SIGKILL` 强制终止后的确定性两阶段恢复、单会话内同文件多分支 `rewind` 时间线（含离线结构漂移守卫与 `BINDING_KEY` 原子对账），以及存储层原生跨会话安全点分叉 `forkSession`。

---

## 0. `SESSION_SCHEMA_VERSION = 6` 零副作用前置校验

在进入 `openSession`、`recover`、`forkSession` 或未打开会话 `deleteSession` 的可写 `Journal` 打开、尾行修剪、索引刷新或任何 `conversation:*` 解析之前，三语言统一执行只读首行预检：
- 若首行 `session:meta.schemaVersion !== 6`（例如 `v0.8.0` 生成的 `schemaVersion = 5`、`v0.7.0` 的 `4` 或更高未来版本卷），立即释放锁并以 **`409 session-schema-unsupported`**（`details: { found, supported: 6 }`）返回；
- 保证对原日志、派生索引与锁目录**零改写副作用**，绝不误报为 `503 corrupt-session`。

---

## 1. 两阶段显式恢复：`session.recover()`

`openSession()` **永远只读加载状态，绝不在后台静默重跑任何模型采样或外部工具**。宿主在服务启动或故障排查后，按需显式调用 `const report = await session.recover()`：

### 1.1 阶段一：无条件确定性本地收尾（纯本地状态收敛）

在发起任何外部网络调用之前，阶段一先完成全部崩溃现场收口并原子落盘：
1. **残缺尾行修整**：截除崩溃瞬间未写完的半行字节（若尾行 JSON 完整仅缺 `\n` 则补换行并 `fsync` 保留）。
2. **已落盘取消与到期轮次结算**：凡已提交 `cancel` 决定或已超 `turnDurationMs` 截止期的活跃 `Turn`，取消关联未决 `interaction:<id>`，补齐成对停止回执并收口回 `idle`（或 `closed`）。
3. **过期 HITL 交互单降级结算**：扫描所有 `status === 'pending'` 且 `now >= expiresAt` 的交互单——`ask_user` 生成超时回执，`tool_approval` 按未审批拒绝生成失败回执（**绝不执行工具**）。
4. **中断采样与未完成工具保守收敛（零自动重派）**：
   - 未保存完整响应的模型 `attempt`（含多尝试重试的任意 `attempt:*`）标记中止，绝不隐式重发；
   - 跨过派发线性化点（已落盘 `dispatchStarted: true`）但尚无证据的调用一律按保守未知结果（`status: 'failed'`, `effectUncertain: true`）收口配对；尚未跨过派发线性化点的调用一律按 `not-executed` 收口配对；`recover()` **绝不自动重新派发外部工具动作**（无论 `replay` 档位如何），重试由宿主按业务语义显式提交新输入决定。
5. **半途 `SidebandRun` 清理**：未完成 `onComplete` 提交的在途旁路采样标记中止（零历史副作用）；已落盘 `stagedBackfills` 完整保留待下一步汇入。

### 1.2 阶段二：核验实现指纹兼容性与逐态续行

核对当前部署的 `implementationHash`、模型目录与锁定工具 Schema（不兼容时返回 `report.compatible === false`，保持只读与 `cancel` 可用，等待宿主 `session.rebind()`；`updateSurface` 绝不静默“洗白”冷打开时已漂移的旧会话）后，恢复持久化 `session:overrides`（`scope: 'session'`；`scope: 'memory'` 仅存内存，冷重开自动清空），并按各对话状态精准续行：

| 崩溃前状态 | `recover()` 阶段二行为 |
|---|---|
| **`idle`**（含已完成前轮的持久子对话） | 保持 `idle` 并恢复 `CompactionView` 与 `TaskBoard`；若存在排队纯绑定 `followUp` 原位吸收不启幽灵轮，若存在含消息 `followUp` 或可唤醒收件箱来信则进入 `BoundaryCommit` 开启新轮次 |
| **存在未过期 `pending` HITL 单** | 按剩余时间 `expiresAt - now` 重新挂载超时计时器，继续暴露在 `interactions.listPending()` 等待宿主 `resolve()`（批准后经派发前原子复核校验工具仍在池内且 `toolFingerprint` 未变） |
| **`paused`**（`user_interrupt` / `quota_paused` / `host_pause`） | 完整保留暂停态与 `pauseNote`，**不自动采样**，等待宿主 `resume()` / `steer()`（如需在 `paused` 态静默改模型/档位而不唤醒，请调用 `conversations.configure()`） |
| **含未收口运行轮或工具调用的 `active`** | 阶段一已将中断尝试、已派发未落盘证据调用（`effectUncertain: true`）与未派发调用（`not-executed`）保守收口配对；已落盘证据的调用使用原证据补齐配对回执；绝不在恢复期自动重跑外部动作 |

---

## 2. 同文件分支时间线与安全点 `rewind()`

单个 `SessionJournal` 内天然支持多分支历史树，绝不原地抹除历史提交记录：

### 2.1 安全点列举：`listSafePoints()` / `safePoints()`
- 每次对话进入完整闭合静止边界（会话初始点、轮次完成静止点）时，内核自动记录不可变安全点 `point:<pointId>`（指向时间线节点 `node:<nodeId>`）。
- 宿主可通过 `session.listSafePoints({ branchId?, limit?, cursor? })` 分页获取安全点列表及当前活动分支头 `{ branchId, head }`；指定未知 `branchId` 时三语言统一返回 **`404 branch-not-found`**（与 `messagesPage` / `messageSummaries` / `toolFactsByRefs` 冻结分支查询保持一致）。

### 2.2 空闲分支回退：`session.rewind()`
- **静止前提**：调用 `rewind` 时全会话必须处于静止边界（无活跃对话、无待决交互或排队指令），否则拒绝 **`409 rewind-busy`**。
- **CAS 与幂等**：传入 `{ pointId, expectedHead?: { branchId, head }, operationId? }`：
  - `expectedHead` 与当前分支头不符 → 拒绝 **`409 stale-branch`**；
  - 相同 `operationId` 与相同参数重提 → 幂等返回原 `RewindResult`（`replayed: true`），参数不同报 **`409 rewind-id-conflict`**；
  - `pointId` 不存在 → 报 **`404 rewind-point-not-found`**。
- **前置兼容守卫与目标分支完整性门禁（`v0.18.0` 三语言统一）**：`updateSurface` 仅保护已打开会话的活跃分支与排队工作，允许在线退役仅存在于冻结历史分支的 Profile/Model/Preset；对应地，三语言 `Session.rewind()` 在入口先校验当前会话 `compatible === true`，并在提交 `forkNode` 前核验目标安全点快照的 `session:meta.rootProfileId` 及目标分支可见全部对话（含已关闭对话）的引用完整性（Profile、模型、允许集、`instructionPreset`、`settlePreset`）与 v6 单哈希结构漂移，任一不满足一律原子拒绝并返回 **`409 implementation-incompatible`**（不切换分支、不污染当前会话）。
- **分支继承与三语言统一 `forkNode` 语义（`v0.11.0`）**：三语言 `rewind(pointId)` 统一在 `next_seq` 写入显式 `forkNode`（`parent = targetNodeId`、`kind = 'rewind'`、不发新安全点，使新分支恒满足 `head !== baseHead` 且 `headSeq === createdSeq > baseSeq`），在同批次内保留实时会话全局 `session:meta.{metadata, updatedAt, limitOverrides/maxSessionTokens}`、恢复目标安全点 `foregroundConversationId` 并原子对账 `binding`；自动继承截至该安全点的可见历史、`CompactionView`、`TaskBoard` 与 `session:overrides`（`scope: 'session'`）状态；已提交的旧分支快照与已发出的固定 `messages()` 游标不受破坏，可通过 `branches()` 枚举全部活跃与冻结分支拓扑。

---

## 3. 跨会话安全点分叉：`server.forkSession()`

与单会话内的 `rewind` 不同，`server.forkSession(sourceSessionId, { pointId?, newSessionId?, metadata? })` 在**存储层原生创建一个完全独立的物理新会话**，拥有独立的 `sessionId`、干净线性化的单一未冻结分支以及独立的生命周期锁。

### 3.1 两种分叉模式的精确边界

| 维度 | 头部静态分叉（省略 `pointId`） | 历史安全点分叉（指定 `pointId`） |
|---|---|---|
| 源会话静止要求 | **必须静止**：活跃、暂停或含未决交互时拒绝 `409 session-busy` | **无静止要求**：源会话正在执行更晚的 Turn 2 时，仍可精确分叉已闭合的历史安全点 `P1` |
| `lockScope: 'session'` 跨进程锁行为 | 若源会话在本进程未打开，**非阻塞获取源会话排他锁**（被他进程持有报 `409 session-already-open`），持续持锁至附件复制完成再释放 | 若源会话被他进程活跃持有，**完全不抢源写锁**：单次 `readFile` 快照 + `Journal({ readOnly: true, initialData })` 截断至最后一个完整 `\n`，零修尾、零写源 `index/`，支持跨进程并发分叉 |
| 目标会话锁移交 | 申请并持有目标会话锁 `destLock`，原子写入并**直接移交**给返回的 `Session` 句柄（零释放重拿空窗）；任一步出错持锁原子回滚目标目录 | 同左 |

### 3.2 重写、附件硬链接与防误报契约

1. **废弃分支剥离与序号连续重排**：沿目标安全点所在可见分支祖先路径提取提交行（丢弃已回退的废弃分支），重排为从 `seq = 1` 连续递增的单一线性未冻结分支；原子重写 `session:meta.sessionId = newSessionId`、`interaction:*.sessionId = newSessionId`，省略 `options.metadata` 时继承切点处已提交的 `session:meta.metadata`，传入 `options.metadata` 时仅覆盖新会话 `session:meta.metadata`（**不再覆写 `conversation:<root>.metadata`**，严格保护对话出生隔离上下文），同时无损继承截至该安全点的 `session:overrides`（`scope: 'session'`；不拷贝原进程的 `scope: 'memory'` 覆盖）。
2. **精确 Schema 槽位必选附件核验与硬链接**：
   - 仅提取被分叉分支实际引用的 64 位 `<sha256>.json` / `<sha256>.bin` 不可变附件，优先同文件系统 `link` 硬链接（零空间拷贝），跨设备回退原子复制；无关或废弃分支的大附件不拷贝。
   - 必选附件完整性校验**仅检查存储自有 Schema 槽位**（绝不误扫业务 `metadata`、内联 `evidence.value`、终态内联 `prepared` 或普通消息文本中的伪造哈希）；若真实必选附件缺失或源会话中途被删，立即触发持锁原子回滚（零残留目录、零孤儿锁）并返回结构化 `503 storage-failed` / `404 session-not-found`。
3. **大小写别名保护**：在大小写不敏感文件系统上，若冷源会话 `session:meta.sessionId !== sourceSessionId` 直接返回 `404 session-not-found`。

```ts
// TypeScript：进程 B 在 lockScope: 'session' 下无锁并发分叉进程 A 活跃运行的会话 S1 的历史点 P1
const forked = await serverB.forkSession('S1', {
  pointId: p1,
  newSessionId: 'S1-alt',
  metadata: { experiment: 'alternative-plan' },
});
// forked 拥有独立 sessionId='S1-alt'、独立会话锁与截至 P1 的完整附件，可立即并发推进：
await forked.submit('Try the alternative architecture instead.');
```
