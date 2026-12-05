# 08 · 崩溃恢复、时间线分支与跨会话安全点分叉

> 对应共同合同：[session-service@1.0.0](../../openspec/specs/session-service/spec.md) · [timeline-branches@1.0.0](../../openspec/specs/timeline-branches/spec.md)

本层规范 `SESSION_SCHEMA_VERSION = 7` 零副作用版本预检、进程 `SIGKILL` 强制终止后的确定性两阶段恢复（含活跃 `subtree-close:*` 分批清扫与 4 类遗留 `delegation:*` 收口）、单会话内同文件多分支 `rewind` 时间线，以及存储层原生跨会话安全点分叉 `forkSession`。

---

## 0. `SESSION_SCHEMA_VERSION = 7` 零副作用前置校验

在进入 `openSession`、`recover`、`forkSession`、`inspectSession` 或未打开会话 `deleteSession` 的可写 `Journal` 打开、尾行修剪、索引刷新或任何 `conversation:*` 解析之前，三语言统一执行只读首行预检：
- 若首行 `session:meta.schemaVersion !== 7`（例如旧版 Schema v6 或更高未来版本卷），立即释放锁并以 **`409 session-schema-unsupported`**（`details: { found, supported: 7 }`）返回；
- 保证对原日志、派生索引与锁目录**零改写副作用**，绝不误报为 `503 corrupt-session`；
- 既有 `v0.19.0` 生成的 v7 会话卷在 `v1.0.0`（及 `v0.20.0`）中直接平滑打开，**零 `409`**（TS 派生索引 v6 → v7 自动自愈重建，Python/Rust 维持 v9）。

---

## 1. 两阶段显式恢复：`session.recover()`

`openSession()` **永远只读加载状态，绝不在后台静默重跑任何模型采样或外部工具**。宿主在服务启动或故障排查后，按需显式调用 `const report = await session.recover()`：

### 1.1 阶段一：无条件确定性本地收尾（纯本地状态收敛）

在发起任何外部网络调用之前，阶段一先完成全部崩溃现场收口并原子落盘：
1. **残缺尾行修整**：截除崩溃瞬间未写完的半行字节（若尾行 JSON 完整仅缺 `\n` 则补换行并 `fsync` 保留）。
2. **活跃 `subtree-close:<targetId>` 持久意图续扫（`<= 512 KiB` 有界分批）**：
   - 若崩溃发生在大子树 `conversations.terminate()` 跨批落盘中途，识别活跃的 `subtree-close:<targetId>` 意图，继续将覆盖子树内尚未落盘 `'closed'` 的剩余后代封口并按 `<= 512 KiB` 分批清扫残留 HITL/排队墓碑/未配对回执，直至最终批次清除意图并落盘安全点；
   - **绝不误伤合法后代**：仅清扫活跃 `subtree-close:*` 意图覆盖的子树，绝不误关自闭 `ephemeral` 父节点合法遗留的 `persistent` 子对话。
3. **已落盘取消与到期轮次结算**：凡已提交 `cancel` 决定或已超 `turnDurationMs` 截止期的活跃 `Turn`，取消关联未决 `interaction:<id>`，补齐成对停止回执并收口回 `idle`（或 `closed`）。
4. **过期 HITL 交互单降级结算**：扫描所有 `status === 'pending'` 且 `now >= expiresAt` 的交互单——`ask_user` 生成超时回执，`tool_approval` 按未审批拒绝生成失败回执（**绝不执行工具**）。
5. **中断采样与未完成工具统一保守收敛（零自动重派）**：
   - **遗留 `pending` `attempt:*` 与运行中 `turn:*`**：三语言统一收口为 `status: 'failed'`、`error.code: 'interrupted-by-crash'`（统一 4 态 `attempt.status = 'pending' | 'succeeded' | 'failed' | 'cancelled'`，不再写入不兼容的 `'interrupted'`）；
   - **未跨过派发线性化点的 `call:*`（`!dispatchStarted`）**：收口为 `status: 'not-executed'`、`error.code: 'not-executed'`（不置 `effectUncertain`）；
   - **已跨过派发线性化点的幂等 `call:*`（`dispatchStarted && replay === 'safe'`）**：收口为 `status: 'failed'`、`error.code: 'interrupted-by-crash'`（不置 `effectUncertain`）；
   - **已跨过派发线性化点的非幂等 `call:*`（`dispatchStarted && replay === 'unsafe'`）**：三语言统一收口为 `status: 'failed'`、`error.code: 'interrupted-unknown'`、顶层与错误内 **`effectUncertain: true`**（对比：活态 `cancel`/`terminate` 排空超时未归的已派发非幂等 `call:*` 统一记为 `status: 'failed'`、`error.code: 'result-unknown'`、`effectUncertain: true`）；
   - `recover()` **永不自动重新派发外部工具动作**（重试由宿主按业务语义显式提交新输入决定）。
6. **4 类遗留正式委派 `delegation:*` 精准收口**：
   - 目标轮次在本次恢复中被收口为 `failed(interrupted-by-crash)` 的 `running` 委派 → 结案为 **`'failed'`**；
   - 恢复期自动关闭的 `ephemeral` 目标下未启 `queued` 委派 → 结案为 **`'closed'`**；
   - 因冷开漂移（`compatible === false`）且存在存活 `pending` HITL 被停泊为 `paused(implementation-drift)` 的目标，其 `running` 与 `queued` 委派按 `WUNTRACED` 结案为 **`status: 'paused', pauseReason: 'implementation-drift'`** 并回收其委派排队项；
   - 发起轮 `delegatorTurnId` 已终结（或非运行态）的未启 `queued` 委派 → 结案为 **`'cancelled'`** 并回收排队项（防止恢复排空为已死父轮凭空启轮）。
7. **半途 `SidebandRun` 与 `stagedEvents` 收口**：未完成提交的在途 `sideband:<runId>` 标记 `failed`（零历史副作用）；任何迁回 `idle` 的 `persistent` 对话在同一原子提交中将 `stagedEvents` 物化为主历史 `role: 'event'` 消息并置 `stagedEvents = []`（维护 `lifecycle === 'idle' => stagedEvents.length === 0`）。

### 1.2 阶段二：核验实现指纹兼容性与逐态续行

按 `phase: 'open'` 结合 `bindingFallback` 核对当前部署的 `implementationHash` v7、模型目录与锁定工具 Schema（不兼容时返回 `report.compatible === false`，保持只读与 `cancel` 可用，等待宿主 `session.rebind()`；`updateSurface` 绝不静默“洗白”冷开漂移会话），恢复持久化 `session:overrides`（`scope: 'session'`；`scope: 'memory'` 冷重开自动清空），并按各对话状态精准续行：

| 崩溃前状态 | `recover()` 阶段二行为 |
|---|---|
| **`idle`**（`compatible === true`） | 恢复 `CompactionView`、`TaskBoard` 与 `waitGraph`；严格按持久化 FIFO 吸收排队纯绑定 `followUp`（零幽灵轮），遇含消息 `followUp`、存活排队 `delegation`（`1 delegation = 1 dedicated Turn`）或无挂起 `ask_user` 的 `wake: 'always'` 收件箱则开启新轮次（`compatible === false` 时严禁绕过守卫排空队列） |
| **存在未过期 `pending` HITL 单** | `compatible === true` 时按 `expiresAt - now` 重新挂载定时器并暴露在 `interactions.listPending()`（批准后经派发前原子复核）；`compatible === false` 时停泊为 `paused(implementation-drift)` |
| **`paused`**（`user_interrupt` / `quota_paused` / `host_pause` / `implementation-drift`） | 完整保留暂停态与 `pauseNote`，**不自动采样**，等待宿主 `resume(id?)` / `resumeAll()` / `steer()`（静默调参使用 `conversations.configure()`） |
| **含未收口运行轮或工具调用的 `active`** | 阶段一已完成中断尝试、工具回执（区分 `not-executed` / `interrupted-by-crash` / `interrupted-unknown + effectUncertain`）与委派结案；已落盘证据的调用使用原证据补齐配对回执；零外部重派 |

---

## 2. 同文件分支时间线与安全点 `rewind()`

单个 `SessionJournal` 内天然支持多分支历史树，绝不原地抹除历史提交记录：

### 2.1 `pointReady()` 与安全点列举 `listSafePoints()`
- 当全会话无活跃对话、无未决交互/排队指令、所有对话满足 `stagedEvents.length === 0`、无未结案委派（`delegation.status ∈ { 'queued', 'running' }`；已结案含 QNX 隔离记录不阻塞）且无活跃 `subtree-close:*` 意图时，`pointReady()` 为 `true`，内核自动落盘不可变安全点 `point:<pointId>`（指向 `node:<nodeId>`）。
- 宿主通过 `session.listSafePoints({ branchId?, limit?, cursor? })` 分页获取安全点列表及当前活动分支头 `{ branchId, head }`；未知 `branchId` 三语言统一返回 **`404 branch-not-found`**。

### 2.2 空闲分支回退：`session.rewind()`
- **统一校验与错误码矩阵**：
  - 全会话须处于静止边界（无活跃工作、无关闭屏障），否则三语言统一报 **`409 rewind-busy`**；
  - `operationId` 执行完整正则与 `1..=128` 长度校验，非法报 **`400 invalid-request-id`**；同 `operationId` 重提时同时比对 `pointId` 与 `expectedHead`，一致幂等返回（`replayed: true`），异参报 **`409 request-id-conflict`**；
  - `expectedHead` 不符报 **`409 stale-branch`**；`pointId` 不存在报 **`404 rewind-point-not-found`**；当前头指针异常缺失报 **`503 corrupt-session`**。
- **前置兼容门禁、`bindingFallback`（`phase: 'rewind'`）与目标分支完整性校验**：
  - 入口先执行 `ensureCompatible()`；
  - 对目标安全点快照的 `session:meta.rootProfileId` 与目标分支全部可见对话（含已关闭对话）结合 `bindingFallback`（`phase: 'rewind'`）解析有效目标实体集合，校验引用完整性与 v7 单哈希漂移（若回落同时重引入当前活跃分支未覆盖的其他实体 `reintroducesEntity === true` 则保守拒绝），任一失败原子拒绝返回 **`409 implementation-incompatible`**（不切分支、不污染当前会话）。
- **分支继承、回落物化与 `subtree-close:*` 清理**：
  - 三语言统一在 `next_seq` 写入显式 `forkNode`（`parent = targetNodeId`、`kind = 'rewind'`，使新分支恒满足 `head !== baseHead`）；
  - 同批次内保留实时 `session:meta.{rootConversationId, metadata, updatedAt, maxSessionTokens}`、恢复目标安全点 `foregroundConversationId`、分支作用域清理目标分支残留 `subtree-close:*`、**仅对目标分支非 `'closed'` 对话物化合法回落绑定（已 `'closed'` 对话绝不改写）**并原子对账 `BINDING_KEY`；
  - 自动继承截至安全点的历史、`CompactionView`、`TaskBoard` 与 `session:overrides`（`scope: 'session'`），并通过 `branches()` 枚举全部活跃与冻结分支拓扑。

---

## 3. 跨会话安全点分叉：`server.forkSession()`

与单会话内的 `rewind` 不同，`server.forkSession(sourceSessionId, { pointId?, newSessionId?, metadata? })` 在**存储层原生创建一个完全独立的物理新会话**，拥有独立的 `sessionId`、干净线性化的单一未冻结分支以及独立的生命周期锁。

### 3.1 两种分叉模式的精确边界

| 维度 | 头部静态分叉（省略 `pointId`） | 历史安全点分叉（指定 `pointId`） |
|---|---|---|
| 源会话静止要求 | **必须静止**：活跃、暂停、关闭屏障或含未决交互时拒绝 `409 session-busy` | **无静止要求**：源会话正在执行更晚的 Turn 2 时，仍可精确分叉已闭合的历史安全点 `P1` |
| `lockScope: 'session'` 跨进程锁行为 | 若源会话在本进程未打开，非阻塞获取源会话排他锁（冲突报 `409 session-already-open`）直至附件复制完成再释放 | 若源会话被他进程活跃持有，**完全不抢源写锁**：单次只读快照 + `schemaVersion === 7` 预检 + `Journal({ readOnly: true })` 截断至最后一个完整 `\n`，零修尾、零写源 `index/` |
| `bindingFallback` 相位 | 活态源会话（本进程已打开且兼容）沿用在线相位；冷源会话走冷开 `phase: 'open'` | 同左 |
| 目标会话锁移交 | 申请并持有目标会话锁 `destLock`，原子写入并**直接移交**给返回的 `Session` 句柄（零空窗）；出错持锁原子回滚目标目录 | 同左 |

### 3.2 重写、附件硬链接与防误报契约

1. **废弃分支剥离与序号连续重排**：沿目标安全点所在可见分支祖先路径提取提交行（丢弃已回退的废弃分支），重排为从 `seq = 1` 连续递增的单一线性未冻结分支；原子重写 `session:meta.sessionId = newSessionId`、`interaction:*.sessionId = newSessionId`，省略 `options.metadata` 时继承切点已提交 `session:meta.metadata`，传入 `options.metadata` 仅覆盖新会话 `session:meta.metadata`（**绝不覆写 `conversation:<root>.metadata`**），无损继承 `session:overrides`（`scope: 'session'`，不拷贝原进程 `scope: 'memory'`）。
2. **精确 Schema 槽位必选附件核验与硬链接**：仅提取被分叉分支实际引用的 `<sha256>.json` / `<sha256>.bin` 不可变附件，优先同文件系统硬链接，跨设备原子复制；若必选附件缺失或源会话中途被删，持锁原子回滚返回 `503 storage-failed` / `404 session-not-found`。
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
