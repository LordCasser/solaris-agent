# 16. Timeline 树状分支与原子 Rewind

> **架构状态说明**：本章定义 `v0.20.0`（Schema v7，`timeline-branches@0.7.0`）单日志内的不可变前驱树状时间线、**全会话多对话静止安全点判定（含 `stagedEvents`、未结案 `delegation:*` 与活跃 `subtree-close:*` 意图）**、空闲态幂等原子 `rewind` 与 `409 implementation-incompatible` 门禁、分支拓扑枚举 `branches()` 与冻结分支黑盒等价查询，以及 `CompactionView` 分支继承规范。

## 16.1 同日志不可变前驱链表达树状分支

当业务希望从历史稳定安全点（如 `A3`）换一种假设或配置重新推演时，系统既不物理覆写日志抹除 `A4`，也不必克隆整个会话目录，而是在同一个 `journal.jsonl` 内通过不可变前驱指针（`parentCommitSeq`）与统一 `forkNode` 表达分支树：

```text
                 A4       原分支 A（冻结保留，仍可通过 branches() 枚举并指定 branchId 黑盒等价查询）
                /
A1 ── A2 ── A3
                \
                 B4 ── B5 当前活动分支 B（head = B5）
```

逻辑时间线沿前驱链回溯唯一确定 `A1 → A2 → A3 → B4 → B5`，共享公共前缀并彻底隔离旁支 `A4`。所有只读查询接口（`messagesPage`、`messageSummaries`、`turns`、`toolFacts`、`listSafePoints`、`artifactSource`、`readArtifact`）均支持指定冻结 `branchId`（未知 `branchId` 三语言统一报 `404 branch-not-found`），基于时间线区间会计请求可见性返回与活跃分支等价的黑盒查询结果。

树状时间线由五类持久记录协同维护：

| 记录类型 | 核心持久信息 | 架构职责 |
|---|---|---|
| 提交节点（Commit Node） | 物理 `commitSeq`、所属 `branchId`、前驱 `parentCommitSeq` 与 `changes[]` | 唯一标识逻辑分支路径上的原子状态演进 |
| 分支起点（`branch:<id>` / `forkNode`） | 新 `branchId`、父分支标识、继承截点 `baseCommitSeq` | 使刚分叉空分支精确定位共享前缀，并支撑 `branches()` 拓扑枚举 |
| 当前活动头（`session:head`） | `{ branchId, head }` | 标记会话当前唯一允许推进写入的活跃分支末端 |
| 静止安全点（`SafePoint`） | `pointId`、对应 `commitSeq` 与全会话闭合摘要 | 暴露可安全作为 `rewind` 或跨会话 `forkSession(pointId)` 起点的闭合边界 |
| 分叉回执（`rewind:<opId>`） | 幂等 `operationId`、目标 `pointId`、`expectedHead` 与新 `branchId` | 保障重试幂等与异参冲突校验 |

## 16.2 全会话多对话静止安全点判定规则（`pointReady`）

只有当某次提交完成后**整个 `Session` 满足全局闭合静止条件（`pointReady === true`）**时，运行时才将该提交节点登记为合法安全点（`SafePoint`）：

1. **会话初始化完成节点**：根对话已登记且处于初始 `'idle'` 状态；
2. **全会话多对话闭合静止节点**：当前活跃分支内 `ConversationRegistry` 中的**全部对话**均处于 `'idle'` 或 `'closed'`，同时满足以下全部条件：
   - 无未封口工具批次、无在途后台工具任务、无未投递 `deferredResults`、无待消费 `pending-directive`、无挂起 `pending` HITL 交互单、无未投递 `conv:<cid>:inbox:*`、无 `'running'` `sideband:*`；
   - **全部对话的 `stagedEvents.length === 0`**（因 `lifecycle === 'idle' => stagedEvents.length === 0` 强制物化不变量，未物化事件绝不产生半截安全点）；
   - **不存在未结案的正式委派 `delegation:*`**（仅 `status ∈ { 'queued', 'running' }` 阻塞 `pointReady()`；已结案但因 QNX 隔离未交付的记录不阻塞）；
   - **不存在未清除的持久子树关闭意图 `subtree-close:*`**（大子树 `> 512 KiB` 分块终结期间，仅在最终收口批次清除意图并提交 `safePoint: true`）。

处于流式生成、工具执行、委派等待或 `paused` 的中间节点均不登记为安全点。

## 16.3 空闲态原子 `rewind` 执行协议与漂移门禁

`rewind` 遵循**“兼容性核验 → 先停稳 → 校验目标分支 → 原子分叉 → 零自动重跑”**契约：

1. **三语言统一前置校验与错误码**：
   - 入口先执行 `ensureCompatible()`（已漂移会话直接报 `409 implementation-incompatible`）；
   - 校验 `operationId` 格式与长度（正则 + `<= 128`，非法报 **`400 invalid-request-id`**）；同 `operationId` 重复调用同时比对 `pointId` 与 `expectedHead`（完全一致幂等返回，任一冲突报 **`409 request-id-conflict`**）；
   - 未知安全点报 **`404 rewind-point-not-found`**；内部游标损坏（`current === null`）报 **`503 corrupt-session`**；
   - 会话未满足静止或存在 `closingConversations` 内存关闭屏障时，拒绝隐式强杀并报 **`409 rewind-busy`**；
   - 传入 `expectedHead` 与当前 `session:head` 不一致时报 **`409 stale-branch`**。
2. **目标安全点快照引用完整性与 `bindingFallback` 单哈希漂移门禁**：
   - 在提交 `forkNode` 前，检查目标安全点快照（含 `rootProfileId` 与目标分支全部对话，包括已 `'closed'` 对话）在当前 `HostSurfaceSnapshot` 与 `bindingFallback` 下的引用完整性；
   - 对目标分支未 `'closed'` 对话上失效的持久化绑定经 `bindingFallback(phase: 'rewind')` 解析（`'strict'` 或拒收报 `409 implementation-incompatible`，自定义非法返回报 `400 invalid-fallback-binding`）；单哈希门禁比较经回落后的目标有效实体集合与当前活跃分支实体集合：若不重引入新实体（`reintroducesEntity === false`）则放行，否则保守拒绝报 **`409 implementation-incompatible`**。
3. **单行原子切换**：校验通过后，在单次提交中写入新分支 `forkNode`、切换 `session:head`、仅对目标分支**非 `'closed'` 对话**物化回落后的 `activeBinding`（已 `'closed'` 对话保持不可变）、分支作用域清理 `subtree-close:*`、同步重建内存 `ConversationRegistry` 与 `DependencyWaitGraph`（零残留旧分支边），并记录 `rewind` 回执；随后由宿主显式提交新指令驱动新分支演进。

## 16.4 跨分支的 `CompactionView` 继承、附件归属与快照隔离

1. **`CompactionView` 分支继承边界**：分支 B 从节点 `A3` 分叉时，仅继承提交点位于 `A1..A3` 祖先路径上且 `coveredThroughSeq <= A3` 的压缩视图；`A4` 产生的压缩视图对 B 不可见；L2 校准样本槽在 `rewind` 时同步一次性重建恢复目标分支状态（与冷开逐字节等价）。
2. **冻结请求快照与附件隔离**：历史 `request:<requestRef>` 绑定其分支节点与当时 `CompactionView`；跨对话交接的 `artifactRefs` 严格受目标分支可达性校验保护。
3. **外部副作用与用量总账边界**：`rewind` 不回滚截点后已对外部系统产生的物理副作用；会话总 `usage()` 与 `confirmedSessionTokensLowerBound` 忠实覆盖全部物理分支（含已冻结分支）的真实 `attempt` 消耗。
