# 16. Timeline 树状分支与原子 Rewind

> **架构状态说明**：本章定义单个会话日志内的不可变前驱树状时间线、**面向多对话注册表的全会话静止安全点（Safe Points）判定规则**、空闲时的幂等原子分叉切换（`rewind`），以及跨分支的 `CompactionView` 压缩视图与对话注册表状态隔离规范。

## 16.1 同日志不可变前驱链表达树状分支

当分析人员或宿主编排逻辑希望从历史上的某个稳定节点（如 `A3`）换一种假设或角色配置重新推演时，系统既不物理覆写日志抹除 `A4` 的历史记录，也不克隆整个会话目录，而是在同一个 `main.jsonl` 内通过提交节点的**不可变前驱指针（`parentCommitSeq`）**表达分支树：

```text
                 A4       原分支 A（冻结保留，仍可指定 branchId 只读查询）
                /
A1 ── A2 ── A3
                \
                 B4 ── B5 当前活动分支 B（head = B5）
```

在物理日志顺序上 `A4` 早于 `B4`，但在逻辑时间线上 `A4` 与 `B4` 的前驱均为 `A3`。当会话当前分支指针指向 `{ branchId: B, head: B5 }` 时，沿前驱链回溯唯一确定逻辑历史 `A1 → A2 → A3 → B4 → B5`，完整共享公共前缀 `A1..A3` 并彻底隔离旁支 `A4`。

树状时间线由五类持久记录协同维护：

| 记录类型 | 核心持久信息 | 架构职责 |
|---|---|---|
| 提交节点（Commit Node） | 物理 `commitSeq`、所属 `branchId`、前驱 `parentCommitSeq` 与本批变更集 | 唯一标识逻辑分支路径上的每一次原子状态演进 |
| 分支起点（`branch:<id>`） | 新 `branchId`、父分支标识、继承截点 `baseCommitSeq` | 使刚分叉尚未产生新提交的空分支也能精确定位共享前缀 |
| 当前活动头（`session:head`） | `{ branchId, head }` | 标记会话当前唯一允许继续写入推进的活跃分支末端 |
| 静止安全点（`SafePoint`） | `safePointId`、对应 `commitSeq`、关联 `directiveId` 与对话注册表闭合摘要 | 暴露可安全作为分叉起点的全会话完整闭合边界 |
| 分叉回执（`rewind:<opId>`） | 幂等 `operationId`、目标 `safePointId`、原 `head` 与新 `branchId` | 保障网络重试按 `operationId` 幂等返回并留存操作轨迹 |

## 16.2 全会话多对话静止安全点判定规则

在支持多持久存续对话（`ConversationRegistry`）与异步工具调度的架构下，若在某个子对话仍有工具在途或收件箱尚有未投递消息的中间时刻切分分支，新分支恢复时将面临悬空的 `tool_call` 或半截协同状态。

因此，只有当某次提交完成后**整个 `Session` 满足全局闭合静止条件（Quiescent Boundary）**时，运行时才将该提交节点登记为合法安全点（`SafePoint`）：

1. **会话初始化完成节点**：根对话 `'main'` 已登记且处于初始 `Idle` 状态；
2. **轮次完整闭合静止节点**：某条外部 `Directive` 驱动的轮次正常完结，且在该提交边界上，`ConversationRegistry` 中的**全部对话**均处于闭合静止态（`lifecycle` 为 `'idle'` 或 `'closed'`），同时满足：
   - 没有任何对话存在未封口的工具批次、在途后台工具任务或未投递的 `deferredResults`；
   - 没有任何对话存在尚未汇入主历史的 `stagedBackfills` 或未消费的收件箱 `inbox` 消息。

处于模型流式生成中、异步工具运行中、挂起等待子对话中，或停留在 `Paused`（如等待人工审批）的中间提交节点均不登记为安全点。

## 16.3 空闲态原子 `rewind` 执行协议

`rewind` 遵循严格的**“先停稳、后分叉、零自动重跑”**契约：

1. **幂等与静止状态核验**：
   - 调用方传入 `{ operationId, safePointId, expectedHead?: { branchId, head } }`；
   - 若会话内已存在相同 `operationId` 且参数一致的成功记录，直接幂等返回原分叉结果；参数冲突则返回 `409 rewind-id-conflict`；
   - **忙时拒绝隐式强杀**：若当前会话存在任何活跃 `Turn`、在途工具或未决旁路采样（即 `whenIdle` 未满足），立即返回 `409 rewind-busy`。调用方若需中止当前工作并回退，须先显式发送 `cancel`、等待 `whenIdle()` 停稳后再执行 `rewind`；
   - 若传入了 `expectedHead` 且与当前 `session:head` 不一致，返回 `409 stale-branch` 防止并发误覆盖。
2. **单行原子切换**：校验通过后，在单次 JSONL 提交中写入新分支起点记录（`baseCommitSeq = safePoint.commitSeq`）、将 `session:head` 切换至 `{ branchId: newBranchId, head: safePoint.commitSeq }`、从该截点精确还原内存 `ConversationRegistry` 拓扑快照（包括截点时刻已存在的各 `persistent` 子对话及其当时的上下文与前台焦点状态；截点之后在旧分支才派生的子对话在新分支中自然不存在），并记录 `rewind` 回执。
3. **显式指令驱动新分支演进**：`rewind` 本身不自动发起任何模型采样；切换完成后，宿主向新分支提交新的 `session.directive({ control: 'followUp', ... })` 即可基于截点状态向新方向推进，原分支自此冻结为只读历史。

## 16.4 跨分支的 `CompactionView` 继承与快照隔离

在树状时间线下，每个对话的 `ContextManager` 投影严格沿**所选分支的祖先路径**独立计算：

1. **`CompactionView` 压缩视图的分支继承边界**：设分支 B 从节点 `A3` 分叉。对于任意对话 `cid`，只有当某份 `compaction-view:<cid>:<viewId>` **在 `A3` 或其祖先节点上已经完成提交**（即其生成提交点位于 `A1..A3` 路径上，且 `coveredThroughSeq` 完全落在 `A3` 之前）时，分支 B 才继承该压缩视图；在原分支 `A3` 之后的 `A4` 节点上才产生的压缩视图对分支 B 完全不可见，分支 B 直接使用 `A3` 截点当时的有效闭合单元序列。
2. **冻结请求快照隔离**：历史已提交的每个 `request:<requestRef>` 绑定其创建时的分支节点与当时的 `CompactionView` 引用；后续无论发生多少次分叉或新分支压缩，按旧 `requestRef` 查询响应或预算快照均逐字还原当时的真实输入视图。
3. **外部副作用边界声明**：`rewind` 仅回退会话内部的对话状态、注册表拓扑与上下文投影，不回滚截点后已对外部业务系统产生的物理副作用，且会话级总 `usage` 报表忠实统计包含冻结分支在内的全部历史实际 `attempt` 消耗。
