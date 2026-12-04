# 5. 对话注册表、存续生命周期与拓扑迁移

> **架构状态说明**：本章定义会话内的核心协调结构——**对话注册表（`ConversationRegistry`）**，涵盖对话控制记录结构、`persistent` 跨轮待命复用机制、前台焦点动态切换、即时并发活跃子槽位（`maxActiveChildren`）、多级委派深度控制（`maxDepth`）、父子归属动态迁移（`reparent`）的四重合理性预检，以及基于拓扑关系的对话间可见性与控制边界。

## 5.1 对话注册表（`ConversationRegistry`）与统一对话实体

在 Solaris Agent 中，单个 `Session` 内的所有对话实例统一登记在会话级的 **`ConversationRegistry`** 中（在职责定位上可类比操作系统的执行体登记表，围绕上下文连续性与多智能体树状协同设计）。系统不再区分“主通道对话”、“阶段临时调查对话”或“一次性委派子对话”——无论是会话默认初始化的 `'main'` 对话、模型通过 `conversation_spawn` 派生的子对话，还是宿主通过 `createConversation` 直接拉起的专项对话，均拥有完全相同的控制结构与能力模型：

```mermaid
flowchart TB
    subgraph Workspace["Session 工作区 (foregroundConversationId = 'c_sql')"]
      Main["conversation:'main' (depth=0, parent=null)\nProfile: coordinator | Lifecycle: active (SuspendedWait)"]
      ChildSql["conversation:'c_sql' (depth=1, parent='main') ★ 当前前台焦点\nProfile: sql-analyst | Lifecycle: active (Sampling)"]
      ChildLog["conversation:'c_log' (depth=1, parent='main')\nProfile: log-investigator | Lifecycle: idle (跨轮保留上下文待命)"]
      GrandChild["conversation:'c_verify' (depth=2, parent='c_sql')\nProfile: schema-verifier | Lifecycle: active (Coalescing)"]
      PeerMonitor["conversation:'c_digest' (depth=0, parent=null)\nProfile: briefing-writer | Lifecycle: idle"]

      Main --> ChildSql
      Main --> ChildLog
      ChildSql --> GrandChild
    end
```

### 对话控制记录（`ConversationRecord`）精确结构

每个对话在事件日志中以 `conversation:<conversationId>` 为唯一主键维护如下控制状态：

```ts
export interface ConversationRecord {
  readonly conversationId: string;        // 默认主对话为 'main'，支持稳定业务键或 UUID
  parentId: string | null;                // 父对话 ID；顶层根对话（含 reparent 剥离后）为 null
  depth: number;                          // 委派拓扑层级：parentId === null 时为 0，否则为 parent.depth + 1
  readonly profileId: string;             // 绑定的 Profile 角色契约 ID
  readonly metadata?: Readonly<Record<string, JsonValue>>; // 宿主权威只读隔离属性（<= 16 KiB，禁止模型工具写入；conversation_spawn 可经宿主 resolveSpawn 动态分配独立值或默认继承父对话值，并在工具/审批/校验/结算四类回调一致只读透传）
  readonly createdBy:
    | { readonly kind: 'host' }
    | { readonly kind: 'delegation'; readonly callerId: string; readonly turnId: string; readonly callRef: string };
  readonly toolPool: ConversationToolPool; // 中性工具池边界（locked 或 dynamic；单调不扩张）
  readonly maxDepthCeiling: number;       // 创建或派生时锁定的最大允许子树层级深度
  retention: 'persistent' | 'ephemeral';  // 存续策略：默认 'persistent' 跨轮待命；'ephemeral' 首轮完结自动归档
  activeBinding: ActiveBinding;           // 当前生效的 model / effort / maxOutputTokens / tools / loadedSkills / instructionPreset / settlePreset
  lifecycle: 'idle' | 'active' | 'paused' | 'closed'; // 对话宏观生命周期状态
  activeTurnId: string | null;            // 当前未闭合的活跃 Turn ID（idle 或 closed 时为 null）
}
```

## 5.2 对话存续策略与跨轮上下文复用（`persistent` vs `ephemeral`）

早期架构将“单轮推理结项”与“子对话终结销毁”强绑定：子对话一旦提交结论便永久终止，主对话在后续轮次若想围绕该子对话已查明的线索继续深挖，只能新建子对话重读全部背景材料。

最终架构将**轮次完成（Turn Completion）**与**对话归档（Conversation Closure）**彻底分离，由 `retention` 存续策略控制：

```mermaid
stateDiagram-v2
    [*] --> idle: 宿主 conversations.create 创建待命对话
    [*] --> active: conversation_spawn 派生并立即启动首轮 Turn
    idle --> active: 收到含消息 followUp / conversation_send 自动唤醒
    active --> paused: 空 interrupt([]) / 成本水位挂起 / 结算门控 pause
    paused --> active: 收到 steer / 带行为 interrupt / resume（configure() 保持 paused 不唤醒）
    active --> idle: Turn 满足 CompletionPolicy 完结 (retention == 'persistent')
    active --> closed: Turn 完结且 retention == 'ephemeral'
    idle --> closed: 宿主 conversations.close() / 模型 conversation_close / 父级子树关闭
    active --> closed: 宿主 conversations.close() / 模型 conversation_close / 父级子树关闭
    paused --> closed: 宿主 conversations.close() / 模型 conversation_close / 父级子树关闭
```

1. **持久存续模式（`retention: 'persistent'`，默认）**：对话完成当前 `Turn` 后清空 `activeTurnId` 并平滑退回 **`idle` 待命态**，完整保留已积累的消息历史、`ContextManager` 压缩视图与远端模型的 Prefix KV Cache。在后续任意轮次中，父对话、同树对话或宿主均可通过 `conversation_send` 或 `followUp` 再次唤醒该对话启动第 $2, 3, \dots, k$ 轮 `Turn`，也可随时对其调用 `conversation_ask` 执行零唤醒成本的快照追问。
2. **单轮临时模式（`retention: 'ephemeral'`）**：对于明确只需单次用完即弃的辅助任务，派生时可指定 `retention: 'ephemeral'`，首轮 `Turn` 交付产出后自动转入 `closed` 归档终态。

## 5.3 前台焦点动态切换与任意对话直达操控

`Session` 持久维护当前前台焦点标识 `foregroundConversationId`（初始指向 `'main'`）：

- **焦点默认路由**：宿主调用 `session.directive`、`session.messages` 或订阅 `followForeground: true` 的观察流时，若省略 `conversationId`，运行时自动指向当前 `foregroundConversationId`。
- **无缝焦点切换（`setForeground(conversationId)`）**：宿主可在任意时刻将前台焦点从 `'main'` 切换至某个专项子对话（如 `c_sql`），无需中止 `'main'` 正在进行的后台等待或工具任务。切换后外部用户可直接与 `c_sql` 开展多轮交互排障，完毕后再切回 `'main'`。
- **任意指定对话直控**：无论焦点位于何处，宿主接口始终支持显式指定任意 `conversationId` 直接发送 `followUp`、`steer`、`interrupt`、`cancel`，调用 `sideband` 或调整拓扑关系。

## 5.4 即时并发活跃槽位（`maxActiveChildren`）与层级深度控制（`maxDepth`）

### 5.4.1 `maxActiveChildren`：即时活跃槽位而非历史累计计数

旧实现将 `maxChildren` 按历史累计创建总数扣减，导致长期运行的协调对话在完成若干轮子调查后耗尽历史名额而无法再派生新子对话。在新架构下，槽位配额严格定义为**即时并发活跃占用数**：

$$\text{liveChildCount}(P) = \bigl|\{\, C \in \text{children}(P) \;\big|\; C.\text{lifecycle} \ne \text{'closed'}\,\}\bigr|$$

- **准入检查**：父对话 $P$ 通过 `conversation_spawn` 创建子对话前，核验 $\text{liveChildCount}(P) < P.\text{profile.delegation.maxActiveChildren}$；槽位已满时同步返回 `409 max-active-children` 工具回执，引导协调模型先等待一次性子对话自动收敛或通过 `conversation_close` 关闭不再需要的持久子对话后再继续扇出。
- **槽位即时回收**：子对话一旦通过 `ephemeral` 自动收敛或显式关闭（`conversations.close()` / `conversation_close`）进入 `closed`，在同一日志提交批次立即释放占用的父级并发槽位。

### 5.4.2 `maxDepth` 与 `remainingDepth`：静态天花板加派生期动态收紧

委派递归深度同时支持 `Profile` 级全局上限与单次派生调用的精细收紧：

1. 父对话 $P$ 派生子对话 $C$ 时，$C.\text{depth} = P.\text{depth} + 1$，必须满足 $C.\text{depth} \le P.\text{maxDepthCeiling}$。
2. `conversation_spawn` 与 `createConversation` 支持可选参数 `remainingDepth?: number`（限定新对话允许继续向下派生的最大层数，传入 `0` 即限定该子对话作为叶子节点不可再向下派生）：
   $$C.\text{maxDepthCeiling} = \min\bigl(P.\text{maxDepthCeiling},\; C.\text{profile.delegation?.maxDepth} ?? C.\text{depth},\; C.\text{depth} + \text{remainingDepth}\bigr)$$
3. 当对话满足 $C.\text{depth} \ge C.\text{maxDepthCeiling}$ 时，运行时在装配工具面时自动隐藏 `conversation_spawn`，同时保留 `conversation_observe`、`conversation_ask` 与 `conversation_send` 供同树协作。

## 5.5 父子拓扑动态迁移：`reparent(conversationId, newParentId)`

当业务需要将某个临时委派的子对话提升为独立长期存活的顶层对话（`newParentId = null`），或移交给另一个协调对话接管监督时，调用 `session.reparent(conversationId, newParentId)`。

在会话串行提交队列中，`reparent(C, P_new)` 必须同时通过以下**四重结构合理性预检**方可落盘，任一条件不满足则零副作用拒绝：

| 合理性预检项 | 精确判定条件 | 防范的结构异常与提交联动动作 |
|---|---|---|
| **1. 拓扑树无环性（Tree Acyclicity）** | $P_{\text{new}} \ne C$ 且 $P_{\text{new}} \notin \text{Subtree}(C)$，同时 $C$ 与 $P_{\text{new}}$ 均未处于 `closed` 终态 | 防止子树挂载到自身后代下形成孤立环路（违者返回 `400 reparent-cycle`） |
| **2. 依赖等待图无环与旧父唤醒（WaitGraph Acyclicity）** | 活跃父子间存在隐式收尾等待边 $P_{\text{new}} \to C$；预演将 $(P_{\text{old}} \to C)$ 替换为 $(P_{\text{new}} \to C)$ 后执行 `DependencyWaitGraph.wouldCycle()` 必须为 `false`，且若 $C$ 非 `idle` 则 $P_{\text{new}}$ 活跃子槽位未满 | 防止例如“$C$ 正通过 `observe(wait=true)` 等待 $P_{\text{new}}$，而宿主将 $C$ 挂为 $P_{\text{new}}$ 的子对话”造成双向互锁（违者返回 `409 wait-deadlock`）。**提交成功后立即通知 `P_old`**，若旧父对话正停在 `CompletionGate` 或 `SuspendedWait` 等待 $C$，立即解除阻塞 |
| **3. 子树层级深度守恒（Subtree Depth Bound）** | 设新基准层级 $d_0 = (P_{\text{new}} == \text{null} ? 0 : P_{\text{new}}.\text{depth} + 1)$，层差 $\Delta = d_0 - C.\text{depth}$；对 $\forall X \in \text{Subtree}(C)$，重算后层级 $X.\text{depth}' = X.\text{depth} + \Delta$ 不得超过目标树根允许的最大深度上限 | 防止将深层子树挂载至高层级节点下突破委派深度约束（违者返回 `400 max-depth-exceeded`） |
| **4. 角色工具边界独立守恒（Tool Scope Isolation）** | $\forall X \in \text{Subtree}(C)$，其 `toolPool`（含 `locked` 锁止态与 `allowedTools`/`allowedGroups` 上限）及 `activeBinding.tools` 保持各自原边界永不扩张 | 确保改变父子监督归属不会错乱或隐式放大被迁移对话自身的工具集合 |

## 5.6 对话间可见性、控制合理性与级联收尾规则

各对话间的可见性与操作合理性直接由实时拓扑关系推导，同时允许宿主传入可选的拓扑策略函数 `topologyPolicy.canInteract(caller, target, operation)` 按业务需要收紧：

| 操作入口 | 对话间合理性约束 | 轮次完结与取消/关闭级联规则 |
|---|---|---|
| **宿主层 SDK 操作** | 宿主可直接查询、切换焦点、迁移拓扑、通过 `conversations.configure()` 静默调整绑定、通过 `conversations.close()` 幂等收敛关闭非根子树或向任意存活 `conversationId` 发送 `Directive` | 宿主对指定 `cid` 执行 `cancel` 时级联清理 `Subtree(cid)` 内的活跃工作（不关闭 `persistent` 对话）；调用 `conversations.close(cid)` 时拒绝根对话（`409 cannot-close-root`），对非根目标原子收敛并永久关闭整棵后代子树 |
| **模型调用 `conversation_cancel` / `conversation_close` / `conversation_configure`** | **严格后代约束（单写锁内原子核验）**：仅允许祖先对话对自身后代子树 `Subtree(caller)` 发起，严禁操作自身、祖先或兄弟（违者返回 `403 not-descendant`）；其中 `conversation_configure` 仅当 `Profile.delegation.allowConfigure === true`（默认 `false`）时按单调粘性挂载 | `conversation_cancel` 仅取消后代活跃轮次（不关闭 `persistent` 对话，仅 `ephemeral` 按策略自动关闭）；`conversation_close` 幂等收敛关闭后代子树释放并发槽位；`conversation_configure` 复用 `conversations.configure()` 语义（对已关闭目标返 `409 target-closed`） |
| **模型协同调用（`ask` / `send` / `observe`）** | **同连通拓扑树可见且非自指**（默认允许同一根树内的父、子、兄弟对话互调；两个无血缘关系的独立顶层树默认隔离，除非宿主策略显式放行） | 父对话当前 `Turn` 在 `CompletionGate` 完结前，其名下处于 `active` 态的直接子对话须已收敛回 `idle` 或 `closed`（**已处于 `idle` 待命态的子对话不阻塞父对话完结本轮**） |
| **父对话归档级联保护** | 当父对话通过 `conversations.close()` 或 `conversation_close` 被关闭（`closed`）时，其整棵后代子树（穿透已关闭中间节点）一并收敛关闭；若需保留某子对话独立存续，可在关闭父对话前执行 `reparent(childId, null)` 剥离归属 | 确保会话内不遗留失去拓扑监管的悬空在途任务 |
