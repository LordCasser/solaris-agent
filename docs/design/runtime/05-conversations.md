# 5. 对话注册表、四动词生命周期与拓扑迁移

> **架构状态说明**：本章定义会话内的核心协调结构——**对话注册表（`ConversationRegistry`）**，涵盖 Schema v7 对话控制记录结构、**根对话存活不变量与四动词正交生命周期（`close` / `cancel` / `terminate` / `deleteSession`）**、`persistent` 跨轮待命复用机制、前台焦点动态切换、**直接开放子槽位（`maxOpenChildren`）**、多级委派深度控制（`maxDepth` / `remainingDepth`）、**父子监督树与委派等待彻底解耦**，以及 `reparent` 四项原子预检。

## 5.1 对话注册表（`ConversationRegistry`）与统一对话实体

在 Solaris Agent 中，单个 `Session` 内的所有对话实例统一登记在会话级的 **`ConversationRegistry`** 中。根对话（`session:meta.rootConversationId`，缺省 `'main'`）、模型通过 `conversation_spawn` 派生的子对话，以及宿主通过 `session.conversations.create()` 直接创建的专项对话，拥有 100% 同构的控制结构与执行引擎：

```mermaid
flowchart TB
    subgraph Workspace["Session 工作区 (rootConversationId = 'main', foregroundConversationId = 'c_sql')"]
      Main["conversation:'main' (depth=0, parent=null, 根对话不可终结)\nProfile: coordinator | Lifecycle: active (CompletionGate 等 delegation)"]
      ChildSql["conversation:'c_sql' (depth=1, parent='main') ★ 当前前台焦点\nProfile: sql-analyst | Lifecycle: active (Sampling)"]
      ChildLog["conversation:'c_log' (depth=1, parent='main')\nProfile: log-investigator | Lifecycle: idle (保留上下文待命 · 仍占 maxOpenChildren 槽位)"]
      GrandChild["conversation:'c_verify' (depth=2, parent='c_sql')\nProfile: schema-verifier | Lifecycle: active (Coalescing)"]
      PeerMonitor["conversation:'c_digest' (depth=0, parent=null)\nProfile: briefing-writer | Lifecycle: idle"]

      Main --> ChildSql
      Main --> ChildLog
      ChildSql --> GrandChild
    end
```

### 对话控制记录（`ConversationRecord`）精确结构（Schema v7）

每个对话在事件日志中以 `conversation:<conversationId>` 为唯一主键维护如下控制状态：

```ts
export interface ConversationRecord {
  readonly conversationId: string;        // 根对话默认 'main'（严禁业务硬编码，始终读 session:meta.rootConversationId）
  parentId: string | null;                // 父对话 ID；顶层对话（含 reparent 剥离后）为 null
  depth: number;                          // 委派拓扑层级：parentId === null 时为 0，否则为 parent.depth + 1
  remainingDepth: number;                 // 允许继续向下派生的单调余量（随出生锁定，reparent 永不扩张）
  readonly profileId: string;             // 绑定的 Profile 角色契约 ID
  readonly metadata?: Readonly<Record<string, JsonValue>>; // 宿主权威只读隔离属性（<= 16 KiB，禁止模型写入；四类回调只读透传）
  readonly createdBy:
    | { readonly kind: 'host' }
    | { readonly kind: 'delegation'; readonly callerId: string; readonly turnId: string; readonly callRef: string };
  readonly toolPool: ConversationToolPool; // 中性工具池边界（locked 或 dynamic；委派与 reparent 单调不扩张）
  retention: 'persistent' | 'ephemeral';  // 存续策略：默认 'persistent' 跨轮待命；'ephemeral' 完结自动终结（根对话禁止 ephemeral）
  activeBinding: ActiveBinding;           // 当前生效的 model / effort / maxOutputTokens / tools / loadedSkills / instructionPreset / settlePreset
  lifecycle: 'idle' | 'active' | 'paused' | 'closed'; // 对话宏观生命周期状态
  activeTurnId: string | null;            // 当前未闭合的活跃 Turn ID（idle 或 closed 时为 null）
  pauseReason?: 'quota_paused' | 'host_pause' | 'user_interrupt' | 'implementation-drift' | null;
  closedAt?: string | null;               // 进入终态 'closed' 的 ISO 时间戳
  messageCount: number;                   // 主历史消息条数（与 conv:<cid>:msg:<index> 同批原子递增）
  stagedEvents: readonly StagedRuntimeEventRecord[]; // 活跃/暂停期暂存的原生 role:"event" 记录（不变量：lifecycle === 'idle' => 空数组）
}
```

## 5.2 四动词正交生命周期与根存活不变量（Pre-1.0 API 冻结）

`v0.20.0` 在三语言彻底冻结四组正交生命周期动词，消除“关闭资源句柄”与“不可逆终结持久对话”的混淆风险：

| 动词 | 归属对象 | 可逆性 / 核心语义 | 持久化与槽位影响 |
|---|---|---|---|
| **`close()`** | **仅进程资源句柄**：`AgentServer`、`Session`、`SessionInspector`、`SkillLoader`、`VolumeLock` | **可逆释放**：释放本进程内存句柄、文件描述符、后台 watcher 与 OS 锁；`ConversationHandle` **严禁暴露 `close()`** | 持久日志与对话状态完整保留，可随时重新 `openSession` |
| **`cancel()`** | `ConversationHandle.cancel()` / `Session.directive('cancel', ...)` / 内置 `conversation_cancel` | **停止在途工作**：中止活跃轮并按选项控制 `cascadeChildren` / `reclaimQueuedInputs` / `cancelRunningTools`（不支持通过 `cancel` 终结对话，非法选项报 `400 invalid-input`） | `persistent` 对话回归 `'idle'` 仍可继续 `submit()`；`ephemeral` 按保留策略自动进入 `'closed'` |
| **`terminate()`** | `conversations.terminate(id)`、`conv.terminate()`、内置 `conversation_terminate` | **当前分支不可逆终结**：幂等收敛终结非根子树（穿透已关闭中间节点）进入 `lifecycle: 'closed'`，对根对话以 **`409 cannot-close-root`** 拒绝；大子树（`> 512 KiB`）经持久 `subtree-close:<targetId>` 意图屏障可恢复分批落盘 | 已提交历史与产物仍可读（`conversation_ask` 只读可用）；后续写操作报 `409 conversation-closed` / `409 target-closed`；立即释放父级 `maxOpenChildren` 槽位；可通过 `rewind()` 回到终结前安全点开启新分支 |
| **`deleteSession()`** | `AgentServer.deleteSession(id)` | **物理删除**：要求全会话静止（`pointReady === true`）并从磁盘彻底移除会话数据 | 持久数据不可恢复删除 |

**根对话存活不变量**：`createSession` 持久化 `session:meta.rootConversationId`（缺省 `'main'`）并拒绝 `retention: 'ephemeral'` 的根 Profile（`400 invalid-input`, `{ field: 'profile', reason: 'root-must-be-persistent' }`）；`ephemeral` 自动关闭分支具有 `cid !== rootConversationId` 纵深守卫；任意非根对话终结（含 `ephemeral` 自动收敛）若影响 `foregroundConversationId`，必须在同一原子批次将其重置为 `rootConversationId`。

```mermaid
stateDiagram-v2
    [*] --> idle: createSession / conversations.create / conversation_spawn(无 prompt)
    [*] --> active: conversation_spawn(带 prompt) 单批原子启动首轮与 delegation:<callRef>
    idle --> active: submit / 含消息 followUp / conversation_delegate / wake='always' 的 send 或 postToInbox
    active --> paused: 空 interrupt([]) / quota_paused / host_pause / implementation-drift
    paused --> active: resume(id?) / resumeAll() / steer / 带行为 interrupt（configure() 保持 paused 不唤醒）
    active --> idle: Turn 满足 CompletionPolicy & CompletionGate 完结 (retention == 'persistent') + 物化 stagedEvents
    active --> closed: Turn 完结且 retention == 'ephemeral' (非根对话)
    idle --> closed: 宿主 conversations.terminate() / conv.terminate() / 模型 conversation_terminate / 祖先子树终结
    active --> closed: 宿主 conversations.terminate() / conv.terminate() / 模型 conversation_terminate / 祖先子树终结
    paused --> closed: 宿主 conversations.terminate() / conv.terminate() / 模型 conversation_terminate / 祖先子树终结
```

- **持久存续模式（`retention: 'persistent'`，默认）**：对话完成当前 `Turn` 后清空 `activeTurnId`、同批物化全部 `stagedEvents` 并平滑退回 `'idle'`，完整保留消息历史、`CompactionView` 与远端 Prefix KV Cache。后续可随时经 `submit`、`conversation_delegate`（开启独立专属 Turn）、`conversation_send`、`postToInbox` 或只读 `conversation_ask` 继续复用。
- **单轮临时模式（`retention: 'ephemeral'`，仅限非根）**：首轮交付、失败或被取消后自动进入 `'closed'`、以紧凑墓碑取消排队指令与信箱、结算关联 `delegation:*`、清空 `stagedEvents`、清理含 `detached` 在内的后台任务，并立即释放父级 `maxOpenChildren` 槽位。

## 5.3 前台焦点动态切换与非唤醒配置原语（`configure()`）

`Session` 持久维护当前前台焦点标识 `foregroundConversationId`（初始指向 `rootConversationId`）：

- **焦点默认路由**：`session.directive`、`session.messages`、`session.resume()`（无参）、`session.listTools()` 或前台跟随 `watch` 省略 `conversationId` 时，严格指向 `foregroundConversationId`。后台专家处于 `paused` 而前台处于 `idle` 时，无参 `session.resume()` 仅检视前台并报 `409 not-paused`（整会话恢复显式调用 `session.resumeAll()`）。
- **无缝焦点切换（`setForeground(conversationId)`）**：目标不存在、已 `'closed'` 或正处于 `closingConversations` 内存关闭屏障中时拒绝并零写入。
- **专用非唤醒配置原语（`conversations.configure(id, patch)` / `conv.configure(patch)`）**：统一返回结构化回执 **`{ conversation, applied: "immediate" | "queued", model, effort?, maxOutputTokens? }`**（生效/投影 `effort` 为空时省略 `effort` 键；`maxOutputTokens` 清除且无 Profile 上限时省略该键）：
  - `idle`：无排队项时原地更新并落安全点（`applied: "immediate"`，零幽灵轮）；有排队项时严格按**持久化 FIFO 顺序**校验（全纯配置时单批 FIFO 折叠保持 `idle`，含消息 `followUp` 或排队 `delegation` 时 FIFO 追尾入队返回 `applied: "queued"`）；
  - `paused`：原位静默更新 `activeBinding` 并严格保持 `'paused'` 不唤醒（`applied: "immediate"`）；
  - `active`：按 `activeBinding → queued interrupt → queued steer` 投影并经 `pinnedCoreSurface` + `liveSurface` 双校验后，排队非中断纯配置 `steer`（不打断在途工具批等待，返回 `applied: "queued"`）。

## 5.4 直接子对话开放名额（`maxOpenChildren`）与层级深度控制（`maxDepth`）

### 5.4.1 `maxOpenChildren`：开放直接子对话与派生预留的名额上限

`v0.20.0` 将配置键与错误码统一冻结为 **`Profile.delegation.maxOpenChildren`**（Rust `max_open_children`；Python 兼容 `"maxOpenChildren"`/`"max_open_children"`，混传报 `400 invalid-profile`）与 **`409 max-open-children`**（三语言全路径 `create`/`spawn`/`reparent` 统一附纯结构化 `details: { parentId, limit }`）：

$$\text{openChildSlots}(P) = \bigl|\{\, C \in \text{children}(P) \;\big|\; C.\text{lifecycle} \ne \text{'closed'}\,\}\bigr| + \text{pendingSpawnCount}(P)$$

- **精确语义**：名额覆盖父对话当前全部未关闭的直接子对话（**`idle | active | paused`**）以及正在锁外执行 `resolveSpawn` 的派生预留（`pendingSpawn`），**与是否存在活跃委派等待完全独立**。长驻专家回到 `'idle'` 后**继续占位**以防止无界堆积孤儿常驻对话；通过 `ephemeral` 自动收敛或显式 `terminate()` / `conversation_terminate` 进入 `'closed'` 后**在同一原子批次立即释放名额**。
- **v7 卷兼容细节**：内部 `implementationHash` v7 规范描述符保持兼容编码，使既有 `v0.19.0` v7 卷无缝打开零 `409`。

### 5.4.2 `maxDepth` 与 `remainingDepth`：静态天花板加派生期动态收紧

1. 父对话 $P$ 派生子对话 $C$ 时，$C.\text{depth} = P.\text{depth} + 1$，校验 $P.\text{remainingDepth} > 0$ 且不越过全局 `maxDepth`（越界统一报 `409 max-depth-exceeded`）。
2. `conversation_spawn` 与 `conversations.create` 支持可选 `remainingDepth?: number` 单调收紧子对话可继续向下派生的层数。
3. 当 $C.\text{remainingDepth} = 0$ 且从未派生过子对话时，`conversation_spawn`、`conversation_configure`、`conversation_cancel` 与 `conversation_terminate` 均不挂载，同时按 `canComm` 保留 `conversation_observe`、`conversation_ask`、`conversation_delegate` 与 `conversation_send`；若已有后代后经 `reparent` 降深度，则按单调粘性保留既有后代的管理工具且不缩减 `tools[]` 以保 Prefix KV Cache。

## 5.5 父子拓扑动态迁移：`reparent(conversationId, newParentId)`

在会话单写串行锁内，`reparent(C, P_new)` 必须同时通过以下**四项原子预检**方可落盘，任一失败零副作用拒绝：

| 原子预检项 | 精确判定条件 | 错误码与解耦不变量 |
|---|---|---|
| **1. 非根存活与全子树关闭屏障** | $C$ 非根对话；$C$、**被移动整棵子树 `Subtree(C)` 内全部节点**以及 $P_{\text{new}}$ 均未 `'closed'` 且均不处于 `closingConversations` 内存关闭屏障中 | 目标、$P_{\text{new}}$ 或移动子树任一节点处于关闭屏障报 `409 conversation-closed`；根对话或已 `'closed'` 报 **`409 invalid-reparent`** |
| **2. 有根树无环性** | $P_{\text{new}} \ne C$ 且 $P_{\text{new}} \notin \text{Subtree}(C)$ | 防止成环（统一报 **`409 reparent-cycle`**）；**不再检查隐式 `parent -> activeChild` 等待边**（因监督树与委派等待已解耦） |
| **3. 子树层级深度守恒** | 设新基准深度 $d_0 = (P_{\text{new}} == \text{null} ? 0 : P_{\text{new}}.\text{depth} + 1)$，目标子树最大相对高度叠加至 $P_{\text{new}}$ 后不越过 `maxDepth` 且不突破原出生 `remainingDepth` | 统一报 **`409 max-depth-exceeded`** |
| **4. 新父开放槽位与边界守恒** | 若 $P_{\text{new}} \ne \text{null}$ 且 $C$ 未关闭，校验 $\text{openChildSlots}(P_{\text{new}}) < P_{\text{new}}.\text{maxOpenChildren}$；同时 $\forall X \in \text{Subtree}(C)$ 保持各自 `toolPool` 与 `remainingDepth` 永不扩张 | 满额三语言统一报 **`409 max-open-children { parentId, limit }`**；**在途正式委派 `delegation:<callRef>` 保持原 `(delegatorConversationId, delegatorTurnId)` 不可变归属**，结案结果仍回传原发起轮次而非转交新父节点 |

## 5.6 监督树管理权与委派等待的彻底解耦

| 关注面 | 归属机制与精确规则 | 关键边界与错误码 |
|---|---|---|
| **宿主层操作** | 宿主可直接 `create` / `configure` / `terminate` / `reparent` / `setForeground` / `postToInbox` / `directive` / `resume(id?)` / `resumeAll()` | `cancel` 仅停工不终结 `persistent`；`terminate` 拒根对话（`409 cannot-close-root`），非根原子终结整棵后代子树（大子树经 `subtree-close:<targetId>` 分块落盘） |
| **模型树管理（`conversation_cancel` / `conversation_terminate` / `conversation_configure`）** | **严格后代约束（单写锁内原子核验）**：仅允许严格祖先对 `Subtree(caller)` 发起（违者 `403 not-descendant`）；`cancel` / `terminate` 穿透已关闭中间节点；`configure` 需额外开启 `Profile.delegation.allowConfigure === true` | `conversation_cancel` 仅停工；`conversation_terminate` 幂等终结后代子树并释放 `maxOpenChildren` 槽位；`conversation_configure` 复用 `conversations.configure()` 语义（已关闭报 `409 target-closed`） |
| **模型跨对话协作（`observe` / `ask` / `delegate` / `send`）** | 同会话可达且禁止自指（`400 self-target-forbidden`）；`conversation_delegate` 拒绝已关闭（`409 target-closed`）与已暂停目标（`409 target-paused`） | **监督树与完成门彻底解耦**：父对话 Turn 在 `CompletionGate` Step ② **仅等待本轮正式发出的未结案 `delegation:<callRef>`**，不再被宿主独立唤醒的活跃直接子对话或历史已结委派后续新轮阻塞（详见 [第 12 章](12-agent-communication.md)） |
| **祖先终结级联保护** | 当非根父对话被 `terminate()` / `conversation_terminate` 终结时，整棵后代子树（穿透已关闭中间节点）收敛终结，并按 OTP `DOWN` 结案指向被终结子树的未结案 `delegation:*` | 若需保留某子对话独立存续，可在终结父对话前执行 `reparent(childId, null)` 剥离归属 |
