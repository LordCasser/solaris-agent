# 2. 会话服务接口（SDK API）与参考 HTTP 契约

> **职责边界说明**：Solaris Agent 核心包只导出进程内原生编程接口；HTTP 路由、SSE 流编码、消息队列/IM 通知对接以及业务身份认证均由宿主应用负责（参考映射见 [参考交付层](../delivery-reference.md)）。本章定义最终架构下 TypeScript、Rust、Python 三语言对齐的公开接口契约。

## 2.1 原生 SDK 接口体系

三语言 SDK 遵循各自语言的命名与异步惯例（TypeScript `camelCase` Promise/AsyncIterable、Python `snake_case` `async def`、Rust `snake_case` `Future`/`Stream`），公开能力按职责划分为六组：

### 2.1.1 会话工作区生命周期（Session Workspace API）

| 接口方法 | 核心语义与边界约束 |
|---|---|
| `createSession(options)` | 按指定 UUID 初始化 `Session` 工作区（绑定默认根 `profileId`、可选业务 `metadata`、可选预置任务黑板 `initialTasks`、可选 `onInteraction` 监听器与 `implementationHash`），在 `ConversationRegistry` 中初始化处于 `Idle` 状态的 `'main'` 对话并将 `foregroundConversationId` 指向 `'main'`；同一 UUID 重复调用幂等返回原会话视图 |
| `openSession(sessionId)` | 打开已存在的 `Session` 句柄（只读加载持久状态，目录不存在则返回 `session-not-found`，不隐式新建空会话，也不自动触发 `recover`） |
| `forkSession(sourceSessionId, options?)` | 从静止源会话当前头（有活跃或暂停工作时未指定 `pointId` 返 `409 session-busy`）或任意历史 `pointId` 安全点提取可见分支路径切片，连续重排为单一未冻结分支并重写全新 `session:meta.sessionId`（及可选覆盖 `metadata`），仅硬链接/复制被引用的 `<sha256>` 不可变附件后返回新 `Session` 句柄 |
| `listSessions(query)` | 按 `limit`/`cursor` 分页列举数据卷下的会话摘要 |
| `recover(sessionId)` | 显式执行进程重启后的两阶段恢复：第一阶段确定性收尾已取消、已超时轮次、已过期的待决 HITL 交互单及非幂等中断调用；第二阶段核对 `implementationHash` 兼容性后恢复未完结对话（见 [第 4.5 节](../runtime/04-storage.md#45-两阶段显式恢复过程recover)） |
| `whenIdle(sessionId, options?)` | 零轮询等待整个会话（或指定 `conversationId` 子树）内所有活跃 `Turn`、在途异步工具与在飞 `SidebandRun` 全部归于静止（`Idle` / `Paused` / `Closed`） |
| `rebind(sessionId, params)` | 在全会话静止边界校验 `{ expectedHead, implementationHash }` 并追加新实现指纹绑定，仅作用于后续新启动的 `Turn` |
| `deleteSession(sessionId)` | 原子重命名并清理**完全静止**的会话；存在在途工作时以 `409 session-busy` 拒绝 |
| `close()` | 关闭当前进程内的 `Session` 句柄或整个 `Server`（中止本地流并保留持久状态；`server.close()` 排空受控写入后释放数据卷独占锁） |

### 2.1.2 对话注册表与拓扑控制（Conversation Registry API）

SDK 将会话内多对话的创建、枚举、前台焦点切换与父子关系迁移直接作为一等公民能力向宿主开放（完整规则见 [第 5 章](../runtime/05-conversations.md)）：

| 接口方法 | 核心语义与拓扑合理性预检 |
|---|---|
| `createConversation(params)` | 由宿主在会话内显式创建新 `Conversation`（指定可选稳定 `conversationId`、`profileId`、`parentId: string \| null`、`retention: 'persistent' \| 'ephemeral'`、可选 `allowAskUser` 覆盖与初始工具子集），经层级深度与并发槽位校验后单行落盘，初始处于 `Idle` |
| `listConversations(filter?)` | 返回会话内全部对话的注册快照（含 `conversationId`、`parentId`、`depth`、`profileId`、`retention`、当前状态 `Idle`/`Active`/`Paused`/`Closed`、活跃子槽位计数、待决 HITL 交互数及是否为当前前台） |
| `getConversation(conversationId)` | 获取指定 `Conversation` 操作句柄，供直接调用对话级 `directive`、`sideband`、`compact` 或状态读取 |
| `setForeground(conversationId)` | 动态切换会话的前台焦点标识 `foregroundConversationId`（目标对话须存在且未处于 `Closed` 终态）；单行提交 `session:foreground` 并向观察流发出 `foreground_changed` 通知 |
| `reparent(conversationId, newParentId)` | 原子迁移目标对话的父对话归属（传入另一有效对话 ID，或传 `null` 提升为独立顶层对话）；强制执行拓扑无环、`DependencyWaitGraph` 无死锁环与旧父唤醒、子树深度守恒、`birthTools` 隔离四项合理性预检 |

### 2.1.3 统一控制与正交配置事务（Directive API）

向当前前台对话或任意指定 `conversationId` 投递业务输入、热更新运行配置、抢占生成流或取消子树，统一通过幂等接口 `session.directive(input)` 完成：

```ts
export interface DirectiveInput {
  readonly requestId: string;
  readonly control: 'followUp' | 'steer' | 'interrupt' | 'cancel';
  /** 省略时自动路由至当前会话 foregroundConversationId；支持显式指定注册表内任意 conversationId */
  readonly conversationId?: string;
  readonly branchId?: string;
  readonly queue?: 'discard' | 'preserve';
  readonly closeConversation?: boolean;
  readonly metadata?: Record<string, JsonValue>;
  /** 无序正交行为集（message / model / effort / maxOutputTokens / instructions / settlePolicy / tools / allowAskUser / skills / timeout / sessionQuota） */
  readonly behaviors?: readonly BehaviorItem[];
}
```

- **幂等与三段式正交预检**：已存在的 `requestId` 直接幂等返回原 `DirectiveView`；新 `requestId` 执行无序属性槽归约与中断前联合合理性预检，失败保持零副作用（详见 [第 19.4 节](../runtime/19-async-react-and-directive-state-machine.md#194-控制与事务平面四边界-control--无序正交-behaviorset)）。
- **跨轮唤醒任意待命对话**：`followUp` 可投递给任何处于 `Idle` 状态的 `persistent` 对话以开启其新一轮 `Turn`。

### 2.1.4 统一 HITL 交互通道接口（`session.interactions` API）

宿主通过与具体传输协议解耦的 `session.interactions`（以及 `ServerOptions.onInteraction` 全局推送钩子）消费并回填任意对话产生的 `ask_user` 提问与 `tool_approval` 工具权限审批单（完整协议与默认超时回退见 [第 20 章](../runtime/20-human-interaction-channel.md)）：

| 接口方法 | 核心语义与防丢单、防阻塞保证 |
|---|---|
| `interactions.listPending(filter?)` | **非破坏性待回复列表读取**：按可选 `conversationId` 或 `kind`（`'ask_user' \| 'tool_approval'`）查询当前所有 `status === 'pending'` 的待回复记录；**读取不消费、不销毁消息**，只要未成功回复且未超时，网络重试或重启后可无限次重拉 |
| `interactions.get(interactionId)` | 按唯一 ID 查询任意待回复或已结项交互单的当前状态与结算回执 |
| `interactions.subscribe(options?)` | 实时事件流订阅（默认 `replayPending: true` 建流首帧重放全部当前未决待回复单，断线重连零遗漏；通知发出本身不改变 `pending` 状态） |
| `interactions.resolve(interactionId, payload)` | **唯一幂等回复确认入口**：提交用户的回答或审批结果并单行落盘为 `resolved`（落盘后才移出待回复集合并唤醒对应挂起工具；相同载荷重试幂等返回成功，已超时或已取消单返回 `409 interaction-already-closed`） |

### 2.1.5 对话级旁路采样与显式压缩（Sideband & Compaction API）

| 接口方法 | 核心语义与隔离保证 |
|---|---|
| `conversation.sideband(options)` | 在目标 `Conversation` 最新闭合上下文单元边界无锁捕获快照，保留原对话锁定的工具列表并设 `tool_choice: 'none'` 发起隔离采样，完成可选 `outputSchema` 校验后在串行锁下执行可选 `onComplete(output, commit)`（详见 [第 10 章](../runtime/10-convenience.md)） |
| `conversation.compact(options?)` | 显式触发目标对话的选择性区间压缩（底层复用 `conversation.sideband` 内置压缩配方），支持 `mode: 'async' \| 'blocking'` 及单次压缩提示词覆盖 |
| `contextBudget(requestRef)` | 只读查询指定冻结请求 `requestRef` 的窗口预算快照 |

### 2.1.6 时间线、状态查询与实时观察流（Timeline & Watch API）

| 接口方法 | 核心语义与只读边界 |
|---|---|
| `findDirective` / `listDirectives` | 只读查询单条或分页 `DirectiveView`（含投递状态、关联 `(conversationId, turnId)`、结构化或文本终态 `output` 及错误码） |
| `messages(query)` | 按 `conversationId`（缺省当前前台对话）与 `branchId` 读取公开对话消息列表 |
| `safePoints` / `rewind` | 列举全会话所有对话均处于闭合静止边界的 `SafePoint`，并在静止态按 `operationId` 幂等执行原子分叉切换（详见 [第 16 章](../runtime/16-timeline-branches.md)） |
| `activity` / `taskBoard` / `response` / `toolFacts` / `readArtifact` / `usage` | 只读读取实时对话活动（含待决 `pendingInteractions`、`activeHeadline` 与可选 `taskBoard` 计数摘要）、对话任务黑板完整快照、已提交模型完整响应、已闭合工具事实、大体积证据分片及多维度五项 Token 统计 |
| `watch(scope)` | 订阅实时事件流，支持按单条 `directive`、指定 `conversationId`、前台自动跟随（`followForeground: true`）或全会话全局范围订阅 |

## 2.2 参考 HTTP/SSE 资源路由总表

当宿主选择以 HTTP/SSE 作为接入层时（亦可对接自有 MQ 或 IM 回调网关），参考路由映射如下：

| 方法与路径 | 对应的原生 SDK 语义 |
|---|---|
| `GET /profiles` / `GET /sessions` | 列举已登记 `Profile` 目录或分页列举会话摘要 |
| `PUT /sessions/:sessionId` / `GET` / `DELETE` | 创建会话工作区、读取会话视图、删除完全静止的会话 |
| `POST /sessions/:sessionId/recover` / `POST .../rebind` | 显式执行两阶段恢复，或在静止边界更新 `implementationHash` |
| `GET /sessions/:sessionId/conversations` / `POST` | 列举对话注册表拓扑，或由宿主显式创建新对话 |
| `POST /sessions/:sessionId/foreground` | 动态切换前台焦点对话 |
| `POST /sessions/:sessionId/conversations/:cid/reparent` | 原子迁移目标对话的父对话归属 |
| `POST /sessions/:sessionId/directives`、`GET .../directives` | 提交统一 `Directive` 或查询指令状态与轮次产出 |
| `GET /sessions/:sessionId/interactions` | 对应 `interactions.listPending`：拉取当前未决的 HITL 提问与审批单列表 |
| `POST /sessions/:sessionId/interactions/:id/resolve` | 对应 `interactions.resolve`：回填用户回答或工具审批决定 |
| `POST /sessions/:sessionId/conversations/:cid/compact` / `.../sidebands` | 触发区间压缩或受控只读旁路采样 |
| `GET /sessions/:sessionId/conversations/:cid/messages` | 读取指定对话在目标分支上的公开消息历史 |
| `GET /sessions/:sessionId/activity`、`GET /sessions/:sessionId/events` | 读取实时活动快照或订阅 SSE 实时事件流 |
| `GET /sessions/:sessionId/responses/:requestRef`、`GET .../context`、`GET .../usage` | 读取已提交模型响应、冻结请求窗口预算或五项 Token 统计 |
| `GET /sessions/:sessionId/safe-points`、`POST .../rewinds` | 列举安全点或在全会话静止时执行原子 `rewind` |

## 2.3 观察流一致性与慢消费者背压保护

1. **首帧完整快照对齐**：建立 SSE 流后首条事件固定为带物理 `commitSeq` 的 `snapshot`；前台跟随模式下每当 `setForeground` 提交成功，立即推送 `foreground_changed` 与新前台对话基线快照。
2. **内存增量预览与已提交记录严格区分**：`delta` 事件仅反映当前在途网络 `attempt` 的内存实时输出；遭遇 `interrupt` 抢占、瞬态网络重试或进程重启时未提交预览立即作废，重连后以最新已落盘快照为准。
3. **有界缓冲与慢观察者断流**：每个连接维护 15 秒注释心跳，单观察者待发送缓冲上限为 32 条事件或 1 MiB；超出上限时以 `slow-observer` 关闭该流，绝不反压阻塞内核日志提交或中断后台对话推进。
