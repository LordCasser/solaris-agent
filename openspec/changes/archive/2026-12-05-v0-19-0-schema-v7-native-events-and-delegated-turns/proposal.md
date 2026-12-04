# Change: `v0.19.0`（Schema v7 架构收口）—— 原生运行事件（`role: "event"`）、按委派子 Turn 解耦完成门与等待图、三语言 `usage-statistics` 与错误码统一、实时默认模型与运行时深度加固

## Why

完成 `v0.17.0` 与 `v0.18.0` 后，Solaris Agent 在 Schema v6 基线上已补齐跨协议热切、1M 上下文压缩闭环与子对话生命周期控制；但在迈向 `1.0.0` 稳定基线前，仍存在四项必须通过 **Schema v7** 一次性彻底收口的结构性债务与深度审查发现：

1. **内部运行事件仍伪装为 `synthetic: true` 成对 `assistant(toolCalls) + role: "tool"` 消息**：
   - 虽然 `v0.17.0` 已在 L2 `llm/projection` 将其在线层投影为 `<runtime_event>` `user` 块，但持久层、上下文单元切分、L2 协议状态机与三语言各模块仍背负着 `syntheticCalls` ID 配对防劫持、`clearRealToolCalls`、假 `tool_call_id` 伪造与 `isError`/命名分裂（例如 TS 仍对 `tool_scheduling_results` 动态插 `role: "system"` + `role: "user"`、三语言对严格模式提醒与黑板收口提醒用了 3 套互不一致的合成工具名）；
   - 将内部运行事件升级为一等公民 **`role: "event"`** 记录后，外部 `role: "user"` 彻底保持 100% 宿主真实输入纯净性，L2 协议层可彻底删除 `syntheticCalls` 配对状态机，且所有历史读取接口（`messages`/`messagesPage`/`messageSummaries`/`recall_context`）获得清晰统一的事件语义。
2. **父 Turn 完成门与死锁图仍耦合于“对话树 `parentId` 下全部直接活跃子对话”**：
   - 已被三语言验证的反例：父对话 `P` 在 Turn 1 派生的长驻子对话 `C` 在 Turn 2 被宿主独立唤醒后，会阻塞 `P` 的 Turn 2 交付并触发虚假 `408 turn-duration-exceeded`；甚至在 Turn 1，若 `C` 完成任务 `T_c` 后宿主瞬间启动 `T_{c+1}` 使 `P` 未见过 `idle`，`P` 仍会被 `T_{c+1}` 阻塞；
   - 此外，普通 `conversation_send` 采用信箱批量吸收，若混作正式委派会破坏“按调用者归属结果”与“独立取消”；TS 在 `CompletionGate` Step ② 缺失 `turnDurationMs` 超时与 `enterSuspendPhase()`；TS/Python 的 `conversation_spawn` 存在“先 `idle` 放锁再起首轮”两阶段竞态（Python 更缺失 `createdBy` 与 `turnId` 回执）；Python/Rust 的 `DependencyWaitGraph` 漏检委派环路且 Python 将 `deadlock-detected` 错标 HTTP `400`；子轮 `paused`（`quota_paused`/`host_pause`/`user_interrupt`）与子轮等待人类（HITL）未按 POSIX `WUNTRACED` / `SIGTTIN` 区分处理。
3. **三语言 `usage-statistics`、`maxSessionTokens` 水位核算与核心错误码/恢复语义未完全齐平**：
   - Python 与 Rust 的 `usage()` 仍停留在扁平旧结构，缺 `scope`、`purpose` 过滤、`incompleteAttempts`、`UsageMetric`、7 字段 `cache`、`finalFields` 持久化、未知 `null` vs 已知 `0`、非 `succeeded` 零用量尝试纳入及 `503 usage-overflow`（且 Python/Rust 崩溃恢复写 `attempt.status = "interrupted"` 与 TS 冲突）；
   - 三语言 `maxSessionTokens` 暂停水位当前读取非确认观测值（Python/Rust 直接读 `totals.tokens.total`，一旦升级至 `usage-statistics` 后出现单个 `incompleteAttempts` 将导致 Python 抛 `TypeError`、Rust 静默归零绕过配额！）；
   - 三语言在 `rewind-*` 错误码/校验、`recover()` 与活态 `cancel`/`close` 的 `effectUncertain` 标记，以及 `cancelled`/`deadlock-detected`/`conflicting-behaviors`/`sideband-sealed`/`not-paused`/`profile-not-found`/`background-task-not-found` 等 HTTP 状态码上存在历史分裂。
4. **v0.17–v0.18 跨语言深度架构审计发现的 12 项高危/中危边界缺陷与全局实时默认模型/开放式回落策略缺失**：
   - 子树关闭与 `ephemeral` 自动关闭全量复制排队信箱/指令原载荷进单一提交批（大积压下触发 `413 record-too-large` 使对话永不可关）；`reparent` 仅检双端点未检整棵被移动子树关闭屏障；`ephemeral` 自动关闭缺少纵深 `cid !== rootConversationId` 守卫；
   - `COMPACTION_PLAN_SCHEMA` 不满足 OpenAI Structured Outputs `strict: true`（且 TS `runtime/tools/schema.ts` 缺 `anyOf`/联合 `type`/`additionalProperties: false`）；压缩未按目标压缩模型窗口裁剪最长可容纳闭合前缀（大历史配小窗口压缩模型易反复 400）；输入校准缺少 `"input" ∈ finalFields`、晚到旧请求 `requestCommitSeq > compactionBarrierSeq` 防污染及真正 O(1) 增量索引缓存；TS 省略 `Profile.context.compaction` 仍默认走自动压缩；`isContextOverflow` 排斥词未前置覆盖高置信短语且易误判纯 HTTP 载荷字节上限错误；Python/Rust `recall_context` 发起辅助合成前漏检窗口预算；TS `sideband` 回调早于 `attempt(succeeded)` 提交；TS `runBlocking` 溢出恢复定时器存在提前唤醒竞态；
   - 当宿主通过 `updateSurface` 或配置调整收窄某模型 `reasoningEfforts` 或移除已绑定模型时，缺少零副作用全局实时默认观测口（`server.modelDefaults()`）与开放式绑定失效兜底策略（`bindingFallback`：内置 `'fallback'`［含三级 `effort` 兜底：已配置默认 -> 唯一档位 -> 不传 `effort` 交由上游默认］、`'strict'` 与开放回调 `resolveBindingFallback`），导致 `probe`/`sideband`/`followUp` 在不同入口表现分裂或透传已失效 `effort`。

依据 `0.x.x` 阶段版本策略，本变更以 **Schema v7（`SESSION_SCHEMA_VERSION = 7`）** 一次完成三语言架构收口，不设旧卷迁移层（`openSession`/`forkSession`/`inspectSession`/冷 `deleteSession` 对 `schemaVersion !== 7` 统一返回 `409 session-schema-unsupported { found, supported: 7 }`）。

## What Changes

### 支柱一：原生运行事件（`role: "event"`，`SESSION_SCHEMA_VERSION = 7`）
- 废除全部 `synthetic: true` 假 `assistant(toolCalls) + role: "tool"` 持久与瞬态记录，确立一等公民消息角色 **`role: "event"`**（字段 `{ index, role: "event", event, content, meta?, parts?, turnId?, requestId?, createdAt }`），外部 `role: "user"` 严格且唯一表示宿主用户输入（`conversation_spawn(prompt)` 子对话首轮任务消息保留为其自身 `role: "user"` 入口，`conversation_delegate` 对既有长驻对话的委派使用 `role: "event", event: "delegation_assigned"`）。
- 收口封闭 12 类规范事件表（`RUNTIME_EVENT_KINDS`）：`conversation_consulted`、`conversation_inbox_delivery`、`delegation_assigned`、`delegation_settled`、`compacted_context_anchor`、`route_handoff`、`tool_scheduling_results`（同步修复 TS 退出动态 `role: "system"` + `role: "user"` 注入）、`strict_mode_nudge`（统一 TS/Py/Rust 命名）、`task_board_settle_reminder`（统一 TS/Py/Rust 命名）、`completion_settle_feedback`（统一三语言 JSON 载荷）、`task_board_notice`（统一 stale XML 标签名）与 `tool_changes_notice`。
- `SidebandCommit.recordSyntheticExchange` 演进为 `SidebandCommit.recordEvent`（校验仅接纳 9 类持久化规范事件名，非法报 `400 invalid-input`）；`ConversationRecord.stagedBackfills` 演进为 `stagedEvents`（三语言统一不变量 `lifecycle === 'idle' => stagedEvents.length === 0`：`idle` 直接物化写入主历史，`active`/`paused` 暂存 `stagedEvents` 并于下次 `BoundaryCommit` 或回归 `idle` 时同批物化清空，`pointReady()` 同步检查 `stagedEvents.length === 0`）；删除 TS 历史死代码 `kind: 'interrupt'`。
- 简化 L2 共享 `llm/projection` 与三内置协议适配器：彻底删除 `syntheticCalls` / `recordSyntheticCalls` / `clearRealToolCalls` / `resolveSyntheticToolProjection` 状态机，Layer 7 尾通知剥离与 `role: "event"` 线层 `user` 投影（统一仅投影 `content` + 有效多模态 `parts`，所有模型可见字段均位于 `content`；`compacted_context_anchor` 原文透传、其余 `<runtime_event name="...">...</runtime_event>`；仅独立未与 `tool_result` 合并的 `role: "event"` 刷新 Anthropic `lastPureUserIdx`，紧随 `role: "tool"` 合并的 `route_handoff` 保持含 `tool_result` 判定以确保安全降级 `thinking` 防 HTTP 400）一步到位，`buildProtocolToolIdMap` 仅扫描真实工具调用。
- `ContextUnit` 将每条持久化 `role: "event"` 归为独立原子 `event` 单元；`VALID_MESSAGE_ROLES` 扩展为 `user | assistant | tool | event | system`；`MessageSummary` 移除 `synthetic: boolean` 并新增可选 `event?: string`；`recall_context` 角色集扩展支持 `'event'`；三语言同步 `RESERVED_TOOL_NAMES` 全量超集。

### 支柱二：按委派子 Turn 解耦 `CompletionGate`、`1 delegation = 1 dedicated Turn` 与统一 `DependencyWaitGraph`
- **监督树与委派等待彻底解耦**：`parentId` 仅负责拓扑权限（`cancel`/`close`/`configure`）、`maxActiveChildren`、`maxDepth` 与 `session.whenIdle()`；`CompletionGate` Step ② 与 `DependencyWaitGraph` 仅追踪本轮实际发出、尚未结案的持久化正式委派记录 **`delegation:<callRef>`**（不可变绑定 `(delegatorConversationId, delegatorTurnId, callRef, targetConversationId, targetTurnId)`）。
- **两类正式委派入口与参数统一（`1 delegation = 1 dedicated Turn`）**：
  - `conversation_spawn` 三语言参数 Schema 收口为可选 `prompt?: string`（移除 `initialMessage` 分裂）；带 `prompt` 时三语言统一单批次原子提交（子对话 `lifecycle: "active"` + 首轮消息 + `turn(running)` + `delegation:<callRef>`，补齐 Python `createdBy` 与 `turnId`/`delegationRef` 回执）；省略 `prompt` 时创建 `idle` 子对话且不建委派等待边；
  - 新增第 8 个正交内置协作工具 **`conversation_delegate`**（随 `canComm` 挂载，Segment 2 紧邻 `conversation_send` 前，精确同源 Layer 4a 提示词），向既有非关闭/非暂停对话派发正式结果型任务（含 `artifactRefs` 与 `producerCallRefs` 交接并纳入 `read_artifact` 挂载与原生产者解析）：目标 `idle` 时单批原子开启独立承办 Turn，目标 `active` 时作为独立专用委派项按 FIFO 排队（绝不与普通 `inbox` 批吸收混跑），自指报 `400 self-target-forbidden`、目标 `closed` 报 `409 target-closed`、目标 `paused` 报 `409 target-paused`、成环报 `409 deadlock-detected`；
  - `conversation_send` 维持纯 fire-and-forget OTP `cast` 批量吸收信箱（绝不隐式进入 `CompletionGate`），三语言参数统一为 `{ targetId, content, autoWake?, artifactRefs? }` 并修复 Python/Rust `wake` 字段落盘不一致。
- **按子 Turn 持久化终态结算、原生事件交付与去重**：
  - 子轮到达终态（`completed`/`failed`/`cancelled`/`closed`）或被关闭（OTP `DOWN`）时，同批原子更新 `delegation:<callRef>` 持久化结局；即使宿主瞬间在 `C` 上启动下一轮 `T_{c+1}`，`P` 仍凭 `T_c` 持久化结局直接结案而不被 `T_{c+1}` 阻塞；
  - `BoundaryCommit` 与 `CompletionGate` 将尚未被 `P` 见过的已结案委派作为 `role: "event", event: "delegation_settled"` 注入历史（按统一四级优先级：异常/暂停结案立即抢占，正常完成等待全部未结委派完成后单批整合交付，作废旧候选给 `P` 一次修订机会）；`ObserveItem` 新增可选 `lastTurnId?: string` 且 `observe(wait=true)` 在目标委派已结案未见时立即唤醒，若 `P` 在生成候选前已通过 `delegation_settled` 或 `conversation_observe` 见过 `T_c` 的终态/暂停态（`lastTurnId === targetTurnId && targetTurnId !== null`），`CompletionGate` 直接放行零额外采样；
  - **QNX 迟到回复隔离**：若 `P` 的 `delegatorTurnId` 已先结束（408/取消/关闭/崩溃恢复），`T_c` 迟到完成严禁唤醒 `idle` 的 `P` 或串入 `P` 的后续新轮 `P2`；
  - **POSIX `WUNTRACED` 与 `SIGTTIN`**：子对话进入 `lifecycle === "paused"`（`quota_paused`/`host_pause`/`user_interrupt`/`implementation-drift`）时按 `WUNTRACED` 立即结案该委派（含选择性回收尚未启动的委派排队项而不伤及普通宿主 `followUp`）并唤醒 `P` 交付 `delegation_settled(status: "paused", pauseReason)`，不把 `P` 烧成 408，且后续 `resume(C)` 完成不二次唤醒 `P`；当 `P` 的全部未结案委派均处于等待人类交互阻塞态（严格非空传递谓词：目标存在 `pending` `interaction:*` 或目标处于 `CompletionGate` Step ② 且其非空未结案子委派全部 HITL 阻塞；双向 `stateChange` 唤醒保障）时，按 `SIGTTIN` 自动冻结 `P` 的 `turnDurationMs` 活跃计时时钟；
  - 补齐 TS `CompletionGate` Step ② 缺失的 `enterSuspendPhase()` 与 `turnDurationMs` 超时竞态（三语言对齐）；
  - `reparent(C -> B)` 仅转移监督权与槽位，保留在途委派向原 `delegatorTurnId` 交付（移除 TS `wouldCycleOnReparent`）；三语言统一 `DependencyWaitGraph`（固定锁序 `commitMutex -> waitGraph` 镜像维护 `activeDelegation` 边杜绝多线程 TOCTOU 成环；`observe(wait=true)` 与 `conversation_delegate` 检 `explicit ∪ activeDelegation`，`conversation_ask` 检 `explicit` 以允许受委派子对话无阻塞只读咨询父对话），统一报 `409 deadlock-detected`。

### 支柱三：三语言 `usage-statistics` 齐平、`maxSessionTokens` 确认下界与统一错误码
- Python 与 Rust 全面升级至 `usage-statistics@0.4.0`（含 `scope`、`purpose` 过滤、`incompleteAttempts`、`UsageMetric`、7 字段 `cache`、`finalFields` 持久化与逐字段确认、`None` vs `0` 区分、纳入非 `succeeded` 零用量尝试、形态去重与 `503 usage-overflow`），同步修正 TS 顶层 `usage: null` / `finalFields: null` 误报 `corrupt-session` 与 `localeCompare` 排序隐患。
- 三语言统一 `maxSessionTokens` 确认下界核算（独立累加全物理分支唯一 attempt 上经 `finalFields` 确认的 `input + output`，绝不读 `totals.tokens.total` 也不被未确认流式快照误触发），并在 `quota_paused` 未提额时于 `resume()` 与唤醒性 `directive()` 联合预检中三语言统一返回 `429 session-token-quota-reached { limit, actual }`（同时明确 `resume()` 对存在待排空队列/可唤醒收件箱的 `idle` 对话执行排空、其余非暂停态报 `409 not-paused`、已关闭报 `409 conversation-closed`）。
- 统一三语言错误码、HTTP 状态码与恢复语义：
  - `rewind`：`409 rewind-busy`、`404 rewind-point-not-found`、`503 corrupt-session`（`current === null`）、`400 invalid-request-id`（完整正则 + 128 长度校验）、`409 request-id-conflict`（同时比对 `pointId` 与 `expectedHead`）；
  - 崩溃恢复与活态取消/关闭：遗留 `pending` `attempt:*` 统一收敛为 `status: "failed"` + `error.code = "interrupted-by-crash"`（移除不兼容的 `"interrupted"`）；运行中 `turn:*` 统一为 `interrupted-by-crash`；恢复期 `call:*` 按线性化点与幂等性统一为 `not-executed` / `interrupted-by-crash` / `interrupted-unknown + effectUncertain: true`；活态 `cancel`/`close` 已派发非幂等 `call:*` 统一落盘 `result-unknown + effectUncertain: true`；
  - 跨语言 HTTP 状态与错误码对齐：`499 cancelled`、`409 deadlock-detected`、`400 conflicting-behaviors`、`400 invalid-settle-preset`、`400 self-target-forbidden`、`400 invalid-output`、`409 invalid-reparent`、`409 reparent-cycle`、`409 max-depth-exceeded`、`403 profile-not-allowed`、`409 sideband-sealed`、`404 artifact-not-found`、`404 profile-not-found`、`404 background-task-not-found`、`409 not-paused`、`409 target-paused`、`429 session-token-quota-reached`、`503 usage-overflow`。

### 支柱四：全局实时默认模型观测与开放式绑定回落（`modelDefaults` / `bindingFallback`）及运行时深度加固（12 项）
- **实时可观察默认配置与开放兜底策略**：`AgentServer` 新增 O(1) 零密钥泄露只读接口 `modelDefaults()`（Py/Rust `model_defaults()`）；`AgentServerOptions` 新增开放式 `bindingFallback?: 'fallback' | 'strict' | ResolveBindingFallback`（默认 `'fallback'`）；`isSurfaceShrunk` 纳入 `entry.reasoningEfforts` 收窄；失效持久化绑定在全入口（`updateSurface`/`openSession`/`rebind`/`rewind`/`directive`/`configure`/`BoundaryCommit`/`drain`/`probe`/`sideband`/`ask`）走唯一判定逻辑，`effort` 遵循三级兜底（配置 `defaultEffort` -> 目标模型唯一档位 -> `null` 不传 `effort` 交由上游默认），写边界原子落盘并推送带可选 `fallbackReason` 的 `conversation_binding` 事件，只读采样同步钳位继承 `maxOutputTokens`，当次显式非法入参仍严格报 `400`。
- **子树关闭/重挂载与根对话防线**：`inbox:*`/`pending-directive:*` 取消改用零正文复制紧凑墓碑；子树关闭与 `ephemeral` 自动关闭在总变更 `> 512 KiB` 时先落盘 `'closed'` 再按 `<= 512 KiB` 可恢复分批提交（`recover()` 自动清扫已 `'closed'` 对话的残留工作）；`reparent` 对整棵被移动子树逐节点校验关闭屏障；`ephemeral` 自动关闭增加 `cid !== rootConversationId` 纵深守卫。
- **上下文压缩、校准、召回与分类全面加固**：`COMPACTION_PLAN_SCHEMA` 升级为 OpenAI `strict: true` 严格子集（同步补齐 TS `schema.ts` 对 `anyOf`、联合 `type` 与 `additionalProperties: false` 的支持）；压缩前按目标压缩模型 `availableInputBudget` 自动裁剪最长可容纳完整闭合前缀 `[u_1..u_k]`（单单元也超窗时零盲发直接发射 `compaction_settled(failed, 'compaction-input-too-large')`）；输入校准强制要求 `"input" ∈ finalFields`、按 `requestCommitSeq > compactionBarrierSeq` 阻断旧在途请求污染并采用 `SecondaryMetaIndex` 真正 O(1) 增量缓存；三语言统一省略 `Profile.context.compaction` 时禁用全部自动压缩；`isContextOverflow` 排斥词前置覆盖全表并将 `request size exceeds` / `request exceeds the maximum size` 纳入 `token`/`context`/`prompt` 证据守卫；Python 与 Rust `recall_context` 发起合成前补齐窗口预算预检；TS `sideband` 先原子提交 `request.result` + `attempt(succeeded)` 再调用 `onComplete`；修复 TS `runBlocking` 溢出恢复定时器提前唤醒竞态。

## Impact

- **受影响的根共同规范（11 项共同 Schema 递增）**：
  - `session-configuration`（`0.8.0` → `0.9.0`）
  - `sideband-and-collaboration`（`0.4.0` → `0.5.0`）
  - `conversation-delegation`（`0.10.0` → `0.11.0`）
  - `async-execution-engine`（`0.6.0` → `0.7.0`）
  - `model-catalog`（`0.10.0` → `0.11.0`）
  - `context-compaction`（`0.3.0` → `0.4.0`）
  - `conversation-runtime`（`0.10.0` → `0.11.0`）
  - `tool-conversations`（`0.14.0` → `0.15.0`）
  - `session-service`（`0.15.0` → `0.16.0`）
  - `timeline-branches`（`0.6.0` → `0.7.0`）
  - `usage-statistics`（`0.3.0` → `0.4.0`）
- **破坏性变更（`0.x.x` 显式声明，无迁移层）**：
  - `SESSION_SCHEMA_VERSION` 升至 **`7`**（`implementationHash` descriptor `version = 7`，侧车索引 TS v6 / Py & Rust v9）；旧 v6 及更早卷返回 `409 session-schema-unsupported { found, supported: 7 }`；
  - 持久消息与公开读取接口中 `synthetic: true` 成对消息替换为原生 `role: "event"`；`SidebandCommit.recordSyntheticExchange` 替换为 `recordEvent`；`stagedBackfills` 替换为 `stagedEvents`；`MessageSummary` 移除 `synthetic` 并新增可选 `event`；
  - `conversation_spawn` 统一使用可选 `prompt`（移除 `initialMessage`）；`conversation_send` 统一使用 `artifactRefs`（移除 TS 单数 `artifactRef` 与 Py/Rust 未用 `wakeMode`）；
  - Python 与 Rust 的 `usage()` 升级为完整的 `usage-statistics@0.4.0` 覆盖率结构；
  - 部分单语言特异错误码/HTTP 状态对齐至统一标准（见 `design.md` 映射表）。
- **受影响代码**：`typescript/`、`python/`、`rust/` 三语言原生实现、测试、打包校验、语言 `openspec/specs/native-runtime/spec.md`、受影响模块 `README.md` 及根层文档。
