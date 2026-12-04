# 6. 跨语言实现约束、Pre-1.0 黄金门禁与对抗性验收矩阵

> **架构状态说明**：本章定义 `v0.20.0`（Schema v7 + Pre-1.0 公开 API 冻结 + 严格 6 层无环 DAG）的三语言（TypeScript、Rust、Python）工程实现边界、**3 项 Pre-1.0 冻结消费端黄金验收用例**、全子系统对抗性边界验收矩阵、架构分层门禁以及故障注入与源码外打包消费验证规范。

## 6.1 核心工程实现准则与 6 层 DAG 门禁

1. **原语正交与最小闭环**：SDK 核心聚焦实现 `SessionJournal`、`ConversationRegistry`、`InteractionChannel`、`ReActLoop`、`ToolScheduler`、`ContextManager` 与 `SidebandRunner` 七大运行时原语；不引入业务层 IAM、特定通知协议客户端或无关兼容层；核心零新增第三方依赖（Python `pyproject.toml` 维持 `dependencies = []`，Rust `src/llm/` 维持 `0` `unsafe`）。
2. **严格 6 层无环 DAG 与封装门禁**：TypeScript、Python、Rust 三套源码树均须通过自动化静态依赖校验，保证 **`L0 (errors/util) → L1 (definitions/records) → L2 (storage/llm) → L3 (surface) → L4 (runtime) → L5 (observation → session → server)`** 保持 **`0` 向上依赖、`0` 跨层逆向边、`0` SCC 环路**（含 L2 `llm/` 内部 `projection -> adapters -> estimate` 无环、`storage/` 零业务校准策略、`surface/` 零依赖 `storage/`），且公开句柄严禁泄漏内部 `Journal` 或活动可变目录引用（TS 私有 `journal` + 冻结 `profiles()`、Python 私有 `_journal` + 深拷贝隔离目录、Rust `SessionCore` + 克隆 `profiles()` 与全公开异步方法编译期 `Send` 保证）。
3. **跨语言语义等价、内部实现因地制宜**：共同行为与公开契约在根 `openspec/` 唯一定义，三语言遵循各自语言惯例落地并同步通过验收。

## 6.2 三项 Pre-1.0 冻结消费端黄金验收用例（硬发布门禁）

三语言必须在独立测试套件中实测通过以下 3 项冻结消费端黄金用例，作为进入 `1.0.0` 前不可回退的行为基线：

| 黄金用例 | 场景构造 | 必须满足的跨语言一致可观察结果 |
|---|---|---|
| **G1 · 单档位模型无默认出生不发 `effort`** | 注册仅支持唯一 1 档 `reasoningEfforts: ['high']` 的模型，Profile 省略 `models.defaultEffort`，新建会话并提交首轮输入 | `server.modelDefaults().profiles[id]` 返回 `defaultEffort: null, fallbackEffort: 'high'`；但新对话出生绑定与首轮出站线载荷均**省略 `effort`**（绝不自动发 `'high'`） |
| **G2 · 后台专家暂停时无参 `resume()` 只作用于前台 + `resumeAll()` 单锁整批预检** | 根前台处于 `idle`（无排队），后台长驻专家 `E1` 处于 `paused(host_pause)`、`E2` 处于 `paused(quota_paused)` 且确认下界超 `maxSessionTokens` | 无参 `session.resume()` 仅检视前台报 `409 not-paused`（`E1`/`E2` 均不被误唤醒）；`session.resumeAll()` 整批配额预检拦截 `E2` 整体报 `429 session-token-quota-reached { limit, actual }`（`E1` 未被先唤醒一半）；提额后 `session.resume(E1.id)` 仅恢复 `E1` 返回 `{ conversationId: E1.id, turnId, status: "resumed" }`，`session.resumeAll()` 恢复 `E2` 返回单元素数组，再调幂等返回 `[]` |
| **G3 · `cancel()` 保留长驻对话、`terminate()` 不可逆终结并释放槽位** | `maxOpenChildren = 1` 下派生 `persistent` 子对话 `C`，对其先调用 `C.cancel()` 再 `C.submit('continue')`，随后调用 `C.terminate()` 并再次尝试 `C.submit('after')` 与派生新子对话 `C2` | `C.cancel()` 仅停工不终结，后续 `C.submit('continue')` 正常执行；`C.terminate()` 终结当前分支 `C` 为 `'closed'`，后续 `C.submit('after')` 报 `409 conversation-closed`（只读 `conversation_ask` 仍可用），且立即释放 `maxOpenChildren` 槽位使 `C2` 派生成功 |

## 6.3 全架构核心机制对抗性验收矩阵

| 子系统领域 | 对抗性测试场景与竞争条件 | 必须满足的可观察不变量 |
|---|---|---|
| **正交指令、`idle` FIFO 与 `configure()`** | 同槽冲突行为；`idle` 态持久化队列 `[1: followUp(model=A), 2: steer(model=B)]` 折叠与预检；`paused`/`active`/`idle`/`closed` 调用 `conversations.configure()`；向 `cancel` 传入非法的终结开关选项 | 冲突报 `400 conflicting-behaviors`；三语言 `idle` 预检/折叠/排空严格按持久化 FIFO 落地为 `B`（零幽灵轮）；`configure()` 返回 `{ conversation, applied, model, effort?, maxOutputTokens? }`（未设省略非 `null`）且不唤醒 `paused`、不打断 `active` 工具批；非法选项报 `400 invalid-input` |
| **对话注册表、四动词与 `reparent`** | `maxOpenChildren` 满额下 `idle` 长驻子对话占位 vs `terminate()` 释槽；对根对话调 `terminate()`；`> 512 KiB` 大子树终结中途崩溃与重开 `recover()`；对处于关闭屏障子树执行 `reparent`；非后代调用 `conversation_cancel`/`conversation_terminate`/`conversation_configure` | `idle` 持久子对话仍占 `maxOpenChildren` 槽位（满额报 `409 max-open-children { parentId, limit }`，含 `reparent`），`terminate()` 立即释槽；终结根报 `409 cannot-close-root`；大子树写入 `subtree-close:<targetId>` 分块落盘且 `recover()` 接力收口（不误伤 `ephemeral` 父遗留 `persistent` 子）；移动子树遇屏障报 `409 conversation-closed`；越权报 `403 not-descendant` |
| **正式委派专属轮与解耦 `CompletionGate`** | `P` Turn 1 派生 `C` 完成 `R` 后宿主立刻启 `C` 新轮 `T_host`；`A`/`B` 并发向忙碌专家 `E` 调用 `conversation_delegate`（含 `artifactRefs`）；受委派子链进入 `ask_user` 阻塞（`SIGTTIN`）或 `quota_paused`（`WUNTRACED`）；`P` 超时后 `C` 迟到完成（QNX）；大量历史已结委派存在时执行当前零委派轮 | `P` Turn 1 凭 `delegation:<callRef>` 与 `delegation_settled` 立即交付不被 `T_host` 阻塞，`P` Turn 2 无阻塞；`E` 以 2 个独立 FIFO Turn 分别承办并自动挂载 `read_artifact`；`SIGTTIN` 仅在全部未结委派非空传递 HITL 阻塞时冻表；`WUNTRACED` 选择性回收委派排队项（保留宿主 `followUp`）并立刻唤醒 `P`；QNX 迟到结果不唤醒 `idle` `P` 不串入新轮；`CompletionGate` Step ② O(本轮委派数) 零全历史扫描 |
| **原生 `role: "event"`、旁路与 `postToInbox`** | `SidebandCommit.recordEvent` 传入 9 类合法名 vs 3 类瞬态名/伪造 `createdAt`；活跃期并发多次 `conversation_ask`；逃逸 `commit` 句柄；`onComplete` 抛错；对 `Paused`/`ask_user` 对话调 `postToInbox(wake: 'always')` 与 `wake: 'never'`；并发 `probe()` 下调 `conv.whenIdle()` 与兄弟 `whenIdle()` | 非法事件/瞬态名报 `400 invalid-input`；活跃期暂存 `stagedEvents` 对并发旁路立即可见、迁回 `idle` 同批物化清空（`idle => stagedEvents=[]`）；逃逸报 `409 sideband-sealed`；`onComplete` 抛错仍保留已提交 `attempt(succeeded)` 并将 `sideband` 结案 `'failed'`；`postToInbox` 物化为原生 `role: "event"` `conversation_inbox_delivery` 且绝不强解 `Paused` 或取消 `ask_user`；`conv.whenIdle()` 零轮询等待本对话 `sideband`/`probe`/`compactor` 且不受忙碌兄弟阻塞 |
| **依赖等待图（`DependencyWaitGraph`）** | 自等待、三方传递环、`P` 委派 `C` 期间 `C` 调 `observe(P, wait=true)` 或 `delegate(P)` vs `C` 调 `ask(P)`；宿主独立唤醒 `C` 时 `C` 调 `observe(P, wait=true)` | `observe`/`delegate` 在 `explicit ∪ activeDelegation` 上于固定锁序 `commitMutex -> waitGraph` 拦截成环报 `409 deadlock-detected`；`ask` 仅查 `explicit` 允许受委派子对话只读咨询父对话；无未结委派的独立活跃子对话观察父对话零假死锁 |
| **模型默认、回落、三协议与预算压缩** | `updateSurface` 收窄在用 `effort` 或退役模型（`'fallback'` / `'strict'` / 自定义回调，区分在线与真冷开相位）；固定正文增大 `openai-responses` `reasoningSummary` 对比估算；`COMPACTION_PLAN_SCHEMA` OpenAI `strict: true` 与超窗前缀拟合 `[u_1..u_k]`；省略 `Profile.context.compaction` 越水位；未确认 `input` 与压缩前晚到旧尝试校准 | 默认 `'fallback'` 三级兜底并推 `conversation_binding(fallbackReason)`，`'strict'` 报 `409 effort-in-use`/`model-in-use`，显式非法入参恒报 `400`；L2 `llm/estimate` 随协议专有推理字段单调增长且剥离活图；`[u_1]` 超窗零盲发报 `compaction-input-too-large`；省略 `compaction` 零自动压缩；L4 校准仅采 `"input" ∈ finalFields` 且 `requestCommitSeq > compactionBarrierSeq`，冷/暖/`rewind` 逐字节等价 |
| **`usage-statistics@0.4.0` 与 `maxSessionTokens`** | 混合完整、部分确认、无用量失败/取消尝试及顶层/内层 `null`；存在不完整尝试使 `totals.tokens.total === null` 但已确认下界超 `maxSessionTokens`；暖开 vs 删除衍生索引冷开 | 三语言及冷暖开 `usage()` 逐字节等价（含 `incompleteAttempts`、7 字段 `cache`、Unicode 标量升序、内层 `null` 报 `503 corrupt-session`、超 $2^{53}-1$ 报 `503 usage-overflow`）；确认下界独立准确触发 `quota_paused` 与 `429 session-token-quota-reached { limit, actual }` |
| **统一 HITL 通道（`InteractionChannel`）** | 推拉多次不调用 `resolve` 模拟网关故障后重连 `subscribe(replayPending)`；同载荷重复 `resolve` vs 冲突载荷；`ask_user` 与 `tool_approval` 到期超时 | 非破坏队列不丢单；同载荷重试幂等，冲突或已结案报 `409 interaction-already-settled`；`ask_user` 超时返回未回复提示不崩轮；`tool_approval` 超时安全拒绝失败且释放并发槽位 |

## 6.4 进程级故障注入与源码树外分发包消费验证

1. **真实子进程 `SIGKILL` 崩溃恢复验证**：在指令落盘、流式采样、`dispatchStarted` 刚写入、未竟 `subtree-close:<targetId>` 分块关闭中途、待决 HITL（跨越与未跨越 `expiresAt`）以及压缩视图提交切面发送 `SIGKILL`，验证半行安全截除、`pending` `attempt`/运行中 `turn` 统一收敛为 `status: 'failed', error.code: 'interrupted-by-crash'`、未派发调用为 `'not-executed'`、已派发非幂等调用为 `interrupted-unknown + effectUncertain: true`（活态取消/终结为 `result-unknown + effectUncertain: true`）、4 类遗留 `delegation:*` 与活跃 `subtree-close:*` 确定性收口。
2. **Schema 门禁、日志篡改与衍生索引自愈验证**：旧 v6 / 未来 v8 卷在 `openSession`/`forkSession`/`inspectSession`/冷 `deleteSession` 返回 `409 session-schema-unsupported { found, supported: 7 }`；中间行字节篡改即时报 `503 corrupt-session`；删除或破坏衍生索引（TS v7 / Python v9 / Rust v9）静默自愈回退且查询逐字节等价。
3. **源码树外分发包正负消费验证（`check-package`）**：在源码目录之外使用 `npm pack`、`uv build --wheel` 与 `cargo package` 真实产物运行消费验证，**同时做正向与负向契约校验**：正向验证新冻结导出与 API（`terminate`、`postToInbox`、`resume`/`resumeAll`、`maxOpenChildren`、`modelDefaults`、`REASONING_EFFORTS`、`profiles()` 不可变隔离、Rust `Unspecified` 枚举默认变体等），负向验证已退役旧接口与内部实现（如 `ConversationHandle` 不暴露 `close` 或多态追尾别名、`cancel` 拒收非法终结选项、不保留旧事件投递旧名、Python 不暴露 `session.journal`/`session.records`）均不可编译/不可访问。
