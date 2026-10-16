# Grow：Sideband 派生计算与 Behavior / Role 控制平面

## 范围与结论

固定版本：`LordCasser/grow@0a0dd07cd3aa35d39365ae971df8f9b316185c9d`。本次只读源码、测试和归档记录，没有安装、编译、运行上游软件；下文“测试证明”均指测试代码所覆盖的断言，不表示本次执行通过。已读仓库 `AGENTS.md`、OpenSpec 索引和 behavior-goal 契约，并对照已有 `docs/research/grow/prompts-and-plugins.md`、工程组织对照及 2026-10-12 历史报告。本篇补足运行机制，不重述插件发现，也不提出 Solaris 架构方案。

**事实：这不是一个统一的“Agent mode”。** Grow 至少区分四个轴：AgentDefinition/Agent harness 决定身份、提示词和工具配置；Behavior 决定主会话协作协议；Goal/Workflow 各自拥有跨 turn 执行状态；Sideband 是辅助模型计算的独立短事务。把这些都描述成“角色提示词”会遗漏准入、持久化及并发隔离。源码直接声明 Behavior 不选择 Role、不授予工具、不拥有 Goal/Workflow runtime；AgentDefinition 也明确不携带 session 的 compaction/reminders/permissions/provider 生命周期政策。[Behavior 边界](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/behavior.rs#L1-L5)、[AgentDefinition 边界](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/config.rs#L425-L459)。

## 0. 先沿一条真实请求穿过系统

这条主线帮助定位后文每个控制机制，而不是把 Sideband、Behavior、Role 看成彼此无关的功能：

1. **接收与排队。** 主循环接到 `SessionCommand::QueuePrompt`，先 `ensure_prefix_ready` 保证 bootstrap context 已持久化，再 `queue_input`，随后仲裁 manual compaction 或 `maybe_start_running_task`。真实用户输入还递增 user_input_generation，使迟到 laziness classifier 的快照失效；synthetic wake 不冒充真实用户重新参与。[入口](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/run_loop.rs#L1338-L1407)
2. **Admission / Control。** 输入推进到前台时捕获该 turn 的 Behavior；每次新 step 要先跨过控制边界，不能绕过 StepStarted 就采样。Agent/model 控制可在 step 边界应用；Behavior control 的 durable 接受与当前 turn 的模型可见生效分开。这里决定“这一步用哪套 harness、这轮属于哪套协议”，而非 provider 决定。[step 边界](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/turn/mod.rs#L348-L448)
3. **上下文投影。** turn loop 用 `chat_state_handle.build_request_for_image_mode` 从 Timeline 当前投影构造请求，传入 effective_tools、memory reminder、active Goal、JSON 输出约束和图片能力。Role/Behavior 控制项先按各自边界进入 Surface，再成为该请求材料；ContextRecall/Compaction/ImageDescription Sideband 是这里周边的派生计算路径，不能直接跳过 canonical projection。[请求组装](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/turn/mod.rs#L1254-L1284)
4. **Provider 与流。** `run_turn_via_sampler` 先 durable `request_started`，准备 Goal/epoch admission、task output budget、usage sink 和 sampling evidence；collector 同时响应 interjection/parent-message steering。软抢占取消当前 sampler request，并等待 collector 收敛，仍属于同一个可见 turn。响应收集完还需 ordered stream drainer barrier（5 秒 timeout），不是一拿到 HTTP 结果就结束。[准入](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/turn/sampling.rs#L1987-L2082)、[流与抢占](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/turn/sampling.rs#L2083-L2153)
5. **先落响应，再执行工具。** 模型响应经 `push_response_durably_with_identity` 落入 canonical state，再由 loop 整理 tool_calls 进入 `execute_tool_calls`。工具 preparation 此时检查 admitted/current Behavior、Plan phase、权限与能力；PermissionJudgment Sideband 可在这里帮助宿主裁决，却不自己执行那个工具。Task 工具若创建 child，走子会话生命周期，而非 Sideband 的短账本。[响应持久化](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/turn/mod.rs#L1635-L1648)、[工具派发](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/turn/mod.rs#L1974-L2013)
6. **继续或终结。** 工具结果再供下一 step；结构化输出完整时 `finalize_turn_bookkeeping` 返回 Completed。控制项由 StepEnded/TurnEnded 触发相应投影激活；标题/recap 等 Sideband 结果只有经过各自采用入口才变成主会话事实，不能把后台模型输出当作新的用户授权。[完成入口](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/turn/mod.rs#L1952-L1972)、[边界 fold](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/timeline.rs#L6273-L6299)

## 1. 实际模块树与状态所有权

```text
crates/common/tool-types/src/behavior.rs
  BehaviorId / BehaviorAvailability / BehaviorAvailabilityEntry
crates/codegen/agent/src/
  config.rs           AgentDefinition：可移植定义、工具 preset、额外工具、委托政策
  agent.rs            Agent：构建后的 harness、ToolBridge、role_prompt
  prompt/context.rs   PromptContext：稳定 head 与可变 role 的分开渲染
crates/codegen/chat-state/src/
  timeline.rs         ControlEvent、ControlContextLayer、分层激活和 Surface fold
  sideband.rs         SidebandTimeline：独立账本格式及纯验证器
crates/codegen/shell/src/session/
  behavior.rs         BehaviorCoordinator：同步纯状态机；内部 PlanRuntime
  control.rs          SessionControlSnapshot：shell-owned control payload
  actor/session_mode.rs  Behavior admission / apply / durable transition
  actor/model_switch.rs  Agent/model step-control、构建候选及 harness 替换
  actor/sideband.rs    SidebandRun：异步持久化、provider、usage、取消与 Drop 修复
  actor/{summary,recap,compaction,context_recall,laziness,memory_dream,coordination}.rs
                      各目的的输入组装、结果验证和消费
  actor/turn/sampling.rs  主采样接线，含权限裁决 Sideband
  actor/tool/preparation.rs  工具调用前的 Behavior/Plan/Workflow gate
  storage/jsonl/mod.rs    Sideband append、冷恢复
```

对应真实定义可见 [公开 Behavior 类型](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/common/tool-types/src/behavior.rs#L1-L73)、[Agent 对象](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/agent.rs#L22-L94)、[SidebandRun](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/sideband.rs#L10-L60)。

状态责任不能按文件名混为一谈：

- `BehaviorCoordinator` 拥有 selected、PlanRuntime、临时 pending_switch；后者绑定 source/target/owner/expiry。它不做 I/O。
- `SessionActor` 拥有 admission 事实、控制 worker、取消 epoch、并发 gate 与 live Agent。`turn_behavior` 是已接纳 turn 的协议快照，不等于此刻最新 selected。
- `SessionControlSnapshot` 保存持久控制状态；`ControlEvent` 把 snapshot 和精确 model_contexts 放进同一个 Timeline 事件。Timeline 拥有顺序、revision、持久身份及何时向模型投影。
- `SidebandRun` 拥有单个独立请求的本地 fold、pending 不可变事件、活动 lease 与计费结算身份；父会话持久保留 spawn 和自己的 usage facts。不能把 Sideband Result 当第二张账单。

证据：[协调器及快照](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/behavior.rs#L119-L180)、[原子 Control](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/timeline.rs#L550-L606)、[turn 协议投影](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/session_mode.rs#L531-L535)。

## 2. Sideband 不是子 Agent，也不是无账本的辅助 API 调用

### 2.1 冻结请求与严格子账本

核心接口片段（节选字段，非完整代码）：

```rust
SidebandRequest {
    purpose, prompt, source_refs: Vec<TimelineRangeRef>,
    budget_policy: SidebandBudgetPolicy, route: SidebandRoute,
    initiator_ref, executor, output_schema,
}
SidebandBudgetPolicy {
    max_attempts,
    max_input_tokens_per_attempt,
    max_output_tokens_per_attempt: Option<u64>,
}
SidebandEventKind { Request(...), Attempt(...), Result(...), End(...) }
SidebandOutcome { Completed, Failed, Cancelled }
```

`source_refs` 冻结每次尝试能读的父 Timeline 范围上限；Attempt 保存实际子集、strategy/version、surface revision、context/selected Surface IDs、输入 token 估算及输出上限；Result 保存 raw/structured output、usage、finish、`[request_seq=0, latest_attempt_seq]` 与 evidence_refs。每个 Sideband 有独立 UUID、从 0 开始连续 seq，schema version 为 6。[请求与预算](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/sideband.rs#L131-L202)、[结果与事件](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/sideband.rs#L204-L271)。

验证不是“相信调用方传来的上下文”：`prepare` 在克隆的 fold 上先 `accept`，真实内存 fold 在持久 ACK 后推进。验证器拒绝超预算 attempt、越界 input_refs、重复/错误 Surface 坐标、非最新 attempt 的 Result、越界 evidence，以及不符合冻结 JSON schema 的结果。`None` 输出上限表示固定 provider 默认，不能在重试时随意改成显式上限。[验证器](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/sideband.rs#L506-L659)、[ACK 后 accept](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/sideband.rs#L729-L757)。

运行层额外拒绝 `request.tools` 非空或 `tool_choice` 存在，也验证实际 model/backend/output constraint 等于冻结契约。**因此 Sideband 有模型计算能力，但没有通用工具执行循环；它不是 Task 子 Agent 的另一种名称。** 请求/尝试/结果也不会自动进入父会话 model-facing Surface；父 Timeline 的 Sideband 类事实是 `SidebandSpawnEvent`，具体结果由各业务入口验证后显式消费。[禁工具及 route 检查](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/sideband.rs#L424-L479)、[父账本边界](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/sideband.rs#L1-L5)。

### 2.2 一条完整调用链：生成会话标题

1. `summary.rs` 从 chat-state materialize 父 Timeline，并找到已接纳用户输入的 event；不能任取最新文本作为 provenance。
2. `generate_session_title` 构造 purpose-owned request、冻结一条输入引用、route、单次预算及标题 JSON schema，调用 `begin_sideband`。
3. `begin_sideband_in_epoch` 在 admission gate 内取得活动 lease，拒绝 fail-stop/已关闭普通会话 epoch，校验输入引用都属于父 Timeline。**先 durable append 父 Spawn，再 durable append 独立 Request**：崩溃可留下无 Request 的 inert Spawn，不能留下无法认证父所有权的孤儿 ledger。
4. `attempt_all_sources` → `attempt_selected` 先落 Attempt；`run_provider` 才准入 Goal attempt，并 durable start owner-session auxiliary usage，之后第一次 poll provider future。
5. 标题路径设总 timeout。返回后先通过 `settle_sideband_response_usage` 结算，再解析 title，再 `complete` 落 Result 和 Completed End。
6. 最后 `commit_session_title` 写父会话的 canonical title，source 精确指向 sideband_id/result_seq。Sideband 的“算完”与主会话的“采用”是两个有明确引用的事实。

证据：[输入冻结](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/summary.rs#L100-L118)、[标题请求到结果采用](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/summary.rs#L151-L299)、[Spawn 优先持久化](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/sideband.rs#L117-L242)、[provider poll 边界](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/sideband.rs#L534-L637)。

失败不是统一的“忽略”：provider 错误/超时/格式无效在标题路径产生 Failed/Cancelled terminal，再走 title fallback；准入、持久化或结算失败则恢复 route 并返回，不能假造成功标题。Result 已落盘却 canonical title 未采用时，源码仅 warning，本次未证明存在该窗口的自动重投递机制。[分支实现](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/summary.rs#L194-L299)。

### 2.3 与主循环、消息、工具和任务的连接

Purpose enum 覆盖 CompactionSummary、RangeSummary、PermissionJudgment、SessionTitle、SessionRecap、SideQuestion、PromptSuggestion、LazinessJudgment、MemoryDream/Flush/Rewrite、ImageDescription、InfoRequest、ProgressReport、ContextRecall。枚举存在不等于每个 variant 在此 HEAD 都有生产调用；本次确认的主要入口如下：[枚举](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/sideband.rs#L13-L33)。

- 压缩：`actor/compaction.rs` 创建 CompactionSummary，冻结 range_plan 输入、预算和 route；Sideband 只是计算证据，压缩主 Timeline 的替换提交仍有自己的 target/revision 边界。[接线](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/compaction.rs#L1115-L1175)
- 权限：`turn/sampling.rs` 创建 PermissionJudgment，固定无工具请求、JSON schema 和多次尝试的最大 envelope；保留 semaphore permit，设置 independent background 标记。重试只加程序生成 correction，不把失败模型输出升级成权限证据。[接线](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/turn/sampling.rs#L1350-L1415)
- 跨会话询问：InfoRequest 的计算入口是 `actor/coordination.rs`；它可与前台及后台 child 并行，并不把 inquiry 偷塞成普通用户输入。[生产入口](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/coordination.rs#L250-L300)、[上游验证记录及局限](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/openspec/changes/archive/2026-09-22-fix-sideband-consumed-surface-validation/verification.md#L14-L36)

**并发含义。** background 标记不取消 Goal budget/epoch 检查；`attempt_selected` 等待同 owner 的既有结算，provider start 经共享 Goal window 准入，返回时标记 returned。允许独立权限判定与 live 前台并行，不表示未结算请求可无限重入。Goal 采用已结算累计用量决定新准入，已准入并发请求仍可完整结算，因而最终用量可能跨过预算阈值。这里是准入阈值，不是对 provider 端消费的硬截断。[运行边界](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/sideband.rs#L490-L591)；并发预算契约见 [behavior-goal](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/openspec/specs/behavior-goal/spec.md)。

### 2.4 取消、ACK 不确定与冷恢复

- `run_provider` 的 biased select 优先取消。预取消不 poll provider；准入后但尚未 dispatch 的请求可依据 evidence 结算为零，已 dispatch 且缺 usage 不能伪造零。
- `append_sideband_exact` 对 `retry_exact()` 的不确定持久化重复同一个 immutable event，每 100ms 重试并受 cancellation 约束；永久错误直接返回。`pending` 写恢复成功会返回 `InterruptedAppendRecovered`，不会把新的操作悄悄当作已完成。
- `Drop` 保留 activity 和 admission permit 给 detached repair：恢复不确定 auxiliary start/settlement，落 sampling evidence，重放 exact pending event，最后补 Cancelled End。若 fatal teardown 已撤销写 epoch，不再启动越过 final flush 的独立修复 writer；若无 Tokio runtime，记错并留下未终结 ledger。
- 普通取消、finalizer、repair 有不同 token。只有专门 `begin_finalizer_sideband` 可在普通 activity admission 关闭后进入 SessionEnd 辅助计算，普通调用者不能从环境状态继承这种权力。
- 冷恢复对未 End 的已知 sideband 补 `Cancelled: process ended before sideband reached a terminal state`。**这修复审计终态，不是恢复执行或自动重做模型请求。**

证据：[取消及计费边界](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/sideband.rs#L534-L557)、[exact retry](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/sideband.rs#L1030-L1066)、[Drop 修复与例外](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/sideband.rs#L811-L968)、[finalizer 专入口](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/sideband.rs#L92-L115)、[冷恢复](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/storage/jsonl/mod.rs#L1015-L1040)。

## 3. Behavior 与 Role：两套独立控制，两个不同生效边界

### 3.1 Role 不是 BehaviorId

`BehaviorId` 为 Normal、Clarify、Plan、Workflow、Goal；外部 Clarify ID 是 `ask`，不是 `clarify`。它是主会话协议，不向 delegated child 传播。`AgentDefinition` 则是 `.grow/agents/*.md` 的便携定义，含 prompt_composition、tool_preset、additional_tools、skills、tools/disallowed_tools、subagents 等；工具 preset 明确不含 Behavior 语义。[Behavior 定义与 ID](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/common/tool-types/src/behavior.rs#L1-L109)、[AgentDefinition 字段](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/config.rs#L433-L494)。

`PromptContext::render` 只渲染 mandatory core 和固定 primary/subagent audience；`render_role_with_renderer` 则根据 Extend/Full 放入可选 standard guidance、角色正文和 session extensions。Full 只省略可选 standard，并不会取消 mandatory/audience。Role 的变化因此不仅是名号变化，可能携带工具说明、技能和 capability catalog 的重新投影。[渲染代码](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/prompt/context.rs#L97-L155)。

Agent 切换链：接纳 Agent selection → 异步构建完整候选 → 在安全 step-control 边界 `apply_prepared_agent` → 对比 runtime_equivalent 与 rendered role（重连重复请求只 ACK）→ stage resource domain → durable `persist_agent_transition...`（身份和 role 同一 Control）→ commit resources → 替换 Agent harness/子 Agent capability 投影 → 完成 workspace/MCP/runtime 接线。关键状态未接好前保持 foreground admission fence。[候选与幂等](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/model_switch.rs#L2100-L2145)、[持久边界与替换](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/model_switch.rs#L2254-L2320)。

Role context 明确说新角色替代所有旧角色，空 role 也写显式 reset，避免 omission 让旧角色继续有效。[role transition](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/control.rs#L317-L340)。

### 3.2 Behavior 切换端到端

`SessionCommand::BehaviorChange` → `admit_behavior_selection` → 独立 control worker `drain_behavior_selections` → `apply_behavior_change_with_admission` → `BehaviorCoordinator` → durable Control → 更新 selected → 必要时取消旧协议拥有的前台 → 发布当前 mode/commands/UI terminal。快速重复请求有 revision、InFlight/Superseded 语义，不能只把它看成 `set_mode(string)`。[主循环入口](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/run_loop.rs#L1548-L1603)、[admission 与 worker](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/session_mode.rs#L542-L710)。

纯状态机的关键接口：

```rust
assess_switch(target, &BehaviorSwitchFacts, BehaviorRequestAuthority)
    -> BehaviorAvailabilityEntry
BehaviorRequestAuthority = Picker | HostCommand | GoalLifecycle
BehaviorEffect = CancelSourceForeground(BehaviorId) | Select(BehaviorId)
BehaviorChangeOutcome = Applied | InFlight | Superseded
    | ConfirmationRequired { message, remaining_ms } | Rejected { message }
```

`facts` 包括 shutdown、pending model/Agent step control、前台 Idle/Regular/Busy/HostCommand/BehaviorControl、active Goal/public Workflow/source-owned work、capability unavailable 原因。Picker、HostCommand、GoalLifecycle 的前台例外并不相同：正在 Normal/Clarify regular turn 时 Picker 可切 Plan/Workflow，GoalLifecycle 可进入 Goal；不是所有 UI 控制都能抢占。Active Goal 拒绝其他 Behavior；已有 public Workflow 阻止进入有特殊 runtime 的 Plan/Goal；离开 Workflow 时提示 run 会继续在后台，而非自动杀掉 run。[权威类型与返回](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/behavior.rs#L10-L95)、[完整 assessment](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/behavior.rs#L427-L533)。

真实应用同时持有 step-control gate、Goal transaction gate、Workflow manager lock 和 foreground admission，以同一 linearization 边界检查能力/冲突/最新 revision，再执行决定。确认窗口为 8 秒且绑定 client owner/source/target；确认不能由不可准入请求随便改动。先持久化 next snapshot/context，再发布新的内存 selection，最后释放锁并处理取消副作用。持久化失败是 fatal turn boundary；提交后 cleanup 失败也单独标记 fatal，不能回报“没有切换”掩盖已提交事实。[应用线性化](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/session_mode.rs#L1070-L1185)、[持久提交与后置取消](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/session_mode.rs#L1217-L1325)、[fatal 收敛](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/session_mode.rs#L967-L1017)。

### 3.3 “状态已改变”与“模型已看到”不是同一时刻

ControlContextLayer 不是模型 API 的 role 字段，而是 Grow 的控制投影层：AgentRole、GoalDefinition、PlanPhase、Behavior。Timeline 保留全部控制事实，但 model-facing Surface 按边界激活：

- AgentRole / GoalDefinition / PlanPhase 等当前 step 结束，避免插入 assistant tool-call 与 result 之间。
- Behavior 等整个当前 turn 结束，因为该 turn 由准入时 `turn_behavior` 拥有。
- 同一层连续控制在等待期间只激活最新一个；不同层各保留最新一个。中间控制仍是账本事实。
- Reprojection 是压缩后重投影已生效 context，可立即激活；retired layer 不得因压缩被恢复成当前指令。

这解释了为什么切 Behavior 不意味着把正在执行的工具批次即时变成新协议，也解释了为何 Role 热切换不需要把 system head 重写。属于从实现可直接推出的边界语义，并非对 LLM 遵循效果的实测保证。[分层 fold](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/timeline.rs#L6235-L6314)。

### 3.4 Plan 是 Behavior 内的协议状态，不是权限开关的别名

PlanRuntime 独立保存 Drafting/AwaitingApproval/Executing/Amending、approval_pending、artifact revision/hash、last handoff。只有 Executing 允许普通修改；submit 从 Drafting 进入 AwaitingApproval，amend 从 Executing/Amending 进入只读修订；approve 必须有 artifact hash，生成 Execute handoff；拒绝初稿回 Drafting，拒绝修订留 Amending。`approval_pending` 是可恢复 reverse approval 的传输状态，不是第五个隐含 phase。[状态及迁移](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/behavior.rs#L102-L155)、[编辑与批准](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/behavior.rs#L592-L681)。

工具 preparation 同时检查 admitted/current Behavior：public Workflow 不能闯入特殊协议；Grow 只在 Workflow Behavior 修改公共 Workflow Definition；Plan 由 `PlanEditGate` 判定拒绝、允许或请求 amendment。PlanControl 的 artifact 记录和 phase mutation 经 `commit_behavior_mutation_or_restore` 原子持久化；失败恢复旧协调器快照。审批回调使用冻结 snapshot 做 CAS，防止旧审批批准了新 artifact。[调用 gate](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/tool/preparation.rs#L587-L655)、[PlanControl 落状态](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/tool/preparation.rs#L1147-L1175)、[回滚边界](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/session_mode.rs#L1382-L1412)、[审批 CAS](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/behavior.rs#L705-L811)。

**边界结论：** Behavior 会增加宿主执行约束，但不能凭提示词授予 Agent 没有的工具能力或越过权限系统。Goal / Workflow 的 runtime 也不能通过改 Behavior 枚举自动完成或清除；它们的生命周期冲突必须明确检查。

## 4. 测试究竟证明到哪一步

本次仅审阅测试，不执行。以下是断言范围，不是覆盖率声明：

- Sideband 纯 fold：连续生命周期、最新 attempt 引用、未知字段/旧 schema 拒绝、冻结 budget、输入及 evidence 范围、结构化结果 schema。[测试](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/sideband.rs#L806-L1171)。证明格式与契约检查，不证明真实 provider 输出质量。
- Sideband runtime：evidence ACK 丢失 fail-closed、永久存储错误不无限重试、取消中止 transient retry、未 poll 请求不计费、最终准入中取消不 poll provider、Drop 补单个 Cancelled terminal。[测试](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/sideband.rs#L1273-L1628)。另有工具 capability/route/output constraint 在 Attempt 落盘前拒绝、无效 schema Result 不持久化。[测试](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/sideband.rs#L2001-L2260)。不证明 OS 进程强杀的所有窗口都已实机演练。
- Behavior：互斥、仅 Executing 可编辑、拒绝 amendment 保持只读、approval snapshot CAS、artifact/hash/feedback handoff、确认绑定 client/source/target、相同 assessment 驱动 UI 和真实准入。[基础与 CAS](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/behavior.rs#L1022-L1155)、[权威/前台/确认](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/behavior.rs#L1251-L1654)。
- Actor-level Behavior：latest-target admission、shutdown 取消不是 fatal、commit 前不改变确认 latch、regular Normal 前台进入 Plan/Workflow。[测试](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/session_mode.rs#L55-L359)。
- Timeline：Control revision 单调、多 context replay、turn 中延迟激活及每层 latest-wins；retired context 不可通过 reprojection 复活。[边界/replay](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/timeline.rs#L9409-L9859)、[retirement](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/timeline.rs#L10137-L10230)。证明投影顺序，不等于证明模型在长上下文下完全忽略历史指令。

## 5. 历史证据与未验证项

初始源码工作树是只有 1 个 commit 的 shallow checkout。随后使用补取的完整只读 Git 历史，固定 HEAD 可达 597 个 commit；以下代表提交已读取真实 diff，而非只依据提交标题。日期使用提交记录中的 +0800 日期；这里只审阅代表性机制变更，未穷举全部历史或证明最早原型。

### 5.1 代表性提交：原有机制 → 改动 → 当前语义

- **2026-08-24，Behavior 从 system-head 改写改为 Timeline Control。** [241675f725653d5f85aeddc1a70ab357a54ffcd0](https://github.com/LordCasser/grow/commit/241675f725653d5f85aeddc1a70ab357a54ffcd0) 的 `session_mode.rs` diff 删除 `sync_active_behavior_prompt`（原先 `set_behavior_instructions` → `replace_system_head`），改 `persist_control_snapshot_durably` 为 `persist_behavior_transition_durably`，并增加 foreground admission 锁覆盖 durable commit 与内存 selection。问题从“修改一个提示词字符串”变成“协议切换事实及生效顺序”，这也是当前 turn-bound 模型可见性的重要前身。该提交当时要求 idle，当前 HEAD 已增加受 authority 限制的 regular-turn 例外，不能把历史条件当现状。
- **同日，Agent authored role 独立投影。** [e6144c8ffb320ac6fc2e02cddae397bae69eb86b](https://github.com/LordCasser/grow/commit/e6144c8ffb320ac6fc2e02cddae397bae69eb86b) 的 PromptContext diff 从 stable renderer 移走 authored body，新增 `render_role`/`render_role_with_renderer`，配套 Agent role 字段和 Control projection。注意该历史 diff 只抽离 authored role，当前 HEAD 又把 standard guidance/session extensions 等放进完整 mutable role；不能声称今天的全部细分在该次提交一次成形。
- **同日，修复新 Control 坐标与 Sideband validator 的接口裂缝。** [a46ec7dc1a3620dd1917d13159cc92d44637b4c2](https://github.com/LordCasser/grow/commit/a46ec7dc1a3620dd1917d13159cc92d44637b4c2) 修改 `surface_id_exists`：从只识别 Messages items 增加 Control model-context 的 item=0，并增加 recall parent-validation 回归。这是 Role/Behavior 与 Sideband 真实耦合的历史证据：控制材料进入 Surface 后，派生计算的 provenance validator 也必须承认其合法坐标。后续 consumed-input 坐标修复见归档记录。
- **同日，冻结跨 attempt budget。** [244cbdf174de6c6257e9e68ca400219926a96054](https://github.com/LordCasser/grow/commit/244cbdf174de6c6257e9e68ca400219926a96054) 将 schema 4→5，新增 `SidebandBudgetPolicy` 到 Request，并在 accept Attempt 检查次数/输入估算/输出上限，新增 InvalidBudgetPolicy/AttemptBudgetExceeded。此前 provenance 可追踪不等于 retry envelope 已冻结；这是新增约束，不是单纯命名重构。
- **同日，明确撤掉 Sideband 工具能力。** [4d65d76e21f8dc026ea88c80175d9ca3ab5d5abc](https://github.com/LordCasser/grow/commit/4d65d76e21f8dc026ea88c80175d9ca3ab5d5abc) 在 `attempt_selected` 新增 tools/tool_choice 拒绝，先 durable Failed End 再返回错误；测试明确连 `tool_choice: Some(None)` 也拒绝，且 Attempt 不得落盘。diff 同时删除多处相关配置和 helper 中旧工具处理路径，因而“capability-free”是收窄执行面，不只是文档约定。
- **同日，冻结输出及 route 契约。** [685d00dc06c81ead5a626925967eb2fb6fad0199](https://github.com/LordCasser/grow/commit/685d00dc06c81ead5a626925967eb2fb6fad0199) schema 5→6，backend 从 String 改为 ApiBackend，增加 schema compile/result validation 及 route/output mismatch 拒绝。它把“请求说要 JSON”提升为“未满足契约的 Result 不进入 durable ledger”。
- **2026-09-17，纠正 Sideband portable history 的证据丢失。** [48dbcf24c847ecc9cbc01601f7ce463b3a9250fb](https://github.com/LordCasser/grow/commit/48dbcf24c847ecc9cbc01601f7ce463b3a9250fb) 的 session_recap diff 将“原样复用 prefix + pop trailing tool run”改为 `project_portable_history_with_reasoning`，保留完整本地工具交换及附件、丢弃不完整/歧义调用，并在预算裁剪后再次闭合工具边界。这不是重新授予 Sideband 工具能力，而是保留已发生工具工作的历史证据。原来强调 prefix KV cache 的说明也随实现移除；不能用缓存目标解释今天的全部投影策略。

以上提交均属于固定 HEAD 历史；未发现或声称这些代表提交存在完整 revert。其间发生的职责移动/收窄已在逐项说明中区分，不能仅靠 `refactor!` 标题推断无行为变化。

### 5.2 HEAD 内归档验证记录

以下记录补充后续演化，但不等同本次重跑结果，也不把目录日期冒充独立 commit 日期：

1. `2026-09-22-fix-sideband-consumed-surface-validation`：记录旧的 Sideband producer 白名单遗漏 Input::Consumed/Notification::Consumed 合法 Surface 坐标，修复为复用 canonical Surface coordinate query；附严格 reload 和 busy foreground/background child inquiry 测试记录，包含栈溢出、磁盘不足、无关 dirty-worktree 限制。[归档验证](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/openspec/changes/archive/2026-09-22-fix-sideband-consumed-surface-validation/verification.md#L3-L36)
2. `2026-09-23-account-sideband-attempts-in-session-usage`：记录按 `(sideband_id, attempt_no)` durable start/settle、ACK 后 apply、重复 no-op/冲突拒绝、恢复 open attempt 标记 usage incomplete、保持主循环 numTurns 不变。上游记载定向测试通过，但明确没调用 live provider，也未验证缺失 usage 时外部计费准确性。[归档验证](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/openspec/changes/archive/2026-09-23-account-sideband-attempts-in-session-usage/verification.md#L1-L15)
3. `2026-09-24-keep-ai-suggest-stream-in-sideband-attempt`：任务记录覆盖 stream open/SSE decode/collection 都留在已准入 provider future 中，说明 Sideband 边界还包括流式读取，而不只 HTTP 发起。[归档任务](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/openspec/changes/archive/2026-09-24-keep-ai-suggest-stream-in-sideband-attempt/tasks.md#L1-L9)

未验证：真实 provider 并发和计费行为、所有 Sideband Purpose 的生产使用覆盖、全部 ACP 客户端对控制 revision/confirmation 的兼容、Result durable 但业务未采用的所有窗口的自动补偿。静态源码足以证明这些边界被建模和检查，但不能据此宣称“所有后台任务可恢复执行”或“所有并发故障均已端到端验证”。
