# core/model：模型请求生命周期

`core/model/` 固定一次逻辑模型操作的身份与 payload（request），并记录真实调用尝试（attempt）。

## 架构位置与职责边界

职责参照 [arch_example/core/model](../../../../arch_example/core/model/README.md)。边界：重试不换逻辑 request、不刷新原期限；协议只发送一次，禁止隐藏重发绕过 attempt 计量；凭证解析与 execute 授权在 [session](../../session/README.md) 执行层。

父模块声明在 [../model.rs](../model.rs)，本目录不含 `mod.rs`。

## 当前功能

F1 最小子集加 F3 的有界等待、F5 的工具 schema 冻结与 F6 的按配置采样身份：

- `Sampling { model, max_output_tokens, entry, provider }` 是一次请求的采样身份与目录绑定：generation/interactive 取 channel 级声明，workflow 的每条直接请求与调查取它自己的命名配置（含该配置的 provider，因此凭证也按配置解析）。
- `build_request(sampling, messages, specs, attribution)` 冻结 request 记录（目录 model 身份、`wireModel`（缺省取目录 id）、`maxOutputTokens`（缺省取目录模型上限）、执行归属 `origin`/`purpose`/`owner`、messages、`frozenAt`；
  - `specs` 非空时另冻结 `tools` 为本次请求的有效工具 schema——模型不能执行它从未收到的工具）并返回唯一引用；记录即重试身份。
- `Attribution { origin, purpose, owner }` 是随之冻结的执行归属，三条轴正交且由执行层按实际调用点给出：
  - `origin` 是哪类执行发起本次采样（`interactive-turn`/`investigation`/`generation`/`loop-round`，委派 child 自身份发起时为 `child-<kind>`），
  - `Purpose` 是本次采样的角色（`answer` 主回答、`ask` 一次问答、`summary` 阻塞压缩摘要），
  - `owner` 是发起该请求的业务输入（`submissionId` 必有，在 conversation 内采样时附带该对话的 `turnId` 与 `conversationKey`）。
  - 记录本身不推断执行类、不合成 owner——直接采样没有 turn 与 conversation 键。
  - 取值口径的唯一实现在 `core/execution.rs` 的 `attribution(session, Carrier, request_id, purpose)`。
- `selection.rs` 把输入已固定的选择换成这次请求的采样身份与消息面：
  - 目录模型条目、输出额度、普通工具名、`skill:<id>` 来源，以及 `main`/`generate` 的预设系统前缀。
  - 没有 `selection` 的旧输入保持调用方原来的绑定；`build_request` 本身仍不读 session 配置，派发端拿 `Selected::sampling` 构造 `Sampling`，损坏的选择形状为 `corrupt-session`。
- `run_attempt(protocol, provider, request, secret, deadline, observations)` 用冻结 payload（含冻结的 `tools`，如无则不带该键）经注入协议发送恰好一次并取 `result` 事件；独立 usage 和 result 上的五字段计量按字段覆盖，`finalFields` 按集合累计，省略保留，业务成功不推断确认。
  - result 的 text 必须为字符串、stop 必须已知；blocks 仅缺字段时由非空 text 合成单个 text block（空 text 为 []），显式 blocks 必须是仅含 type/text 两键的 text/reasoning 字符串块数组，且 text 块顺序拼接等于 text，否则为不可重试的 `invalid-stream`。
  - 验证返回独立 canonical blocks，保留空块、相邻同类块与原顺序，不从 delta 拼正文。
  - 已声明的期限约束等待：到期即停止消费（流被丢弃，远端连接随之关闭）并以 `deadline` 结算。
- `succeeded_attempt` / `failed_attempt` 构造持久 attempt 记录（number=1、状态、完整独立 clone 的 text/blocks/stop 或错误 code、可选 `startedAt`、`finishedAt`）；
  - 成功 helper 依赖协议边界已验证结果，仅为缺 blocks 的 helper 输入按真实 text 合成；
  - `pending_attempt` 在派发前登记 `pending` 记录，终态在同一个日志 id 下补全——调用中途崩溃留下真实事实而不是不可见的模型调用；
  - `stopped_unknown_attempt` 把被取消/关闭放弃的 pending attempt 的结果记为 `stop-unknown`。
- `public_diagnostics(details)` 是失败诊断落盘的唯一门：
  - 只接受 `{"upstream":{"type":<受控 token>}}`——一个键的 `upstream`、其内只有一个 `type`，值匹配 `^[A-Za-z0-9_.:-]{1,64}$`。
  - 其它键集、其它字段类型、空块与私有协议形状（例如 2xx 非 SSE 的 `{status, code?}`）都整体返回 `None`，记录保持原来的 `{code}` 形状，也不写空对象；拒绝而不是修补，因为被这层改写过的诊断就不再是上游说的那句话。
  - `failed_attempt(code, started_at, details)` 把这份过滤结果写在 `error.details`，与 `code` 并列；没有诊断时不写该键。
  - 上游散文不进入持久事实：网关可能把请求正文回显进 `error.message`，512 字节截断不是脱敏，分类也从不读它（见 [llm/README](../../llm/README.md)）。
  - 受控 token 结构上不携带会话材料，所以 [session/inputs](../../session/inputs.rs) 的材料判据对同一形状不问 `read` 权。
  - 持久过的 details 原样通过门，恢复因此可以按记录重放它。
  - `retryable` 不进记录：它由公开投影按 `code` 派生（见 [core/surface/README](../surface/README.md)）。

- S4 的 `Purpose::Summary` 沿原回答的 origin/owner 与采样绑定冻结，执行消费者补私有 `summaryFor` 引用且不开放工具；摘要最多两个 attempt，由执行层在现有记录 helper 结果上写编号 1/2，不改变通用单次发送 helper。
- 源请求的 `compactionAttempted`、replacement 的 `replaces` 与采用批都归 [`execution/compaction.rs`](../execution/compaction.rs)，模型层不持压缩状态。
- S4 同时在共享 [`execution.rs::dispatch`](../execution.rs) 补齐严格输入预算门槛，使用冻结输出上限与目录窗口估算所有实际派发，超预算为 `context-budget` 且不调用协议；`run_attempt` 本身仍只承担一次发送与有界等待。

- F11 写侧：
  - `SessionState` 持按 `(requestRef, number)` 绑定的本进程 pending 观测句柄表，模型层仅持一个 `Arc<Mutex<Observation>>`。
  - 流事件只取观测短锁，不调用 Session；RAII 在成功、错误、期限、取消及外层 future drop 时只撤销真实 dispatch 的 active 状态。
  - 原成功／失败／`stop-unknown`／直接 request 缓存批在 state→observation 锁序下冻结并合并观测，append 成功后句柄 seal——未被保留的移出注册表，settle 保留的 conversation answer 草稿由原注册表继续持有到同 ref 消息提交或失效批丢弃（见 [session/README](../../session/README.md)）；拒写保留原 pending 和观测。
  - 空计量不新增键，已持久终态不被迟到流或调用方改写。
  - delta chunk 在同一句柄上折叠真实预览：`observe_delta` 记 kind、`blockIndex`、chunk 文本与 attempt 内从 1 起的序号，缺 `blockIndex` 只合并连续同 kind 块、切换 kind 开新块，非法已知字段沿原 `invalid-stream` 失败语义；
  - 折叠成功返回的本地唤醒由调用方在**释放观测锁之后**触发——唤醒取不到 state 锁即静默丢弃，模型流永不阻塞（observation 锁不得反向取得 state 锁）。
  - sealed 与 discarded 句柄忽略迟到 chunk：迟到流既不改写冻结计量，也不复活已丢弃的草稿。
  - 用量读取仍只消费 Journal，运行态不是第二份计量账本。
  - 真实入口及故障验证见 [`tests/modelobs.rs`](../../../tests/modelobs.rs) 和 `observation.rs` 的单元测试。

- F11 原请求预算随 `build_request` 的原 request 同批冻结为私有 `contextBudget:{contextTokens,estimatedInputTokens,reservedOutputTokens,headroomTokens}`。
- 窗口取原 entry（不存在为 null），输出预留取已经 min 后的实际 `maxOutputTokens`，headroom 固定0；E 只调用 `llm/chat_completions::estimate_input_tokens`，按实际 messages/tools 的 provider wire JSON UTF-8 字节数除3向上取整，不使用 usage。
- record、messages、schema 与 entry 之后的改动不改变已冻结值。
- 元数据不进入 `run_attempt` 白名单组装的 Protocol payload，也不改变预算检查或压缩阈值。
- summary 自己 build；source 的 `compactionAttempted` 标记保原 basis；`reestimate_budget` 只给新 replacement 按改后的 messages 和原 tools 重算 E，沿原 W/O/H，不从新目录取值。
- 缺 basis 的旧 request 不补写、不在冷开或读取重估。
- 真实冻结入口、压缩重试、首批拒写及冷开证据见 [`tests/request_budget_snapshot.rs`](../../../tests/request_budget_snapshot.rs)；
- 公开读取已由 `Session::context` 接上（基础 metadata read，见 [`session/context.rs`](../../session/context.rs) 与 [`tests/session_context.rs`](../../../tests/session_context.rs)）。

- F11 响应 blocks 写侧由 `attempt.rs` 在协议边界验证，并随原 succeeded attempt 保存，供 Session 后续在原提交批采用 request.result；本项不建立 `responseRef` 或公开 response 读取。
- 真实 `AgentServer`/Session 的混合 reasoning/text、Unicode/转义、空块/相邻块、`reasoning-only`、缺省合成、非法结构与正文不一致、原 pending→failed 的计量保留及冷开零派发见 [`tests/attempt_response_blocks.rs`](../../../tests/attempt_response_blocks.rs)。

未实现：主回答重试（单 attempt，失败即终态）、许可池。

## 文件

文件 | 当前功能

- [`request.rs`](request.rs)
  - `Sampling` 采样身份、`Attribution`/`Purpose` 执行归属与 `build_request`：
  - 解析采样上限并冻结 request 记录（含归属三字段、可选工具 schema 和四值 `contextBudget`）、生成唯一引用；`reestimate_budget` 仅对新 replacement 保原 W/O/H 重估实际 payload E，无 basis 时不补。
- [`selection.rs`](selection.rs)
  - `selector_of`/`apply` 把输入已固定的 `selection` 换成采样身份与消息面（目录模型条目、输出额度、`main`/`generate` 预设前缀），`selected_tools`/`narrow` 固定普通工具面，`skill_sources`/`attach_sources` 给出 `skill:<id>` 来源且不插入消息前缀；旧输入保持调用方绑定，损坏形状 `corrupt-session`。
- [`skill_text.rs`](skill_text.rs)
  - `authorize_request_read` 按当前 `read` 检查冻结请求自己的**整份** `sources`（不只 `skill:<id>`，缺字段即空集，坏形状 `corrupt-session`）；`authorize_saved_skills` 仍只服务 response/preview 的技能来源读取，问的是冻结请求上的 `skill:<id>` 而不是当前 knowledge。
  - `outbound` 只把快照正文附到协议副本末尾，不回写冻结 request、不进入上下文估算、也不再重复授权。
  - 条数与撤权见 [`tests/knowledge_prefix_sources.rs`](../../../tests/knowledge_prefix_sources.rs)。
- [`attempt.rs`](attempt.rs)
  - `run_attempt` 单次发送、usage/result 观测、delta 在实际协议消费点折入观测句柄并在释放观测锁后触发非阻塞本地唤醒、canonical 有序 blocks 校验、`pending_attempt` 派发前登记、`succeeded_attempt` 完整 clone 正文 blocks 与失败/停止记录构造；计量由 Session 原提交批冻结合并。
- [`observation.rs`](observation.rs)
  - 单 attempt 五字段覆盖、逐字段最终确认集合、短锁句柄、dispatch drop 守卫、delta 折叠（缺 `blockIndex` 只合并连续同 kind 块、显式续写最后一块、非法已知字段 `invalid-stream`、sealed/discarded 忽略迟到）、预览块与末 chunk 载荷、丢弃/保留标志与 `bind_preview` 本地唤醒；
  - 单元测试覆盖省略/未知、非法值原子拒绝、真实 Journal 拒写、冻结后迟到事件、编号隔离及合并规则/迟到流不可复活。

## 共同合同

- [根 openspec](../../../../openspec/) · [generation-channel](../../../../openspec/specs/generation-channel/spec.md)（有界模型恢复的期限部分与执行层预算检查已实现；主回答重试未实现）· [usage-statistics](../../../../openspec/specs/usage-statistics/spec.md)

[上一级](../README.md)