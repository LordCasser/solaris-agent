# core/model：模型请求生命周期

`core/model/` 固定一次逻辑模型操作的身份与 payload（request），并记录真实调用尝试（attempt）。

## 架构位置与职责边界

职责参照 [arch_example/core/model](../../../../arch_example/core/model/README.md)。边界：重试不换逻辑 request、不刷新原期限；协议只发送一次，禁止隐藏重发绕过 attempt 计量；凭证解析与 execute 授权在 [session](../../session/README.md) 执行层。

父模块声明在 [../model.rs](../model.rs)，本目录不含 `mod.rs`。

## 当前功能

F1 最小子集加 F3 的有界等待、F5 的工具 schema 冻结与 F6 的按配置采样身份：

- `Sampling { model, max_output_tokens, entry, provider }` 是一次请求的采样身份与目录绑定：generation/interactive 取 channel 级声明，workflow 的每条直接请求与调查取它自己的命名配置（含该配置的 provider，因此凭证也按配置解析）。
- `build_request(sampling, messages, specs, attribution)` 冻结 request 记录（目录 model 身份、wireModel（缺省取目录 id）、maxOutputTokens（缺省取目录模型上限）、执行归属 `origin`/`purpose`/`owner`、messages、frozenAt；`specs` 非空时另冻结 `tools` 为本次请求的有效工具 schema——模型不能执行它从未收到的工具）并返回唯一引用；记录即重试身份。
- `Attribution { origin, purpose, owner }` 是随之冻结的执行归属，三条轴正交且由执行层按实际调用点给出：`origin` 是哪类执行发起本次采样（`interactive-turn`/`investigation`/`generation`/`loop-round`，委派 child 自身份发起时为 `child-<kind>`），`Purpose` 是本次采样的角色（`answer` 主回答、`ask` 一次问答、`summary` 阻塞压缩摘要），`owner` 是发起该请求的业务输入（`submissionId` 必有，在 conversation 内采样时附带该对话的 `turnId` 与 `conversationKey`）。记录本身不推断执行类、不合成 owner——直接采样没有 turn 与 conversation 键。取值口径的唯一实现在 `core/execution.rs` 的 `attribution(session, Carrier, request_id, purpose)`。
- `run_attempt(protocol, provider, request, secret, deadline)` 用冻结 payload（含冻结的 `tools`，如无则不带该键）经注入协议发送恰好一次并取 `result` 事件；delta/usage 事件被消费但不投影。result 缺文本或停止原因未知即 `invalid-stream`。已声明的期限约束等待：到期即停止消费（流被丢弃，远端连接随之关闭）并以 `deadline` 结算。
- `succeeded_attempt` / `failed_attempt` 构造持久 attempt 记录（number=1、状态、文本/停止或错误 code、可选 startedAt、finishedAt）；`pending_attempt` 在派发前登记 `pending` 记录，终态在同一个日志 id 下补全——调用中途崩溃留下真实事实而不是不可见的模型调用；`stopped_unknown_attempt` 把被取消/关闭放弃的 pending attempt 的结果记为 `stop-unknown`。

S4 的 `Purpose::Summary` 沿原回答的 origin/owner 与采样绑定冻结，执行消费者补私有 `summaryFor` 引用且不开放工具；摘要最多两个 attempt，由执行层在现有记录 helper 结果上写编号 1/2，不改变通用单次发送 helper。源请求的 `compactionAttempted`、replacement 的 `replaces` 与采用批都归 [`execution/compaction.rs`](../execution/compaction.rs)，模型层不持压缩状态。S4 同时在共享 [`execution.rs::dispatch`](../execution.rs) 补齐严格输入预算门槛，使用冻结输出上限与目录窗口估算所有实际派发，超预算为 `context-budget` 且不调用协议；`run_attempt` 本身仍只承担一次发送与有界等待。

未实现：主回答重试（单 attempt，失败即终态）、许可池、usage 确认。

## 文件

| 文件 | 当前功能 |
|---|---|
| [`request.rs`](request.rs) | `Sampling` 采样身份、`Attribution`/`Purpose` 执行归属与 `build_request`：解析采样上限并冻结 request 记录（含归属三字段与可选工具 schema）、生成唯一引用。 |
| [`attempt.rs`](attempt.rs) | `run_attempt` 单次发送与 result 校验、`pending_attempt` 派发前登记、`succeeded_attempt`/`failed_attempt`/`stopped_unknown_attempt` 记录构造。 |

## 共同合同

- [根 openspec](../../../../openspec/) · [generation-channel](../../../../openspec/specs/generation-channel/spec.md)（有界模型恢复的期限部分与执行层预算检查已实现；主回答重试未实现）· [usage-statistics](../../../../openspec/specs/usage-statistics/spec.md)

[上一级](../README.md)