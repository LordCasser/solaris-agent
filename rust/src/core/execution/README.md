# core/execution：执行编排

`execution/` 把一条已接纳输入推进到已持久化终态，并承载各 channel 的执行策略。

## 架构位置与职责边界

职责参照 [arch_example/core/execution](../../../../arch_example/core/execution/README.md)。关键边界来自该文档：

- 主驱动入口负责选取工作；每个 session 的有效主工作和其 epoch 由 session 状态管理。admission 先提交输入再通知驱动，resume 先重建原状态再请求推进。
- 策略各自独立：generation 直接采样；interactive 把一项输入纳入持续主 conversation；workflow 运行宿主 checkpoint 回调；loop 管固定节拍。它们消费 definitions 的声明，而非各自定义另一套作者 API。
- 一次 await 返回后继续操作前，按原对象和 epoch 复查，停止优先。读取和退出观察不调用驱动。

父模块声明在 [../execution.rs](../execution.rs)。策略不持有会话事实：输入、队列、conversation 历史与提交边界都在 [session](../../session/README.md)，这里只读已提交事实并在返回时交回新事实；主驱动入口（选择策略、panic 护栏、失败分流）落在 [`session/driver.rs`](../../session/driver.rs)。

## 当前功能

F1 generation、F4 interactive、F6 workflow 与 F8 loop 四条策略已落地（F5 为工具轮次加入 shared 链路），共享同一段请求冻结与派发逻辑（[../execution.rs](../execution.rs)）：

- `prepare(session, sampling, messages, specs, attribution, deadline)`：冻结请求记录（`specs` 非空时把有效工具 schema 冻结进记录，`attribution` 冻结本次采样的执行归属）并追加 `request:<ref>`、检查 execute 授权、按该 provider 解析凭证，派发前再查一次期限。采样身份由调用方给出：`channel_sampling(session)` 取 channel 级声明，workflow 的每轮取它自己的命名配置。服务侧失败与到期竞争时**期限优先**于撤权与授权不明（`expiry_first`）。
- `attribution(session, carrier, request_id, purpose)`：执行归属的唯一构造点。`Carrier::Direct` 是任何 conversation 之外的采样（generation 输入、workflow 阶段请求），`Carrier::Conversation(target, turn)` 是一条 conversation 内的采样（interactive 主 turn、调查轮、委派 child 轮、ask）。`origin` 取发起方的执行类——直接采样与 conversation 内采样都取本 session kind 的取值，委派 child 自身份发起时记 `child-<channel kind>`；`owner` 是发起该请求的业务输入，只有真的在某条 conversation 里采样时才附带它的 turn 与 `conversationKey`。直接采样因此不合成虚假 conversation。
- `dispatch(session, sampling, submission, request, secret, deadline)`：发送一次，并以本输入的协作取消作为另一个等待点；取消时返回 `Dispatch::Cancelled`，调用方不做任何收尾写入。
- `stop_text(result)`：纯文本完成合同（`length` → `truncated-output`，非 `stop` 或带 `toolCalls` → `unexpected-tool-call`）。
- [generation.rs](generation.rs)：围栏基线 + 单次采样 + 声明输出校验；派发前先登记 pending attempt（终态在同一日志 id 下补全）；终态交回 `Session::complete_input`/`fail_input`。这是 generation session 的唯一执行路径。
- [interactive.rs](interactive.rs)：turn 按"模型轮次→工具批"循环推进——循环起点先扫清已收束 turn 下残留的未配对调用；每轮把冻结历史（0 号前缀恰好一次）与当时有效工具 schema 冻结成一个请求（派发前登记 pending attempt）；纯文本完成即收束 turn，工具批按模型顺序串行执行、回执配对入史后继续下一轮（[../tool/batch.rs](../tool/batch.rs)），单独成批的 `end` 以其校验后参数作为 turn output 完成；停止信号在任一等待点生效后不做收尾写入；输入已收尾后到达的模型结果被丢弃，其批次已提交进历史的调用按收束原因闭合（配对不变式在迟到后仍成立）。每个批次带它的提交目标与完成动作（`Batch`），因此同一条工具链既完成 interactive turn 也完成 workflow 调查。
- [workflow/](workflow/README.md)：宿主程序控制的流程——每轮把最后一份检查点副本与新 [WorkflowContext](workflow/context.rs) 交给 `advance`；阶段经 `save`、终态经 `finish` 与检查点同批提交；隔离调查在同一工具链上跑到 `end` 候选。停止信号生效后不做收尾写入，未提交进度的 `advance` 以 `workflow-no-progress` 失败。调查的对话记录 id 带上所属轮的命名空间，因此 loop 各轮的同名稳定 key 是两条互不相干的对话。
- [loop/](loop/README.md)：固定间隔的一轮——轮次本身就是一条 workflow 输入，因此 `run_loop` 委托 `run_workflow`，本策略不持有定时器、时间点或停止决定（那些在 [session/loop.rs](../../session/loop.rs)）。单轮失败不就地重试：该轮的终态与它留下的调度 revision 同批提交，下一轮就是下一个固定时点。

## 文件

| 文件 | 当前功能 |
|---|---|
| [`../execution.rs`](../execution.rs) | 策略声明与共享 helper：`prepare`、`dispatch`/`Dispatch`、`expiry_first`、`stop_text`。 |
| [`generation.rs`](generation.rs) | generation 执行策略：消息组装、单次采样、输出校验与终态交回。 |
| [`interactive.rs`](interactive.rs) | interactive turn 循环：残留调用扫清、历史投影、模型轮次（pending attempt 登记）、迟到结果丢弃、工具批次派发与终态交回（end 完成 / 意外工具调用 / 停止信号分流）。 |
| [`loop.rs`](loop.rs) | loop 父模块声明：连接 `run` 并再导出 `run_loop`。因 `loop` 是 Rust 关键字，父模块以 `mod r#loop;` 声明，文件名仍是 `loop.rs`。职责见 [loop/README.md](loop/README.md)。 |
| [`loop/run.rs`](loop/run.rs) | `run_loop`：把一个定时轮委托给 `run_workflow` 驱动到持久终态（F8）。 |
| [`workflow.rs`](workflow.rs) | workflow 父模块声明：连接 context/investigation/run，导出公开句柄 `WorkflowContext` 与 `run_workflow`。职责见 [workflow/README.md](workflow/README.md)。 |
| [`workflow/context.rs`](workflow/context.rs) | `WorkflowContext`：一次 `advance` 的受限句柄（request/investigate/save/finish/tool_facts/read_tool_value）。 |
| [`workflow/investigation.rs`](workflow/investigation.rs) | 隔离调查：创建/复用对话、工具循环、普通文本反馈与候选提交。 |
| [`workflow/run.rs`](workflow/run.rs) | `advance` 推进循环：检查点副本、停止优先、无进度保护。 |

## 共同合同

- [根 openspec](../../../../openspec/) · [generation-channel](../../../../openspec/specs/generation-channel/spec.md) · [interactive-channel](../../../../openspec/specs/interactive-channel/spec.md) · [workflow-channel](../../../../openspec/specs/workflow-channel/spec.md)

[上一级](../README.md)