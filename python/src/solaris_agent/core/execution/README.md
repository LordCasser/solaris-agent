# execution:执行编排

**用途**:各 channel 的执行策略:按已提交事实组装请求、执行模型 attempt、把结果交回 session 提交终态。

**架构位置与职责边界**:执行策略是 session 驱动任务调用的循环体:generation 为单次生成,interactive 为主 turn 推进,workflow 为检查点阶段循环与隔离调查,loop 为按固定时间点接纳的单轮(复用 workflow);请求冻结在 [core/model](../model/README.md),消息组装在 [core/context](../context/README.md),turn/队列事实归 session 与 [core/conversation](../conversation/README.md)。职责详情见 [arch_example/core/execution](../../../../../arch_example/core/execution/README.md)。

**当前功能**(F1-F8、F10-2a、S3):

所有业务持久批经 carrier 的 `append` 交 root `Session.append` 协调,再沿原调用点镜像与发布;core 不导入 session,Journal 仍仅提供物理日志。interactive/workflow 的冻结 request、attempt 和 compaction 标记/采用批都各自同批推进一个 timeline node,不自行申请安全点;generation/loop 原样提交。载体接口的调查和 child 委托见 [workflow](workflow/README.md) 与 [delegation](../conversation/delegation/README.md)。

- `generation.run_generation(session, submission, record)`:单次输入闭环——组装 messages、冻结 request 记录(采样上限取目录模型上限的较小值,`origin=generation`、`purpose=answer`、`owner` 为本输入)、执行授权检查、凭证解析、派发前期限与最小上下文预算检查(`exceeds_context` → failed/`context-budget`,不派发)、发送前登记 pending attempt、单 attempt(等待期期限与协作取消)、no-tool/截断/read_output 校验、authorization-unavailable→blocked 映射,终态经 Session 方法提交;attempt 以同一 journal id 由 pending 补全为成功/失败(取消已生效时不再写入)。generation 请求不冻结任何工具。
- `interactive.run_turn(session, submission, record)`:主 turn 的多轮循环——开跑前先经 `stage_stranded_closures` 闭合挂在已闭合 turn 下仍 running 的调用(P0-2 遗留形态救援,保证历史配对不变量);每轮先经委派轮前钩子(恢复挂起的 observe 等待、消费已接纳内部消息,F7)再冻结当前分支的已授权模型 History(前缀一次,仅目标 conversation,采用摘要只替换模型投影)+ channel 有效工具 schema(含声明 delegation 时的协调系统工具)为一个 request,同样的期限/预算检查与 pending attempt 登记;模型结果交回时先复查输入是否已收束(P0-A:停止/终态已落 → 迟到结果整体丢弃,经 `close_late_result` 等价收尾,已入史的 toolCalls 闭合为未执行)——无工具完成走 `stop_text` 闭合;带 toolCalls 的结果交 [core/tool](../tool/README.md) 的 `run_batch` 串行执行(回执入历史后继续下一轮,每轮前核对输入未被停止收束;进 batch 前的复查不解除授权窗口,批次对每个调用在派发前再复查一次,P0-C,见 [core/tool](../tool/README.md)),standalone `end` 以校验后的 end 参数作为 turn output 完成收束;完成与 end 收束前先经 `ready_to_finish`——消费已接纳消息(有则由下一轮重判)并等待本 turn 全部委派 child 终态([core/conversation/delegation](../conversation/delegation/README.md));未声明工具的 channel 收到 toolCalls → failed/unexpected-tool-call;授权不明/工具预算超限沿用 fail_or_block(blocked / failed/tool-limit)。
- `round.run_round(carrier, source, entry, record, specs, handle, fail)`:一个冻结模型轮次的共享机制——请求冻结(两轴归属按载体判定:`origin` 取执行类 `interactive-turn` / `investigation`(loop 轮次为 `loop-round`)/ `child-<kind>`,`purpose=answer` 因为是本轮主回答采样,owner 取业务输入 + 本对话与 turn)、执行授权、凭证解析、期限检查、派发前一次阻塞压缩(F10-2a,`compaction.compact_before_dispatch`)、压缩后重估超限 → `context-budget`、pending attempt 登记、单 attempt 与失败映射(经 `fail(code)` 回调由调用方保留各自终态语义);`carrier` 是对话载体(interactive 的 Session 主 conversation、workflow 的调查载体或 F7 委派 child 载体),`source` 提供模型键与采样上限(channel 或 workflow/delegation 配置)。
- `workflow`(包):F6 workflow 执行——检查点阶段循环、`WorkflowContext` 公开句柄、隔离调查 conversation 复用 F5 工具全链路(见 [workflow/README](workflow/README.md))。
- `loop`(包):F8 loop 执行——一轮就是一个 workflow 输入,`run_loop` 委托 `run_workflow`;调度推进与轮次终态同批提交,session 侧据调度状态重算唯一定时器(见 [loop/README](loop/README.md) 与 [session](../../session/README.md))。
- 共享 helper:`resolve_secret(provider, carrier)`(按 provider 解析宿主凭证)、`stop_text`(无工具完成 contract)、`fail_or_block`(授权不明落 blocked,其余落 failed)、`register_attempt`(发送前登记 pending attempt,停止已生效时不派发)、`started_at`(attempt 起始戳)、`request_attribution(kind, record, conversation=None)`(冻结请求的执行归属 **origin 轴**:取执行类——通道 kind 自身的值 generation/interactive-turn/investigation/loop-round,委派 child 对话取 `child-<kind>`;并给出 `owner`——发起采样的业务输入 requestId,采样在某个 turn/conversation 内进行时附带该 turn 与 conversation 记录键,直接采样没有这两项。采样角色 `purpose` 不由本 helper 判定,由各调用点在 `build_request` 时声明:主回答 `answer`、压缩摘要 `summary`、ask `ask`)。
- `compaction.compact_before_dispatch(carrier, source, entry, record, frozen, secret, history)`(F10-2a):一个准备位置的**一次**阻塞压缩,消费 round 本次已授权的 `history`(同快照原文、模型投影、已采用记录),返回实际要派发的 `(requestRef, request)`。选区与 closed-turn 判定来自该固定快照;稀疏物理范围由 context 规则层处理,滚动摘要使用上一采用块和新增原文,采用新 replacement 不改旧冻结请求。`P < B` 原样返回不写记录;只有会话轮次(origin 为 `interactive-turn`/`investigation`/`loop-round`)、超预算且未带 `compactionAttempted` 才进入压缩:按已终结 turn 集合选最老闭合区间 → 冻结无工具摘要请求(该请求 `purpose=summary`,origin 与 owner 承源请求) → **同批**提交标记、`compaction:<源>` 与新摘要请求(采样之前,所以位置只压缩一次、摘要请求不再触发)→ 摘要最多两次尝试(失败重试,不合格不重试)→ 采用校验通过且整块重估 `P' < B` 时同批写 `replacement` 与替换请求。任何一步不成立都放弃压缩并让原请求照旧走派发前检查(`context-budget`),主流程不失败。替换块在保留前缀/尾部之间插入带来源说明的摘要,并按原顺序保留覆盖范围内用户输入原文。**已知边界(2026-11-03 用户裁决方向:step 闭合统一,非 kind 特判)**:`closed_range` 只覆盖已终结 turn(F10-1 合同),而调查与 loop 轮次在一次 turn 内累积全部历史、当前 turn 尚未终结,因此目前只有 interactive 主 conversation(跨输入累积多个 turn)实际会走到压缩。裁决:workflow/loop 底层与 interactive 共用同一套 turn(episode)/step(模型轮)边界概念,压缩随之一致——待落地的统一能力是 **step 闭合**(episode 内已完成的模型轮在其后续轮派发时即为已闭合边界,三 kind 同一规则),不建压缩专用的调查闭合口径。

**文件**

- `__init__.py`:包入口,再导出四个执行策略与 `WorkflowContext`。
- `generation.py`:generation 执行策略与共享 helper。
- `compaction.py`:阻塞压缩的触发与采用提交(预算判定、选区、摘要采样、同批提交 compaction 记录);读路径投影与恢复续做不在本文件。
- `interactive.py`:interactive 主 turn 执行策略。
- `round.py`:主 turn 与调查共用的单轮模型请求机制;先固定并授权 carrier 的 History,把同一份原文/投影交给 `compaction.compact_before_dispatch`,read 不明沿原 fail 回调落 blocked。
- `workflow/`:workflow 执行策略包([README](workflow/README.md))。
- `loop/`:loop 单轮执行入口([README](loop/README.md))。

**共同合同**:[根 openspec](../../../../../openspec/) · [session-service](../../../../../openspec/specs/session-service/spec.md) · [generation-channel](../../../../../openspec/specs/generation-channel/spec.md) · [interactive-channel](../../../../../openspec/specs/interactive-channel/spec.md) · [workflow-channel](../../../../../openspec/specs/workflow-channel/spec.md) · [loop-channel](../../../../../openspec/specs/loop-channel/spec.md) · [conversation-delegation](../../../../../openspec/specs/conversation-delegation/spec.md)
