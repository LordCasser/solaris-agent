# `core/execution/` — 模型派发、阻塞压缩编排与通道执行策略

`core/execution/` 是会话主工作的执行编排层：提供统一的模型派发管道（`dispatchAttempt`）、已闭合步阻塞上下文压缩编排（`compaction`）、整棵输入树与单对话双层调用配额核算（`treeQuota`），并通过子模块驱动 `interactive`、`workflow` 与 `loop` 的完整生命周期（`generation` 的单次执行由 [session/generation.ts](../../session/generation.ts) 直接调用本模块的 `dispatchAttempt` 完成）。

## 架构位置与职责边界

本模块位于 [session/](../../session/README.md) 之下、[core/conversation/](../conversation/README.md)、[core/model/](../model/README.md) 与 [core/tool/](../tool/README.md) 之上：

- **模型派发窗口**：执行策略以冻结的完整模型 key 校验绑定与当前执行权，再解析所选 Provider 的凭证。`dispatchAttempt` 在当前读取权复核后、登记 `pending` attempt 前核对实际出向输入，包含从会话快照附加的技能正文。实验普通 answer 完成登记、执行权复核和出站投影后，在进入协议前再按原冻结请求复核来源读权。停止和期限优先，读权被撤回时按本次 attempt 收尾。冻结窗口、输出预留和余量在恢复时继续生效。摘要、workflow 直接请求和内部 `ask` 的派发入口使用相同预算规则。
- **发送屏障重试**：实验的普通 answer 已冻结 `scheduling.barrier`，首次进入协议发送后收到可重试的 `transport` 时，最多用下一 attempt 序号重发同一 `requestRef` 和冻结载荷一次。失败及已观测用量落在原 attempt。重发仍检查原额度、当前读权与执行权、停止、打断和确认窗口；屏障放行沿用原传输确认事实。
- **单次阻塞压缩**：实际出向估值达到可用窗口 $B$ 或收到 `context-overflow` 时，对话回答在当前授权下进入一次闭合步摘要和原子替换。摘要及替换按各自出向输入估算。技能投影改变预算裁决时，先核对当前来源权限。压缩不可用或替换仍超预算时以 `context-budget` 收尾。参见[共同技能预算设计](../../../../openspec/changes/bind-model-execution/design.md#技能预算)。

## 文件与子模块说明

| 文件或子目录 | 功能说明 |
|---|---|
| [dispatch.ts](dispatch.ts) | 实现 `dispatchAttempt(source, policy)`、`AttemptDispatch` 与 `FailurePolicy`：封装派发前配额与来源授权窗口、`pending` attempt 落盘、每次实际发送的 `runAttempt`、发送屏障重试、上下文溢出自动转阻塞压缩（`recoverOverflow`）以及失败诊断传递。可选 `onTransportConfirmed(requestRef, attempt)` 在传输证据成立时同步调用一次，不是本地 `started`。可选 `schedulingSignal` 在活 attempt 上把 `ServiceError` 原因交给 `fail`，不走用户取消；原 signal 与 deadline 仍优先。实验中的普通 answer 成功时，仅当结果通过 `isAdoptableSchedulingReply` 才在同一条成功记录上写 `schedulingAccepted: true`；未开实验、失败或其他 purpose 不写该字段。主 answer 失效后返回 `null`，其旧响应不能进入工具批 |
| [compaction.ts](compaction.ts) | 实现阻塞上下文压缩的执行编排：触发条件判断、同一冻结模型绑定下的摘要请求与至多 2 次 attempt 采样、五节结构校验、采用前来源读取权复核、替换请求（`replacement`）原子提交，以及中断后摘要是否还需采样（`willResendSummary`）和已采用替换请求的恢复续行（`adoptedContinuations`/`continuationState`）。首次采用把系统 `recall` 与所需 `read_artifact` 和固定用法提示写入替换请求，并继承源 answer 已冻结的普通工具、延迟准入和 `Deferred tools:` 说明；不重搜，也不用腾出的空间补回落选项。仍须满足原来的 `P < B`；摘要请求本身不带工具。空闲手动压缩复用 `sampleSummary` 的授权窗口、停止检查和两次 attempt 上限 |
| [treeQuota.ts](treeQuota.ts) | 实现双层配额核算：`commitModelRequest` 与 `admitToolBatch` 核算整棵外部输入树共享的 `configuration.limits.maxModelCalls`/`maxToolCalls`（含 `answer`/`summary`/`ask`/`recall`）；`takeModelCall` 核算单个对话自身的通道级 `maxModelCalls`；`remainingSharedModelCalls` 与 `remainingConversationModelCalls` 供召回辅助合成做策略预检 |
| [interactive/](interactive/README.md) | 持续主对话的 `Turn` 推进策略（模型请求 ⇄ 工具批次循环、`steer` 主步认领、无工具的最终助手正文收束） |
| [workflow/](workflow/README.md) | 程序受控的多阶段工作流执行策略（`WorkflowContext`、稳定 `key` 直接请求、隔离阶段调查、同阶段多调查并行与遗漏 `end` 纠正） |
| [loop/](loop/README.md) | 固定间隔周期执行策略（将每个定时触发点生成的独立轮次交由 `workflow` 引擎驱动） |
