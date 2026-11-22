# `core/execution/` — 模型派发、阻塞压缩编排与通道执行策略

`core/execution/` 负责将已接纳的业务输入推进至持久化终态：提供统一的请求冻结与模型派发管道（`prepare` / `dispatch`）、调用期资格守卫（`Qualification`）、已闭合步阻塞上下文压缩编排（`compaction`）、双层调用配额核算（`tree_quota`），以及 `generation`、`interactive`、[workflow/](workflow/README.md) 与 [loop/](loop/README.md) 四类通道的执行策略。

## 架构位置与职责边界

本目录的父模块声明位于 [../execution.rs](../execution.rs)。本模块位于 [session/](../../session/README.md) 之下、[core/conversation/](../conversation/README.md)、[core/model/](../model/README.md) 与 [core/tool/](../tool/README.md) 之上：

- **统一请求准备与派发窗口**：`prepare` 与 `dispatch` 在锁外依次执行配额核验、请求冻结（记录 `historySource` 与 `contextBudget`）、带完整模型 key 的 `execute` 权限检查、所选 Provider 的凭证解析、冻结历史与请求材料来源（`sources`）最终 `read` 复核、`pending` attempt 登记与单次协议流消费。未注入协议时这一次消费走内置 Chat，并带上所选目录项；注入协议仍走 `Protocol::stream`。只有 interactive 主回答会按当次 `ContextHistory.records` 写入可选 `submitterInputId`；主输入没有可信提交者时不扫描其他输入。压缩替换克隆整份请求，该引用随替换保留。
- **调用期资格守卫（`qualification.rs`）**：定义 `Qualification` 与 `Permit` trait，使 `workflow` 的 `advance` 调用期及其创建的调查、委派子孙对话共享不可篡改的撤销门，防止已退出的旧调用期异步回调产生迟到派发或污染检查点。

## 文件与子模块说明

| 文件或子目录 | 功能说明 |
|---|---|
| [../execution.rs](../execution.rs) | 父模块声明与共享入口：实现 `attribution`（三轴归属构造）、`prepare`/`prepare_qualified`（含延迟工具按实际出向投影 `P < B` 试放完整 Schema、状态说明冻结与进程内钉住）、`dispatch`（含局部打断 `ATTEMPT_INTERRUPTED` 映射为 `Dispatch::Cancelled`）、`channel_sampling`、`expiry_first` 与 `stop_text` |
| [qualification.rs](qualification.rs) | 定义 `Qualification` 与 `Permit` trait，实现 `prepare_qualified` 与 `dispatch_qualified` 撤销门封装 |
| [tree_quota.rs](tree_quota.rs) | 实现双层配额核算：整棵外部输入树共享的 `selection` `maxModelCalls`/`maxToolCalls` 与非主对话自身的通道级 `maxModelCalls`（`take_model_call`，计入 `answer`/`summary`/`ask`/`recall`；`conversation:main` 只使用共享树额度 `model-call-limit`），并提供 `remaining_shared_model_calls` 与 `remaining_conversation_model_calls` 供召回辅助合成做保留两份额度的策略预检 |
| [compaction.rs](compaction.rs) | 实现闭合步选区、沿源请求原绑定冻结摘要（新摘要传入当前快照记录过滤系统 `recall` 并冻结 `summaryMaterialVersion = 1`）、至多两次摘要 attempt、五节结构校验和替换请求原子提交。首次及恢复采用均在替换请求中继承源请求已冻结的直接/延迟工具表、`discoverableTools`/`admittedTools` 与 `Deferred tools:` 状态说明（不重搜不扩充），并原子写入系统 `recall`、所需 `read_artifact`、固定用法提示与可选 `recallSynthesis: true`，共同计入原 `P < B` 预算；摘要请求始终无工具。`answered_later`/`superseded` 同时识别同对话后续 `answer`、已提交 `assistant` 消息、同轮打断 `interrupt:` 决定与 `purpose = "recall"` 请求。只有加入技能正文才达到同一冻结预算时，才在本地触发压缩或预算拒绝前提前复核整份请求来源，停止和原期限优先于授权结果。常规压缩与 provider 溢出沿用先提交摘要起始记录、再在派发窗口复核来源的顺序。恢复枚举仍可能发送的摘要请求，并在为中断的摘要重新取凭证前校验冻结绑定；`saved_candidate_in` 还原已提交摘要候选（含空闲手动压缩登记的 `summaryHadToolCalls` 拒绝标记）。 |
| [generation.rs](generation.rs) | 实现 `generation` 单次无工具生成策略：消息组装、派发前按完整模型 key 二次 `execute` 复核、`read_output` 校验与终态提交。续发按原请求绑定解析 Provider 后再取凭证。 |
| [interactive.rs](interactive.rs) | 实现 `interactive` 主对话 `Turn` 循环与打断续采恢复（`resume_round`）：主步边界先消费子来信再合并认领 `steer` 与 `pending` 打断、历史投影、模型采样、迟到结果三道门隔离、工具候选私存还原（`encode_candidates`/`restore_candidates`，超限参数经 `argumentsMarker` 落盘，恢复零重采样）、工具批次调度与完成门复核。主轮工具面省略 `end`，只以无工具的正常助手回复完成；已采用压缩块的后续主回答按需补上系统 `recall` 与 `read_artifact`；若有效工具集与通道 `deferred_tools` 交集非空，在冻结回答请求上隐藏延迟工具 Schema、注入系统 `search_tools`、按已提交候选试放准入延迟工具并记录私有 `discoverableTools`/`admittedTools`；派发工具批前按 `deferred_dispatch_face` 锁定当次冻结回答的派发表并绑定到 `Batch`。冻结主回答前，仅当本 turn 恰有一条已纳入外部输入且就是该 requestId 时记录 `submitterInputId` |
| [workflow.rs](workflow.rs) / [workflow/](workflow/README.md) | 程序受控的分阶段工作流策略（`WorkflowContext`、稳定 `key` 直接请求、隔离阶段调查、同阶段多调查并行与遗漏 `end` 纠正） |
| [loop.rs](loop.rs) / [loop/](loop/README.md) | 固定间隔周期执行策略（将每个定时触发点生成的独立轮次委托给 `workflow` 引擎驱动） |
