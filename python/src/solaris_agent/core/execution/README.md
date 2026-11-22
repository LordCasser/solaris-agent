# `core/execution/` — 模型派发、阻塞压缩编排与通道执行策略

`core/execution/` 负责将已接纳的业务输入推进至持久化终态：提供共享的模型轮次冻结与派发管道（`round`）、调用期资格守卫（`qualification`）、已闭合步阻塞上下文压缩编排（`compaction`）、双层调用配额核算（`tree_quota`），以及 `generation`、`interactive`、[workflow/](workflow/README.md) 与 [loop/](loop/README.md) 四类通道的执行策略。

## 架构位置与职责边界

本模块位于 [session/](../../session/README.md) 之下、[core/conversation/](../conversation/README.md)、[core/model/](../model/README.md) 与 [core/tool/](../tool/README.md) 之上：

- **统一请求准备与派发窗口（`round.py`）**：主对话轮次、阶段调查对话与受监督委派子对话共用 `round.py` 执行“历史快照读取 → 按完整 key 取同一 provider 与目录项 → 配额与窗口预算核验（超限触发一次闭合步阻塞压缩）→ 冻结请求 → 核对冻结路由 → 带所选模型的 `execute` 权限检查 → 该 Provider 的凭证解析 → 冻结历史与请求材料来源（`sources`）最终 `read` 复核 → 登记 `pending` attempt → 向该 Provider 发送流式请求 → 采用响应或转交工具批次”。摘要和已冻结续发使用持久请求上的模型，不改回载体默认 Provider。替换请求恢复时，已提交或已判定的结果沿用原记录；采用已保存的纯文本答案仍复核通用 `execute`、来源读取权及停止和期限。模型绑定、模型执行授权与 Provider 凭证仅在需要续发时核对。冻结请求前，轮次按所属声明位置（interactive 主通道、workflow/loop 配置或委派目标配置）的延迟名单隐藏命中的普通工具 schema：只有与该输入有效普通工具的交集非空才隐藏并追加系统 `search_tools`，并把私有 `discoverableTools` 名单冻结到请求记录（出向副本剔除）。interactive 主轮答案在冻结时，仅当快照里的主输入带可信 `submitter` 且同 turn 没有第二条已纳入的外部输入，才把该输入的 id 记为 `submitterInputId`（不复制身份）。已经采用压缩范围的对话 answer 还会冻结系统 `recall` 与 `read_artifact`；generation、summary 和 ask 不获得。主轮、子对话和调查的 handler 都是 `handle(result, *, request=None)`。冻结请求带 `submitterInputId`，或声明了系统 `recall`、系统 `search_tools` 或技能目录披露时，轮次才把这次实际派发的请求作为关键字传入：新冻结、压缩替换，或 `run_frozen_round` 续上的那份，包括已保存的纯文本答案。两者都没有时仍调用 `handle(result)`。主轮把该对象同时作为 `submitter_request` 与 `answer` 传入；子对话和调查把它交给系统 `recall`、系统 `search_tools` 与系统技能工具（各自的深度相等声明/披露才算）。不写到共享载体上，也不按函数签名猜测。压缩替换沿用原请求字段，因此引用与已冻结的工具表、发现状态随替换请求保留。会话冻结了发现目录且输入固定了 `discoverableSkills` 上限时，主轮、调查与子对话 answer 还在冻结时披露技能目录：预选项剔除后逐项当前 `read` 过滤（不可确认 503 零披露），小目录一次列全加 `load_skill`、大目录给固定提示加 `search_skills`，声明增量装进 `catalogBudgetTokens` 且完整输入估值严格小于冻结窗口；generation、direct、summary 和 ask 不披露、不获得这两个工具。
- **调用期资格守卫（`qualification.py`）**：定义 `Qualification` 守卫，使 `workflow` 的 `advance` 调用期及其创建的调查、委派子孙对话共享不可篡改的撤销门，防止已退出的旧调用期异步回调产生迟到派发或污染检查点。

同轮打断后，`interactive.py` 从下一主步继续原监督树。`round.py` 只交付仍有资格的具体 attempt，对新冻结的续采复核来源与模型权限；成功批保存有序工具候选及大参数引用，显式恢复可按原 provider 调用 ID 继续声明。

## 文件与子包说明

| 文件或子目录 | 功能说明 |
|---|---|
| [`__init__.py`](__init__.py) | 子包入口，重导出四类通道执行函数与 `WorkflowContext` |
| [round.py](round.py) | 实现对话载体共用的单轮模型准备、阻塞压缩衔接、派发前最终权限复核、单次 `run_attempt` 调用与替换请求恢复续行（`run_frozen_round`）。冻结前按所属位置的 `deferredTools` 呈现延迟工具面（`present_deferred`）并保存私有 `discoverableTools`；同一冻结在提交前按本轮已配对搜索准入整份 schema（`apply_deferred_admission`）并钉住定义，随后按会话冻结目录与输入上限披露技能目录（`disclose_answer_skills`：资格过滤、小/大目录模式、双重预算约束，命中只来自本 turn 最近一次已交付搜索）。续发不再次准入、不再披露。仅当同一冻结预算下加入快照技能正文使原可容纳的请求超限时，才在进入压缩判定前提前复核来源读取权。 |
| [qualification.py](qualification.py) | 实现 `Qualification` 调用期资格守卫与同步检查辅助函数 |
| [tree_quota.py](tree_quota.py) | 实现双层配额核算：整棵外部输入树共享的 `selection` `maxModelCalls`/`maxToolCalls`（`commit_model_request` / `admit_tool_batch`）与单个对话自身的通道级 `maxModelCalls`（`take_model_call`） |
| [compaction.py](compaction.py) | 实现阻塞上下文压缩的执行编排：闭合步选区、摘要请求冻结与至多 2 次 attempt 采样、五节结构校验、替换请求（`replacement`）原子提交，以及中断后摘要恢复续行（`resume_interrupted` / `continuations`）。新摘要冻结 `summaryMaterialVersion` 1，与材料复原使用同一过滤。首次采用把固定用法提示、系统 `recall` 与所需 `read_artifact` 写入同一替换请求，并继承源 answer 已有的延迟工具状态句；工具表沿用源请求，不重新搜索、不把腾出的空间再准入。技能目录披露原样随源 answer 继承（模式、元数据、可加载 ID 与 schema），替换只按冻结副本重投影目录提示，不借释放的窗口改成全量列举。计入预算后仍须 `P < B`，否则不采用、不留下半有效范围，也不再开第二次摘要 |
| [generation.py](generation.py) | 实现 `generation` 单次无工具生成策略：消息组装、派发前二次 `execute` 与来源复核、`read_output` 校验与终态提交 |
| [interactive.py](interactive.py) | 实现 `interactive` 主对话 `Turn` 循环：残留调用闭合、主步边界 `steer` 与收件箱消费、模型轮次、工具批次调度与完成门复核。主步消费前复核交接材料的具体读权，授权不可确认时保留待收消息并阻塞。主轮工具面省略 `end`，以无工具调用的助手回复完成 |
| [workflow/](workflow/README.md) | 程序受控的分阶段工作流策略（`WorkflowContext`、稳定 `key` 直接请求、隔离阶段调查、同阶段多调查并行与遗漏 `end` 纠正） |
| [loop/](loop/README.md) | 固定间隔周期执行策略（将每个定时触发点生成的独立轮次委托给 `workflow` 引擎驱动） |
