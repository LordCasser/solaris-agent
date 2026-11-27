# `core/context/` — 模型上下文组装与阻塞压缩规则

`core/context/` 负责将确定的分支历史、固定系统围栏与已采用摘要投影为模型请求所需的逻辑消息序列，并提供阻塞上下文压缩的纯函数规则层（闭合区间计算、摘要提示词组装、五节结构校验与原始消息来源还原）。

## 架构位置与职责边界

本模块只执行纯函数转换与校验，不直接读写磁盘日志或发起网络请求：

- 上层 [core/execution/](../execution/README.md) 调用本模块组装模型消息、判断输入预算是否超限，并在触发阻塞压缩时使用本模块生成摘要请求与替换后的上下文。
- [session/](../../session/README.md) 在派发前和读取响应前调用本模块的 `sourceMessages`，从冻结请求载荷反向还原其涵盖的全部原始对话消息（含被摘要替换的区间），以执行完整的材料来源（`sources`）权限复核。

## 核心能力

1. **固定围栏与对话消息组装（`messages.ts`）**：
   - `loadFence()` 与 `loadGuard()` 从 [prompts/](../prompts/README.md) 加载无工具基础围栏（`baseline.md`）与多轮材料隔离围栏（`guard.md`）。
   - `buildGenerationMessages` 组装 `generation` 通道的 `[system, user]` 消息对。
   - `buildInteractiveMessages` 将对话的物理消息序列投影为模型逻辑消息：先去掉 `kind: 'interrupt'` 的打断说明（公开页保留，模型、摘要和召回不可见），保留带 `responseRef` 助手消息的完整有序 `blocks`（供协议层回传 `reasoning_content`），建立 `callRef → providerCallId` 映射还原工具回执，并在紧邻当前轮且已完整配对的 `cancelled` 旧轮之后自动注入一条不落盘的 `system` 停止说明（标明旧轮 `turnId`、停止码与停止回执数），防止模型将已取消的历史请求误判为未完成待办。工具回执的私有 `isError: true` 来自原回执事实，随新逻辑消息冻结。`providerToolReceiptMessages` 将缺少完整结构化错误的失败回执位置附到模型的 system 前缀，批号和批内位置从 1 起算，回执正文、位置和 provider ID 保持原样。来源还原及压缩重建核对显式标记，并识别缺少该字段的旧冻结消息。
2. **阻塞上下文压缩纯规则层（`compaction.ts`）**：
   - **预算算术**：`inputBudget` 与 `fits` 计算可用输入窗口 $B = W - O - H$ 并判断当前载荷是否满足预算。
   - **闭合步选区（`closedRange`）**：结合 [records/closure.ts](../../records/closure.ts) 识别的已闭合逻辑步边界与 `keepRecentTokens` 尾部保留预算，计算可安全替换为摘要的半开物理消息区间 `[from, to)`，确保绝不拆散未闭合的工具调用配对，也不吞没当前轮的新增输入。
   - **摘要生成与五节结构校验（`summaryInput` / `checkSummary`）**：组装包含被替换历史与允许引用 ID 清单的摘要请求。新摘要在投影前用与召回语料相同的规则去掉已验证的系统 `recall` 调用和回执，保留同批普通调用、回执和独立助手正文；物理 `from`/`to` 不变。没有 `summaryMaterialVersion` 的旧摘要按未过滤投影精确还原。收到模型候选后，严格校验其为普通文本停止、不含工具调用、按序包含完整五节标题且未伪造选区外的 `[ref:ID]` 引用。
   - **历史替换与来源还原（`projectMessages` / `sourceMessages`）**：将已采用的 `compaction:<source>` 记录投影为以 `NOTE` 开头的单一摘要替换块加保留的外部输入原文与尾部消息；`sourceMessages` 则在权限复核时将被摘要覆盖的原始消息完整展开还原。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [messages.ts](messages.ts) | 实现 `loadFence`、`loadGuard`、`fencePrefix`、`guardPrefix`、`buildGenerationMessages`、`buildInteractiveMessages`、`providerToolReceiptMessages`、`isStopExplanation` 与 `withoutInterruptNotes` |
| [compaction.ts](compaction.ts) | 实现预算计算（`inputBudget`/`fits`）、闭合选区（`closedRange`）、摘要请求构造（`summaryInstructions`/`summaryReferences`/`summaryMaterial`/`summaryInput`）。`summaryMaterial` 的版本 1 与召回语料共用系统 recall 过滤；缺省版本保持原投影。空闲采用的 `adoptedOp` 与已保存摘要结果一起投影 `manualReplacement`，通过同一历史读取路径继承召回范围。另含候选校验（`checkSummary`）、替换投影（`replacementMessages`/`projectMessages`）、来源还原（`sourceMessages`）及 `CompactionRecord` 重放校验（`checkedCompactions`） |
