# `core/context/` — 模型上下文组装与阻塞压缩规则

`core/context/` 负责将确定的分支历史、固定系统围栏与已采用摘要投影为模型请求所需的逻辑消息序列，并提供阻塞上下文压缩的纯函数规则层（闭合区间选择、摘要提示词组装、五节结构校验与原始消息来源还原）。内置提示词模板存放在子模块 [prompts/](prompts/README.md) 中。

## 架构位置与职责边界

本目录的父模块声明位于 [../context.rs](../context.rs)。本模块只执行纯函数转换与校验，不直接读写磁盘日志或发起网络请求：

- 上层 [core/execution/](../execution/README.md) 调用本模块组装模型消息、判断输入预算是否超限，并在触发阻塞压缩时使用本模块构造摘要请求与替换后的上下文。
- [session/](../../session/README.md) 在派发前和读取响应前调用本模块的 `source_messages` / `answer_source_prefix`，从冻结请求载荷反向还原其涵盖的全部原始对话消息（含被摘要替换的区间），以执行完整的材料来源（`sources`）权限复核。

## 核心能力

1. **固定围栏与对话消息投影（`messages.rs`）**：
   - `init_message` 与 `build_generation_messages` 使用编译期嵌入的基础围栏拼接通道指令，生成对话初始化 `0` 号系统消息或 `generation` 的 `[system, user]` 消息列表。
   - `project_history` 从会话固定快照中按真实物理下标提取目标对话的消息序列（容忍因同文件多分支或子对话交错产生的物理下标间隙）。
   - `build_interactive_messages` 与 `project_interactive_messages` 将物理历史投影为模型逻辑载荷：在配对和停止说明插入之前按 `kind=interrupt` 滤除打断说明，不重排存活消息。保留带 `responseRef` 助手消息的完整有序 `blocks`（供协议层回传 `reasoning_content`）与工具配对关系；当紧邻当前轮的上一轮为已配齐回执的 `cancelled` 轮次时，自动在两轮消息间隙插入一条不落盘的 `system` 停止说明（标明旧轮 `turnId`、停止码与停止回执数）。
2. **阻塞上下文压缩纯规则层（`compaction.rs`）**：
   - **预算与闭合步选区（`closed_range`）**：结合 [records/closure.rs](../../records/closure.rs) 识别的已闭合逻辑步边界与 `keepRecentTokens` 尾部保留预算，计算可安全替换为摘要的物理消息区间 `[from, to)`，确保绝不拆散未闭合的工具调用配对。
   - **摘要输入与五节结构校验（`summary_input` / `summary_input_for_range` / `summary_material_with_options` / `check_summary`）**：组装包含被替换历史（每个响应仅取单份正文与 `reasoning` 材料）与允许引用 ID 清单的摘要请求。版本 1（`SUMMARY_MATERIAL_VERSION = 1`）在投影前复用 `core::recall::omit_system_recall` 剔除已按冻结 schema 证明的系统 `recall` 调用与回执，保留同批普通调用、回执、历史同名业务工具与独立助手正文，物理 `from`/`to` 不变；缺失版本沿用旧未过滤投影精确重放。收到模型候选后，严格校验其为普通文本停止、不含工具调用、按序包含完整五节标题且未伪造选区外的 `[ref:ID]` 引用。
   - **历史替换与来源还原（`project_messages` / `source_messages`）**：将已采用的 `compaction:<source>` 记录投影为以 `NOTE` 开头的单一摘要替换块加保留的外部输入原文与尾部消息。wire 对照先去掉打断说明，再把可见位置映射回物理下标，使落在被替换区间之外的说明仍留在调用方切片里。`source_messages` 在同一可见序列上还原来源，控制槽和停止说明都不占来源游标。

## 文件与子模块说明

| 文件或子目录 | 功能说明 |
|---|---|
| [../context.rs](../context.rs) | 父模块声明，连接 `compaction`、`messages` 与 `prompts` |
| [messages.rs](messages.rs) | 实现 `load_fence`、`init_message`、`build_generation_messages`、`project_history`、`build_interactive_messages`、`project_interactive_messages` 与 `answer_source_prefix` |
| [compaction.rs](compaction.rs) | 实现预算计算、闭合步选区（`closed_range`）、摘要请求组装（`summary_input`）、候选校验（`check_summary`）、空闲手动压缩严格缩短判定（`manual_shortens`）与 `adoptedOp` 替换块投影（`project_messages`）、原始消息还原（`source_messages`）及 `checked_compactions` 重放校验 |
| [prompts.rs](prompts.rs) / [prompts/](prompts/README.md) | 编译期嵌入的系统提示词文本资产子模块（`baseline.md`、`guard.md`、`summary.md`） |
