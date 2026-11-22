# `core/context/` — 模型上下文组装与阻塞压缩规则

`core/context/` 负责将确定的分支历史、固定系统围栏与已采用摘要投影为模型请求所需的逻辑消息序列，并提供阻塞上下文压缩的纯函数规则层（闭合区间选择、摘要提示词组装、五节结构校验与原始消息来源还原）。

## 架构位置与职责边界

本模块只执行纯函数转换与校验，不直接读写磁盘日志或发起网络请求：

- 上层 [core/execution/](../execution/README.md) 调用本模块组装模型消息、判断输入预算是否超限，并在触发阻塞压缩时使用本模块生成摘要请求与替换后的上下文。
- [session/](../../session/README.md) 在派发前和读取响应前调用本模块的 `source_messages`，从冻结请求载荷反向还原其涵盖的全部原始对话消息（含被摘要替换的区间），以执行完整的材料来源（`sources`）权限复核。

## 核心能力

1. **固定围栏与对话消息组装（`messages.py`）**：
   - `load_fence()` 与 `init_message(instructions)` 从 [prompts/](../prompts/README.md) 读取无工具基础围栏（`baseline.md`）并拼接通道指令，生成对话初始化 `0` 号系统前缀或 `generation` 的 `[system, user]` 消息对。
   - `build_interactive_messages(history, turns=None, calls=None)` 将目标对话的历史消息投影为模型逻辑消息：先丢掉 `kind=interrupt` 的同轮打断说明且不重排幸存者的物理 index，再保留带 `responseRef` 助手消息的完整有序 `blocks`（供协议层回传 `reasoning_content`）与工具配对关系；当紧邻当前轮的上一轮为已配齐回执的 `cancelled` 轮次时，自动在两轮消息间隙插入一条不落盘的 `system` 停止说明（`stop_note`，标明旧轮 `turnId`、停止码与停止回执数）。
2. **阻塞上下文压缩纯规则层（`compaction.py`）**：
   - **预算与闭合步选区（`input_budget` / `fits` / `closed_range`）**：结合 [records/closure.py](../../records/closure.py) 识别的已闭合逻辑步边界与 `keepRecentTokens` 尾部保留预算，计算可安全替换为摘要的半开物理消息区间 `[from, to)`，确保绝不拆散未闭合的工具调用配对。
   - **摘要输入与五节结构校验（`summary_input` / `check_summary`）**：组装包含被替换历史与允许引用 ID 清单的摘要请求。`summary_material` 对带完整 `blocks` 的助手消息消除重复正文。新摘要传入记录时使用 `SUMMARY_MATERIAL_VERSION`（1）：先按产生该调用的冻结工具表去掉已证实的系统 `recall` 声明和回执，再做正文投影；普通调用、回执和独立助手正文保留，物理区间不移动。缺版本的旧摘要仍按未过滤投影精确重放。收到模型候选后，严格校验其为普通文本停止、不含工具调用、按序包含完整五节标题且未伪造选区外的 `[ref:ID]` 引用。
   - **历史替换与来源还原（`project_messages` / `source_messages`）**：将已采用的 `compaction:<source>` 记录投影为以 `NOTE` 开头的单一摘要替换块加保留的外部输入原文与尾部消息。带 `replacement` 的记录仍从替换请求取块；带 `adoptedOp` 的手动记录从摘要结果直接组块并附上 recall 提示，二者互斥。`source_messages` 则在权限复核时剔除停止说明注入并将被摘要覆盖的原始消息完整展开还原。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [`__init__.py`](__init__.py) | 子包入口，重导出消息组装函数 |
| [messages.py](messages.py) | 实现 `load_fence`、`init_message`、`build_generation_messages`、`build_interactive_messages`、`stop_note`、`is_stop_explanation`，以及同轮打断说明的 `is_interrupt_note` / `without_interrupt_notes` |
| [compaction.py](compaction.py) | 实现预算计算（`input_budget`/`fits`）、闭合步选区（`closed_range`）、摘要请求构造（`summary_references`/`summary_material`/`summary_input`）、候选校验（`check_summary`）、替换投影（`replacement_messages`/`project_messages`）、原始消息还原（`source_messages`）及 `checked_compactions` 重放校验 |
