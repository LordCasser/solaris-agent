# core/context：按冻结历史准备模型输入

`context/` 负责把确定的 branch head、已接纳输入、已提交消息和参考材料投影为模型可用的 canonical history，并在发送前计算预算、固定 payload。

## 架构位置与职责边界

职责参照 [arch_example/core/context](../../../../arch_example/core/context/README.md)。关键边界来自该文档：context 不拥有会话事实——事实来自 records 与 timeline；写入和采用仍归 session 或调用它的 channel。模型返回后由 conversation/tool 形成新事实。这样重试可以复用同一冻结请求，分支切换也不会让旧请求悄悄读到新历史。

正常路径是：以原 request 的 head 与固定配置读取历史 → 按来源引用校验材料读取权 → 组装消息与工具定义 → 估算输入、输出预留和 headroom → 保存冻结 payload → 交由端点消费。若冻结材料的当前读取权被撤销，应停止或阻塞该请求，不能删掉无权材料后把改写后的 payload 当作原请求重试。

三个子职责在本 crate 合并在同一目录：[assembly.rs](assembly.rs) 是组装器（代码），[prompts/](prompts/README.md) 是文本资产（数据），[compaction.rs](compaction.rs) 拥有压缩选区、摘要输入、采用校验、记录重放与固定 records 的替换投影；替换的提交仍归 session（F10-2）。资产与组装逻辑的分离原则见 [arch_example/core/context/assembly](../../../../arch_example/core/context/assembly/README.md) 与 [arch_example/core/context/prompts](../../../../arch_example/core/context/prompts/README.md)。

父模块声明在 [../context.rs](../context.rs)，上层职责见 [core/README.md](../README.md)。历史事实本身由 [conversation](../conversation/README.md) 定义、由 [session](../../session/README.md) 提交；这里只做投影。

## 共同合同

- [根 openspec](../../../../openspec/) · [interactive-channel](../../../../openspec/specs/interactive-channel/spec.md)

## 当前功能

已实现 generation 基线与固定分支 conversation 投影（F1/F4，F5 补工具配对字段，S3 接入固定历史）：

- `init_message(instructions)`：持久前缀文本——L0 无工具围栏文本（见 [prompts](prompts/README.md)）拼接声明指令；空指令时就是裸围栏。interactive 首建把它写成 0 号物理消息。
- `load_fence()`：返回该围栏文本。
- `build_generation_messages(instructions, content)`：产出 `[system, user]`，system 即 `init_message`。
- `project_history(records, conversation)`：从 session 固定的每 id 版本中取目标对话消息，按真实物理 index 排序；所选分支可有兄弟提交造成的下标间隙，完整物理连续性仍由 `conversation::read_messages` 在全日志校验。主 conversation、child 与调查的实际模型请求都使用这份投影，History 在锁外沿真实引用复核原 prepared 工具资源的当前 read 权限；私有辅助 prompt 不因同处 timeline 自动成为主消息。
- `build_interactive_messages(history)`：把已提交的物理历史投影成 payload。历史物理上以 0 号前缀开头，因此 payload 保留它**恰好一次**、再按顺序追加已提交的 turn 消息；只投影模型可见字段，不透出 `index`/`turnId`。assistant 消息的 `toolCalls` 与 tool 回执的 `callRef`/`callId`/`name`/`isError` 随历史进入下一请求，模型才能把工具结果与它的调用配对（F5）。消息正文不改写，turn 只追加。

F10-1 起还实现压缩的**规则层**（[compaction.rs](compaction.rs)）：纯函数、无 I/O、不 async，触发与提交在 F10-2。

- `input_budget(W, O, H)` / `fits(P, B)`：§8.5 的 `B = W - O - H` 与严格 `P < B`。窗口与输出预留必须为正、余量必须仍为正，留不下输入的配置在此以 `invalid-limits` 拒绝；估值等于预算不算可派发。
- `closed_range(conversation_id, RangeInput { .. })`：消费 records 从同一固定快照派生的 `closed_ends: &[u64]`，只在这些闭合 step 的物理排他边界选区；running turn 的旧 step 也可选。records 负责 step 归属、attempt 与工具配对并保证边界不越首个开放 step，context 不重复解释。`fixed_end` 保持为可见前缀位置，选区的 `from/to/fromMessage/toMessage` 使用真实物理 index；分支造成的稀疏下标不重编号。滚动压缩把 previous 的物理两端映射回可见位置、保留原点并严格延伸终点；近期尾部仍按真实可见 slice 估到 `keep_recent`，估算复用 [llm](../../llm/README.md) 的 `estimate_input_tokens`。没有合法切点返回 `None`，由调用方报自己的预算错误。
- `summary_references` / `summary_input`：按 span 的物理范围映射可见消息，只引用选区内实际存在的消息记录 id、turn id、调用引用与 provider 调用 id，加上所属 conversation，按序去重；兄弟分支间隙不生成消息引用、不进入摘要正文。摘要请求只装被替代的一段，指令来自 [prompts/compaction.rs](prompts/compaction.rs) 读取的 `include_str!` 资产。
- `summary_input_for_range(original, conversation_id, span, projected)`：滚动摘要可传同快照尚未去掉物理 index 的投影，正文仅包含已采用合成块与本次物理范围内的新增原文，引用仍来自 original 的完整选区。按消息物理 index 筛选，不以物理下标切投影数组；`None` 保持 `summary_input` 原行为，避免重送已压缩的大段原文使摘要输入再次超预算。
- `check_summary(candidate, references)`：正常结束、不带工具调用、五节按顺序恰好齐备、每节正文非空、引用不越出选区；不合格返回结构化 `Refusal`（`not-stopped`/`tool-calls`/`structure`/`empty-section`/`unknown-reference`），不进入模型修复循环。
- `compaction_key` / `new_compaction` / `adopted` / `checked_compactions`：记录形状（`source`/`summary`/`historyId`/`fromMessage`/`toMessage`/`from`/`to`，可选 `historyRef`/`previous`/`replacement`）；一条压缩只被采用一次；冷重放逐条校验日志键与被替代 request 一致、消息身份与下标一致、滚动记录同原点且终点严格后移，任何偏离是 `corrupt-session` 503。

- `replacement_messages(original, span, text)`：返回原始 prefix、一个仅含 `role/content` 的合成 user 摘要块、原始 tail。块内逐字保留选区内 user 输入、真实消息引用和 turn 来源，固定 NOTE 说明其只是历史材料、不代表当前状态或授权；稀疏物理 index 不生成兄弟间隙消息。原消息不改写，派发时仍由 `build_interactive_messages` 去掉物理元数据。
- `project_messages(records, original, conversation_id)`：只读取调用方固定的 records 和原始历史，采用同 conversation 已带 `replacement` 的记录。校验 source/summary/replacement 请求均在快照内、`summary.purpose=summary`、`summaryFor`/`replaces` 关系和实际物理边界；保存的 replacement 请求须包含正确 wire prefix、带 NOTE 的 user 块及当时的 wire tail 前缀。滚动只取同原点覆盖终点最晚的一条，投影一个块并保留之后追加的原文；没有 adoption 时返回原文 clone 与 `None`，损坏返回 `corrupt-session`。
- `source_messages(records, original, frozen_projected, conversation_id)`：由 History 传入原请求**准备版本**的 records，先在该版本投影、再验证 frozen 消息为其 wire 前缀，按实际覆盖的 span 和尾部找回原始消息。即使两次摘要正文相同也不据此猜采用版本；不自行读取 Session 或最新 Journal。两个来源投影入口由 [context.rs](../context.rs) 在crate内导出，replacement_messages简写导出仅供测试，生产执行直接消费compaction模块纯规则。S4执行与History已完成接线，职责仍由消费者承担。

本层不承担：触发压缩、调用摘要模型、提交采用与恢复中断的摘要阶段（F10-2），以及 Session 的快照捕获、当前来源授权和 History 运行链接线。它不删除原消息、不改写已有请求或前驱提交（timeline-branches 明文）。

未实现：通用材料引用、assembly 分层组装。触发与采用提交已在 [execution](../execution/README.md) 实现，本层仍保持纯函数；中断摘要恢复续做尚未交付。`input_budget`与无投影`summary_input`保留作规则接口及基线对照，生产使用共享严格派发预算与滚动摘要入口。

压缩规则层的 52 项测试按本目录惯例留文件内 `#[cfg(test)] mod tests`：覆盖既有预算、候选与记录校验，以及 S4 闭合边界输入、running turn、稀疏物理 index、可见尾部预算、滚动选区、固定 adoption 投影、frozen wire 前缀的原始来源恢复和稀疏滚动摘要输入预算。`context` 是私有模块，crate 根公开面固定三类，`tests/*.rs` 作为独立 crate 只看得见 `pub` 项（同 `records/timeline`、`checkpoint.rs`）。运行 `cargo test --lib core::context::compaction`。

## 文件

| 文件 | 当前功能 |
|---|---|
| [`messages.rs`](messages.rs) | `project_history` 从固定版本提取目标对话的稀疏物理消息；`init_message` 前缀组装、`load_fence` 围栏读取、generation 消息组装与 conversation 消息投影（含前缀只出现一次、空指令裸围栏、工具配对字段投影的自检）。 |
| [`assembly.rs`](assembly.rs) | 空占位；上下文组装逻辑，分层 L0→L3 的拼接与占位填充。参见 [arch_example/core/context/assembly](../../../../arch_example/core/context/assembly/README.md)。 |
| [`compaction.rs`](compaction.rs) | 压缩纯规则（F10-1/S4）：预算、闭合 step 选区与摘要输入、候选/记录校验，`replacement_messages`/`project_messages` 固定记录的单块投影与 `source_messages` 原始来源恢复；52 项文件内测试。参见 [arch_example/core/context/compaction](../../../../arch_example/core/context/compaction/README.md) 与 [S4 设计](../../../../openspec/changes/rewrite-native-sdks/design-s4-closure.md)。 |
| [`prompts.rs`](prompts.rs) | 模块声明：连接 compaction、foundation（crate 内可见）、sections；职责见 [prompts/README.md](prompts/README.md)。 |

## 子模块文档

- [prompts/](prompts/README.md) — 上下文组装的文本资产：foundation、sections、compaction 摘要

[上一级](../README.md)
