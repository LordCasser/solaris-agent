# core/context：按冻结历史准备模型输入

`context/` 负责把确定的 branch head、已接纳输入、已提交消息和参考材料投影为模型可用的 canonical history，并在发送前计算预算、固定 payload。

## 架构位置与职责边界

职责参照 [arch_example/core/context](../../../../arch_example/core/context/README.md)。关键边界来自该文档：context 不拥有会话事实——事实来自 records 与 timeline；写入和采用仍归 session 或调用它的 channel。模型返回后由 conversation/tool 形成新事实。这样重试可以复用同一冻结请求，分支切换也不会让旧请求悄悄读到新历史。

正常路径是：以原 request 的 head 与固定配置读取历史 → 按来源引用校验材料读取权 → 组装消息与工具定义 → 估算输入、输出预留和 headroom → 保存冻结 payload → 交由端点消费。若冻结材料的当前读取权被撤销，应停止或阻塞该请求，不能删掉无权材料后把改写后的 payload 当作原请求重试。

三个子职责在本 crate 合并在同一目录：[assembly.rs](assembly.rs) 是组装器（代码），[prompts/](prompts/README.md) 是文本资产（数据），[compaction.rs](compaction.rs) 只确定并校验要替换的已闭合历史区间（选区、摘要输入、采用校验与记录重放），替换的提交仍归 session（F10-2）。资产与组装逻辑的分离原则见 [arch_example/core/context/assembly](../../../../arch_example/core/context/assembly/README.md) 与 [arch_example/core/context/prompts](../../../../arch_example/core/context/prompts/README.md)。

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
- `closed_range(conversation_id, RangeInput { .. })`：只覆盖记录已终结的 turn，切点只落在调用已全部配对的 assistant/tool 消息之后（回执配不上开放声明是 `corrupt-session`）；保留尾部仍要估到 `keep_recent`，估算复用 [llm](../../llm/README.md) 的 `estimate_input_tokens`。滚动压缩从上一条记录的起点继续、只把终点往后延；没有合法切点返回 `None`，由调用方报自己的预算错误。
- `summary_references` / `summary_input`：可引用集合只含选区内的消息记录 id、turn id、调用引用与 provider 调用 id，加上所属 conversation，按序去重；摘要请求只装被替代的一段，指令来自 [prompts/compaction.rs](prompts/compaction.rs) 读取的 `include_str!` 资产。
- `check_summary(candidate, references)`：正常结束、不带工具调用、五节按顺序恰好齐备、每节正文非空、引用不越出选区；不合格返回结构化 `Refusal`（`not-stopped`/`tool-calls`/`structure`/`empty-section`/`unknown-reference`），不进入模型修复循环。
- `compaction_key` / `new_compaction` / `adopted` / `checked_compactions`：记录形状（`source`/`summary`/`historyId`/`fromMessage`/`toMessage`/`from`/`to`，可选 `historyRef`/`previous`/`replacement`）；一条压缩只被采用一次；冷重放逐条校验日志键与被替代 request 一致、消息身份与下标一致、滚动记录同原点且终点严格后移，任何偏离是 `corrupt-session` 503。

本层不承担：触发压缩、调用摘要模型、提交采用与恢复中断的摘要阶段（F10-2），以及把采用记录投影成替换块的读路径（F9-3）。它不删除原消息、不改写前驱提交（timeline-branches 明文）。

未实现：通用材料引用、assembly 分层组装、压缩的触发与采用提交。

压缩规则层的 34 项测试按本目录惯例留文件内 `#[cfg(test)] mod tests`：`context` 是私有模块，crate 根公开面固定三类，`tests/*.rs` 作为独立 crate 只看得见 `pub` 项（同 `records/timeline`、`checkpoint.rs`）。运行 `cargo test --lib core::context::compaction`。

## 文件

| 文件 | 当前功能 |
|---|---|
| [`messages.rs`](messages.rs) | `project_history` 从固定版本提取目标对话的稀疏物理消息；`init_message` 前缀组装、`load_fence` 围栏读取、generation 消息组装与 conversation 消息投影（含前缀只出现一次、空指令裸围栏、工具配对字段投影的自检）。 |
| [`assembly.rs`](assembly.rs) | 空占位；上下文组装逻辑，分层 L0→L3 的拼接与占位填充。参见 [arch_example/core/context/assembly](../../../../arch_example/core/context/assembly/README.md)。 |
| [`compaction.rs`](compaction.rs) | 压缩规则层（F10-1）：`input_budget`/`fits`、`closed_range` 选区（只含已终结 turn、不切开放调用、保留尾部预算、滚动续接）、`summary_references`/`summary_input`、`check_summary` 采用校验、记录形状与 `checked_compactions` 重放校验；34 项文件内测试。参见 [arch_example/core/context/compaction](../../../../arch_example/core/context/compaction/README.md)。 |
| [`prompts.rs`](prompts.rs) | 模块声明：连接 compaction、foundation（crate 内可见）、sections；职责见 [prompts/README.md](prompts/README.md)。 |

## 子模块文档

- [prompts/](prompts/README.md) — 上下文组装的文本资产：foundation、sections、compaction 摘要

[上一级](../README.md)
