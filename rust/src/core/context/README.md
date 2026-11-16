# core/context：按冻结历史准备模型输入

`context/` 负责把确定的 branch head、已接纳输入、已提交消息和参考材料投影为模型可用的 canonical history，并在发送前计算预算、固定 payload。

## 架构位置与职责边界

- 职责参照 [arch_example/core/context](../../../../arch_example/core/context/README.md)。
- 关键边界来自该文档：context 不拥有会话事实——事实来自 records 与 timeline；写入和采用仍归 session 或调用它的 channel。
- 模型返回后由 conversation/tool 形成新事实。
- 这样重试可以复用同一冻结请求，分支切换也不会让旧请求悄悄读到新历史。

正常路径是：以原 request 的 head 与固定配置读取历史 → 按来源引用校验材料读取权 → 组装消息与工具定义 → 估算输入、输出预留和 headroom → 保存冻结 payload → 交由端点消费。若冻结材料的当前读取权被撤销，应停止或阻塞该请求，不能删掉无权材料后把改写后的 payload 当作原请求重试。

- 模型输入组装在本目录 [messages.rs](messages.rs)（围栏/generation 组装与 conversation 冻结投影）；[prompts/](prompts/README.md) 是已落地的文本资产（数据）；[compaction.rs](compaction.rs) 拥有压缩选区、摘要输入、采用校验、记录重放与固定 records 的替换投影；替换的提交仍归 session（F10-2）。
- 资产与组装逻辑分离的分析材料见 [arch_example/core/context/assembly](../../../../arch_example/core/context/assembly/README.md)(该分层已判定不立项)与 [arch_example/core/context/prompts](../../../../arch_example/core/context/prompts/README.md)。

父模块声明在 [../context.rs](../context.rs)，上层职责见 [core/README.md](../README.md)。历史事实本身由 [conversation](../conversation/README.md) 定义、由 [session](../../session/README.md) 提交；这里只做投影。

## 共同合同

- [根 openspec](../../../../openspec/) · [interactive-channel](../../../../openspec/specs/interactive-channel/spec.md)

## 当前功能

已实现 generation 基线与固定分支 conversation 投影（F1/F4，F5 补工具配对字段，S3 接入固定历史）：

- `init_message(instructions)`：持久前缀文本——L0 无工具围栏文本（见 [prompts](prompts/README.md)）拼接声明指令；空指令时就是裸围栏。interactive 首建把它写成 0 号物理消息。
- `load_fence()`：返回该围栏文本。
- `build_generation_messages(instructions, content)`：产出 `[system, user]`，system 即 `init_message`。
- `project_history(records, conversation)`：从 session 固定的每 id 版本中取目标对话消息，按真实物理 index 排序；所选分支可有兄弟提交造成的下标间隙，完整物理连续性仍由 `conversation::read_messages` 在全日志校验。
  - 主 conversation、child 与调查的实际模型请求都使用这份投影，History 在锁外沿真实引用复核原 prepared 工具资源的当前 read 权限；私有辅助 prompt 不因同处 timeline 自动成为主消息。
- `build_interactive_messages(history)`：把已提交的物理历史投影成冻结逻辑 payload，保留 0 号前缀**恰好一次**及原顺序。
  - 显式带 `responseRef` 的 assistant 完整 clone 原消息，保留原 `index`、`turnId`、可选 `requestId`、`createdAt`、完整 content/有序 blocks、工具配对与未知 metadata；不把旧消息归到新请求 owner。
  - 无引用 assistant 保持原 `role/content/toolCalls` 投影，并复制显式 blocks（包括空数组和空 reasoning），未带 blocks 的旧 shape 不变。
  - 其余角色沿既有 `callRef/callId/name/isError` 投影，不递归解释正文中的业务 JSON。
  - 返回值拥有独立副本，不修改 History 或已有冻结请求；选中的 skill 正文不进入这份投影，也不因后来的 knowledge 条数改写已冻结请求。
  - 原归属和 canonical 一致性由 Session/codec 负责，context 不新增查询或 blocks 校验。
  - knowledge 为 0、1、3 条时前缀长度不变，见 [`tests/knowledge_prefix_sources.rs`](../../../tests/knowledge_prefix_sources.rs)。
  - Chat Completions adapter 继续按白名单生成实际 wire：普通 content、provider 工具 id/参数及 blocks 中按序连接的 reasoning；私有身份和内部 `callRef` 不发送，唯一 estimator 消费同一 wire，metadata 自身不增加估值。
  - 合同见 [F11 冻结引用](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md#冻结-payload-中的-assistant-引用)。
- `project_interactive_messages(history, turns, calls)`：在上述投影上，仅当紧邻当前 turn 的上一个 turn 为 `cancelled` 且其工具调用都已有回执时，在当前 turn 首条消息前插入一条 system 停止说明。
  - 正文是 `停止说明 turnId={turnId} code={code} stopReceipts={n}`：`code` 取 turn 记录的 code，没有则用 status；`n` 只数该 turn 中 `isError` 为真、且 call 记录 `error.code` 等于该 code 的已配对调用，不读回执正文。
  - 说明只有 role/content，不写回历史。
  - 不传两张表时与 `build_interactive_messages` 相同；压缩 replacement 的 prefix/tail 仍走后者，所以说明不进入已保存的 replacement 比较。
  - 主回答的来源前缀用 `answer_source_prefix`：与含说明的 payload 同一投影核对，再去掉这一条注入，原来源下标不变。
  - 正常、失败、运行中或回执未配齐都不插入。

F10-1 起还实现压缩的**规则层**（[compaction.rs](compaction.rs)）：纯函数、无 I/O、不 async，触发与提交在 F10-2。

- `input_budget(W, O, H)` / `fits(P, B)`：§8.5 的 `B = W - O - H` 与严格 `P < B`。窗口与输出预留必须为正、余量必须仍为正，留不下输入的配置在此以 `invalid-limits` 拒绝；估值等于预算不算可派发。
- `closed_range(conversation_id, RangeInput { .. })`：消费 records 从同一固定快照派生的 `closed_ends: &[u64]`，只在这些闭合 step 的物理排他边界选区；running turn 的旧 step 也可选。
  - records 负责 step 归属、attempt 与工具配对并保证边界不越首个开放 step，context 不重复解释。
  - `fixed_end` 保持为可见前缀位置，选区的 `from/to/fromMessage/toMessage` 使用真实物理 index；分支造成的稀疏下标不重编号。
  - 滚动压缩把 previous 的物理两端映射回可见位置、保留原点并严格延伸终点；近期尾部仍按真实可见 slice 估到 `keep_recent`，估算复用 [llm](../../llm/README.md) 的 `estimate_input_tokens`。
  - 没有合法切点返回 `None`，由调用方报自己的预算错误。
- `summary_references` / `summary_input`：按 span 的物理范围映射可见消息，只引用选区内实际存在的消息记录 id、turn id、调用引用与 provider 调用 id，加上所属 conversation，按序去重；兄弟分支间隙不生成消息引用、不进入摘要正文。
  - 摘要请求只装被替代的一段，指令来自 [prompts/compaction.rs](prompts/compaction.rs) 读取的 `include_str!` 资产。
- `summary_material(messages)`：供摘要 writer 与 Session 原 summary reader 共用的纯材料规则。
  - 只解释显式带 `blocks` 的 assistant：每块须恰有 `type/text`（`text` 或 `reasoning` 加字符串），`content` 须等于 text 块顺序拼接；不符为 `corrupt-session` 503。
  - 返回独立副本，仅省略这类消息的 `content`，完整保留有序 blocks、空块、相邻同类块及全部身份、工具与未知 metadata。
  - legacy assistant、其他角色、合成 user 和嵌套业务 JSON 保持原表示；不读取 Journal、不决定来源或权限。
  - 当前合同见 [F11 摘要单份正文](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md#摘要请求中的单份正文)。
- `summary_input_for_range(original, conversation_id, span, projected)`：滚动摘要可传同快照尚未去掉物理 index 的投影，正文仅包含已采用合成块与本次物理范围内的新增原文，引用仍来自 original 的完整选区。
  - 按消息物理 index 筛选，不以物理下标切投影数组；首轮与滚动均先保持原材料选择，再调用 `summary_material`。
  - `None` 保持首轮选择，避免重送已压缩的大段原文使摘要输入再次超预算；估值按实际新 payload 计算，不调整窗口、预留或阈值。
- `check_summary(candidate, references)`：正常结束、不带工具调用、五节按顺序恰好齐备、每节正文非空、引用不越出选区；不合格返回结构化 `Refusal`（`not-stopped`/`tool-calls`/`structure`/`empty-section`/`unknown-reference`），不进入模型修复循环。
- `compaction_key` / `new_compaction` / `adopted` / `checked_compactions`：记录形状（`source`/`summary`/`historyId`/`fromMessage`/`toMessage`/`from`/`to`，可选 `historyRef`/`previous`/`replacement`）；
  - 一条压缩只被采用一次；冷重放逐条校验日志键与被替代 request 一致、消息身份与下标一致、滚动记录同原点且终点严格后移，任何偏离是 `corrupt-session` 503。

- `replacement_messages(original, span, text)`：返回原始 prefix、一个仅含 `role/content` 的合成 user 摘要块、原始 tail。
  - 块内逐字保留选区内 user 输入、真实消息引用和 turn 来源，固定 NOTE 说明其只是历史材料、不代表当前状态或授权；稀疏物理 index 不生成兄弟间隙消息。
  - 原消息不改写，派发时由 `build_interactive_messages` 保留带引用 assistant 的原身份，其余消息沿既有投影。
- `project_messages(records, original, conversation_id)`：只读取调用方固定的 records 和原始历史，采用同 conversation 已带 `replacement` 的记录。
  - 校验 source/summary/replacement 请求均在快照内、`summary.purpose=summary`、`summaryFor`/`replaces` 关系和实际物理边界；保存的 replacement 请求须包含正确冻结逻辑 prefix、带 NOTE 的 user 块及当时的逻辑 tail 前缀。
  - 滚动只取同原点覆盖终点最晚的一条，投影一个块并保留之后追加的原文；没有 adoption 时返回原文 clone 与 `None`，损坏返回 `corrupt-session`。
- `replacement_block(records, original, span)` 在 crate 内供 Session 原响应 reader 复用：只核对显式关联的 source/summary/replacement 与原准备窗口的物理端点、冻结逻辑 prefix/tail，不扫描后来 adoption；函数仍为无 I/O 的原投影规则。
- `source_messages(records, original, frozen_projected, conversation_id)`：由 History 传入原请求**准备版本**的 records，先在该版本投影、再验证 frozen 消息为其冻结逻辑前缀，按实际覆盖的 span 和尾部找回原始消息。
  - 即使两次摘要正文相同也不据此猜采用版本；不自行读取 Session 或最新 Journal。
  - 两个来源投影入口由 [context.rs](../context.rs) 在crate内导出，`replacement_messages`简写导出仅供测试，生产执行直接消费compaction模块纯规则。
  - S4执行与History已完成接线，职责仍由消费者承担。

本层不承担：触发压缩、调用摘要模型、提交采用与恢复中断的摘要阶段（F10-2），以及 Session 的快照捕获、当前来源授权和 History 运行链接线。它不删除原消息、不改写已有请求或前驱提交（`timeline-branches` 明文）。

- 未实现：
  - 通用材料引用。
  - `assembly` L0→L3 分层经评审判定不立项，组装入口即 [messages.rs](messages.rs)。
  - 触发与采用提交已在 [execution](../execution/README.md) 实现（含中断摘要的恢复续做），本层仍保持纯函数。
  - `input_budget`与无投影`summary_input`保留作规则接口及基线对照，生产使用共享严格派发预算与滚动摘要入口。

- 压缩规则层的 57 项测试按本目录惯例留文件内 `#[cfg(test)]`：
  - 覆盖单份摘要材料的有序/空 blocks、opaque legacy、已知损坏与独立副本，以及既有预算、候选与记录校验、S4 闭合边界输入、running turn、稀疏物理 index、可见尾部预算、滚动选区、固定 adoption 投影、frozen wire 前缀的原始来源恢复和稀疏滚动摘要输入预算。
  - `context` 是私有模块，crate 根公开面固定三类，`tests/*.rs` 作为独立 crate 只看得见 `pub` 项（同 `records/timeline`、`checkpoint.rs`）。
  - 运行 `cargo test --lib core::context::compaction`。

- 真实 Session/Journal 的摘要单份材料验证在 [`tests/summary_material.rs`](../../../tests/summary_material.rs)：保留 6000 窗口和原文本长度，
- 用受控历史补充显式 blocks，核对真实摘要 payload、实际 wire 的冻结 E、原消息/请求不变、原工具来源的当前 read、拒绝旧重复 body，
- 以及冷开后不再读取响应附件、不调用模型/工具/凭证/时钟或写日志。
- 这些测试不代表实际引用生产链已交付；普通冻结 payload 的 metadata 保留由 `build_interactive_messages` 实现，嵌套 codec 去重与消息 producer 仍各自验收。

- 冻结历史的 5 项纯映射测试位于 `messages.rs` 的独立测试组，覆盖完整原消息 JSON、旧 turn/CID 稀疏路径、未知 false/null/list metadata、双向副本隔离、无引用 blocks/legacy shape、其余角色与原 `source_messages` 的严格匹配。
- 真实 Session/Journal 验证在 [`tests/history_response_metadata.rs`](../../../tests/history_response_metadata.rs) 的 3 项测试：受控历史显式引用经冷开还原后进入下一请求首批，
- 保留原身份和 `historySource`，
- 冻结 metadata 篡改在 storage 冷重放时拒绝，
- 原 `source_messages` 的后续严格 metadata 比较仍由纯规则组覆盖，
- warm/cold response 均复核原工具当前 read。
- 默认 adapter 的本地 HTTP 端点捕获完整 wire，核对 content、reasoning、provider 工具配对、私有字段过滤及实际 wire UTF-8 长度向上除以 3 的冻结估值，并证明只改变 metadata 时 wire/估值不变。
- 受控 fixture 遵守原消息及嵌套 payload 的物理正文省略表示，完整逻辑证据来自真实 Protocol 与原 source 消息的精确比较；实际 Journal snapshot/versions 由 storage 模块测试验收，不因测试暴露内部 API。
- 它不代表真实 producer 已完成。
- 运行 `cargo test --lib core::context` 与 `cargo test --test history_response_metadata`。

## 文件

文件 | 当前功能

- [`messages.rs`](messages.rs)
  - `project_history` 从固定版本提取目标对话的稀疏物理消息；围栏/generation 组装与 conversation 冻结投影：
  - 完整保留显式 `responseRef` assistant、无引用时保留显式 blocks、其余角色沿既有配对投影；紧邻已取消且已收尾 turn 的停止说明由 `project_interactive_messages` 插入；`answer_source_prefix` 用同一投影核对主回答来源前缀，再去掉说明。
  - 独立测试组验证完整 JSON、原来源严格匹配、副本隔离，以及停止说明的插入、计数与幂等。
- [`compaction.rs`](compaction.rs)
  - 压缩纯规则（F10-1/S4）：
  - 预算、闭合 step 选区与摘要输入、摘要单份材料、候选/记录校验，`replacement_messages`/`project_messages` 固定记录的单块投影与 `source_messages` 原始来源恢复；57 项文件内测试。
  - 参见 [arch_example/core/context/compaction](../../../../arch_example/core/context/compaction/README.md) 与 [S4 设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s4-closure.md)。
- [`prompts.rs`](prompts.rs)
  - 模块声明：
  - 连接 compaction、foundation（crate 内可见）；职责见 [prompts/README.md](prompts/README.md)。

## 子模块文档

- [prompts/](prompts/README.md) — 上下文组装的文本资产：foundation、compaction 摘要

[上一级](../README.md)
