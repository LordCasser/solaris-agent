# Design: v0.17.0 全三协议合成消息线层投影、内置 `conversation_close` 与收敛式子树关闭

## 1. 架构目标与边界原则

1. **持久化真实性与出站线层解耦**：
   - `journal.jsonl` 与中性 `ModelPayload.messages` **100% 保持既有 `synthetic: true` 成对工具记录模型不变**（不迁移持久化格式、`SESSION_SCHEMA_VERSION = 6`、零 `implementationHash` v6 漂移）；
   - 三内置流式协议在 L2 共享单一出站投影辅助模块（`llm/projection`），消除 ~250 行重复逻辑，统一处理 Layer 7 尾部通知剥离、合成工具对向 `user` 投影、有效多模态图片校验与助手文本提取。
2. **资源配额闭环、严格拓扑隔离与根存活不变量**：
   - `conversation_close` 作为 Solaris 第 6 个内置跨对话协作工具，与 `conversation_spawn`/`observe`/`ask`/`send`/`cancel` 同层，由 SDK 在单写串行锁内原子校验严格后代关系，并与 `Session.conversations().close(id)` 共享同一收敛式子树关闭内核；
   - **Session 根对话存活不变量**：三语言 `createSession` 均持久化 `session:meta.rootConversationId = "main"`（经 `rewind`/`updateMetadata`/`setForeground` 原样保留，读取旧版预 v0.17.0 v6 盘面记录时统一按 `meta.rootConversationId ?? "main"` 兼容）；`createSession` 明确拒绝使用 `retention: "ephemeral"` 的 Profile 创建根对话（返回 `400 invalid-input`，`{ field: "profile", reason: "root-must-be-persistent" }`），且 `Session.conversations().close(rootId)`（含 TS `cancel({ closeConversation: true })`）一律以 `409 cannot-close-root` 拒绝；
   - 工具挂载零 KV Cache 击穿且严守 Layer 4a 同源规则：`conversation_spawn` 严格按 `canSpawn`，`conversation_cancel` 与 `conversation_close` 仅在 `profile.delegation != None` 时按**单调粘性 `canManageChildren = canSpawn || hasAnyDescendants`** 挂载，Layer 4a 按 3 档能力精确同源装配。
3. **错误契约分层纯净（零越权/零重复/零宿主污染）**：
   - 内核/注册表错误 `details` 仅承载纯机器可读结构化字段（无长段模型指导散文 `details.hint`）；
   - 协作工具回执层依据调用方能力合成精简无重复 `error.message`，按 `serializedInnerJsonBytes <= ERROR_CONTENT_MAX_BYTES` 优先保留结构化 `details` 再截断 `message`，模型错误经 `publicDiagnostics` 脱敏。

---

## 2. Pillar 1：全三协议 L2 合成工具对与 Layer 7 线层投影

### 2.1 共享 L2 投影模块（消除三协议 ~250 行重复逻辑）

在三语言的 `llm/` 下新增单一内部模块（TS `src/llm/projection.ts`、Python `llm/projection.py`、Rust `llm/projection.rs`，仅向下依赖 `definitions/tool` 的 `LAYER7_NOTICE_NAMES` 与标准库，零循环依赖），三协议共同复用：

1. **`stripTrailingLayer7Notices(messages)`**（全三协议无条件执行，含 Python `anthropic_messages.py` 去掉 `if not is_sideband:` 分叉）：
   - 自尾部循环剥离连续成对的 Layer 7 瞬态通知（`assistant` 含 `synthetic: true` 且单一工具调用名属于 `LAYER7_NOTICE_NAMES`［`task_board_notice`、`tool_changes_notice`］且具有**非空字符串 `callId`** + 紧随的 `role: "tool"` 且 `synthetic: true` 且 `callId` 精确匹配）；
   - 返回 `(durableMessages, noticeTextsInOriginalOrder)`，确保在 Anthropic BP3 定位、Extended Thinking 判定及三协议持久前缀构建之前完成剥离，仅将通知文本按原序折叠追加至尾部 `user` 消息。
2. **防残留 ID 劫持的合成调用表（修复 `ed42d6fc` P1-1）**：
   - `recordSyntheticCalls(calls, syntheticCalls)`：当遇到 `synthetic: true` 的 `assistant` 消息时，将其全部非空 `id -> (name, args)` 写入 `syntheticCalls`；
   - `clearRealToolCalls(calls, syntheticCalls)`：**当遇到非合成的真实 `assistant` 消息时，MUST 从 `syntheticCalls` 中删除其所有真实 `tc.id`**，防止历史孤立合成调用的 ID 污染后续真实调用；
   - `resolveSyntheticToolProjection(msg, syntheticCalls)`：当 `role === "tool"` 满足 `msg.synthetic === true` 或 `callId` 命中 `syntheticCalls` 时，**使用 `syntheticCalls.remove(callId)` 消费移除该条目**（孤立合成回执无匹配调用时回退 `msg.name ?? "runtime_event"`——TS 同步在 `ModelMessage` 的 `role: "tool"` 分支补齐可选 `name?: string`），返回结构化投影：
     - `compacted_context_anchor` → `{ kind: "raw_anchor", text: content, liveImages }`（保留原压缩锚点正文与有效图片，不套 `<runtime_event>` 标签）；
     - 其余合成工具对 → `{ kind: "runtime_event", text: "<runtime_event name=\"...\">...</runtime_event>", liveImages }`。
3. **统一有效多模态图片谓词与助手文本提取（修复 `ed42d6fc` P2）**：
   - `liveImagePart(part)` / `hasLiveImagePart(parts)`：统一要求 `part.type === "image"` 且 `mediaType` 为**非空字符串**且 `data` 为**非空字符串**，覆盖全部三协议（含 `openai-responses` 真实 `role: "tool"` 分支）与三语言 `estimateInputTokens`（TS/Python 同步对齐 Rust，仅在 `hasLiveImagePart(parts)` 为真时剥离 `parts` 并只计有效图片瓦片，防止残缺图片或纯文本 `parts` 造成 Token 估算漂移）；
   - `extractAssistantText(msg)`：按 `blocks`（拼接 `type === "text"`）回退 `content` 提取纯文本；
   - 空文本块回退修复（`chat_completions` & `anthropic_messages`）：遍历 `parts` 时仅当 `type === "text"` 的 `text` 非空才置 `sawText = true`，避免 `{"type": "text", "text": ""}` 误抑制非空 `msg.content` 回退。

### 2.2 三协议出站投影规范

- **`chat-completions`**：
  - 使用类型化 `pushUserText` / `pushUserBlocks` 合并相邻 `role: "user"`，保持真实用户消息中 `[text, image, text]` 交错顺序且永不发出非法空 `content: []`；
  - 全部 `synthetic: true` 工具对投影为 `role: "user"`，**不再发出未声明的合成 `tool_calls` 或合成 `reasoning_content: ""`**；
  - **统一 `pushChatAssistant` 合并相邻无 `tool_calls` 的 `role: "assistant"` 消息（修复 `ed42d6fc` P1-3）**：
    - 缺失或 `null` 的 `content` 统一归一化为 `""`；
    - `synthetic: true` 的助手消息绝不发出 `reasoning_content`；
    - 当上一条出站消息为 `role: "assistant"` 且 `tool_calls` 缺席时，将后续无 `tool_calls` 的 `assistant` 合并至上一条：非空 `content` 以 `"\n\n"` 拼接（任一方为空则取另一方）；`reasoning_content` 按同样规则合并（原条保留、新入非空且原条缺席则采纳、两者皆非空则以 `"\n\n"` 拼接），避免向 DeepSeek/Mistral/vLLM 发出连续 `assistant`；
  - 严格保留真实非合成 `role: "tool"` 含图回执的 P0-1 原位文本占位降级语义（绝不为真实工具图片伪造 `role: "user"`）；
  - 三语言 `estimateInputTokens` 统一基于投影后的 `wireInput` 计算，消除跨语言 Token 估值漂移。
- **`anthropic-messages`**：
  - 无条件先剥离尾部 Layer 7 通知，再编码持久消息（若最终 `messages[0].role !== "user"` 则在索引 0 插入 `[Conversation context]` 纯用户垫片，同步更新 `emittedAsstSigned.insert(0, true)` 与 Python `sideband_closed_anchor` 偏移），随后放置 BP3（`cache_control`）与判定 Extended Thinking，最后将 Layer 7 通知折叠回尾部 `user` 消息；
  - 所有助手消息经单一 `pushAssistantBlocks` 写入并与 `emittedAsstSigned: bool[]` 保持 1-to-1 长度同步（相邻助手合并时自动剥离新入块中的 `thinking`/`redacted_thinking` 并置 `emittedAsstSigned = false`，防止中段 `thinking` 触发 HTTP 400）；
  - Extended Thinking 判定改为 **`lastPureUserIdx`**：从尾部定位最后一条内容非空且**零 `tool_result` 块**的 `user` 消息；只要其后存在任意 `emittedAsstSigned[i] === false` 的助手消息即自动省略 `thinking`，待新纯 `user` 轮次恢复。
- **`openai-responses`**：
  - 复用共享 Layer 7 剥离、合成工具投影与 `liveImagePart`；
  - 孤立推理守卫（修复 `ed42d6fc` P1-2）：在 **`reasoningFormat === "content"` 分支与官方 `summary` (`encrypted_content`) 分支**统一要求 `enc.is_some()` 时 MUST 同时满足 `(!finalText.isEmpty() || hasToolCalls)` 才发射带 `encrypted_content` 的 `reasoning` 项，彻底杜绝推理截断步发射孤立 `reasoning` 项触发 HTTP 400（不影响无 `encrypted_content` 的 DeepSeek `content` 通道回放）；
  - 统一三语言 `openai-responses` 相邻 `user` 项经 `pushUserParts` 合并。

---

## 3. Pillar 2：内置 `conversation_close`、收敛式子树关闭、根存活不变量与结构化回执

### 3.1 内置工具 `conversation_close`、单调粘性挂载与 3 档 Layer 4a 同源装配

- **保留名与工具定义**：
  - 将 `"conversation_close"` 加入三语言 `RESERVED_TOOL_NAMES` 及 TS/Python `COLLABORATION_TOOL_NAMES`（在四段出站排序 Segment 2 中紧跟 `conversation_cancel` 之后：`conversation_spawn` → `conversation_cancel` → `conversation_close` → `conversation_observe` → `conversation_ask` → `conversation_send`）；
  - 固定 Schema：`{ "type": "object", "required": ["targetId"], "additionalProperties": false, "properties": { "targetId": { "type": "string", "minLength": 1 } } }`；
  - 参数校验统一：拒绝未知字段与非字符串/空字符串（**严禁静默 `.trim()`**，与 `send`/`ask` 一致，TS 实现不得复制 `parseCancelArguments` 的 `.trim()`），统一返回规范错误码 **`400 invalid-arguments`**（修复 Rust `b1306cf6` 的 `"invalid-tool-arguments"` 违规！）。
- **单调粘性挂载谓词（零叶泄漏 + 零非委派 Profile 污染 + 零 KV Cache 击穿 + 零 pread）**：
  - `hasDelegation = profile.delegation != None`（未配置 `delegation` 的 Profile 即使宿主通过 `conversations.create({ parentId })` 为其挂接子对话，也**绝不**自动向模型暴露协作工具，防止破坏其 `tools[]` 与 Prefix KV Cache！）；
  - `canSpawn = hasDelegation && remainingDepth > 0 && maxActiveChildren > 0 && !allowedProfiles.isEmpty()`；
  - `hasAnyDescendants`：纯内存 O(N_convs) **零 `pread`** 活跃分支工作集判定——在当前活跃分支的 `conversation:*` 记录中是否存在至少一条 `parentId === self.conversationId` 的记录（**含 `lifecycle === "closed"`**；关闭后代保持单调粘性不回退，被 `reparent` 移走后自然转移归属，`rewind` 后按分支真实状态重建）；
  - `canManageChildren = hasDelegation && (canSpawn || hasAnyDescendants)`；
  - `canComm = hasDelegation && (delegation.allowCommunication === true || canManageChildren)`（同步修正 TS `selection.ts`：不再用 `hasTreePeers` 越权打开，也不再向叶节点暴露 `CONVERSATION_CANCEL_TOOL`）；
  - 挂载映射：
    - `conversation_spawn` → `canSpawn`
    - `conversation_cancel`、`conversation_close` → `canManageChildren`
    - `conversation_observe`、`conversation_ask`、`conversation_send` → `canComm`
- **3 档精确同源 Layer 4a 协作提示词（消除 `delegation.md` 泄露未挂载 `conversation_spawn` 的规格矛盾）**：
  1. `canSpawn === true`：挂载完整 `delegation.md`（覆盖全部 6 工具：`spawn`/`observe`/`ask`/`send`/`cancel`/`close`）；
  2. `!canSpawn && canManageChildren`（曾派生/承接后代但当前不再可派生）：挂载管理+通信提示词（仅覆盖 `observe`/`ask`/`send`/`cancel`/`close`，**绝不提及 `conversation_spawn`**）；
  3. `!canManageChildren && canComm`（纯通信叶节点）：挂载 `COMMUNICATION_ONLY_PROMPT`（仅覆盖 `observe`/`ask`/`send` 及 `acceptsSend`/`closedAt`/`target-closed -> conversation_ask`，**绝不提及 `conversation_spawn`/`conversation_cancel`/`conversation_close`**）。
- **工具返回回执**：
  - `{"conversationId": targetId, "lifecycle": "closed", "closedAt": <iso>, "closedSubtreeCount": <u64>, "alreadyClosed": <bool>}`；
  - 明确定义 **`alreadyClosed === (closedSubtreeCount === 0)`**（整棵目标子树均已关闭；若目标根本身已关闭但其下仍有未关闭孙对话，本次将其关闭并返回 `closedSubtreeCount >= 1, alreadyClosed: false`）。

### 3.2 Session 根对话存活不变量与前台统一回退

- **持久化 `session:meta.rootConversationId` 与旧盘面兼容（修复 P0-2）**：
  - TypeScript、Python、Rust 在 `createSession` 均持久化 `"rootConversationId": "main"` 于 `session:meta`（在 `rewind`/`updateMetadata`/`setForeground` 等更新中完整保留）；读取既有预 `0.17.0` v6 盘面记录时统一按 `meta.rootConversationId ?? "main"` 兼容，绝不硬编码字面量 `"main"` 作为业务比较目标；
  - **`createSession` 禁止 `retention: "ephemeral"` 根对话**：在装配创建会话时，若选中的根 Profile 声明 `retention === "ephemeral"`，MUST 以 `400 invalid-input`（`details: { field: "profile", reason: "root-must-be-persistent" }`）拒绝（子对话仍可自由使用 `ephemeral` Profile，如 `explore`），从而在结构上 100% 保证根对话不会自动关闭；
  - `Session.conversations().close(rootId)`、`rootHandle.close()` 及 TS `rootHandle.cancel({ closeConversation: true })` 一律以 **`409 cannot-close-root`**（`details: { conversationId: rootId }`）拒绝（Python 同步在 `util/codes.py` 登记 `"cannot-close-root": 409`）；
- **全路径前台回退**：提取共享内部助手 `maybeResetForegroundOnClose(state, closedIds)`——无论因 `conversations().close()`、`conversation_close` 工具、TS `cancel({ closeConversation: true })`，还是因 `ephemeral` 自动关闭（`complete_turn`/`fail_turn`/`cancel_conversation`），只要 `session:meta.foregroundConversationId` 落入已关闭集合，MUST 在同一原子提交中将其重置为 `session:meta.rootConversationId`。

### 3.3 收敛式、无竞态、取消安全的子树关闭协议（三语言齐平）

三语言统一公开 `Session.conversations.close(conversationId) -> ConversationRecord`（TS 新增于 `ConversationRegistryHandle` 与 `ConversationHandle.close()`，Python 升级 `registry.close`/`handle.close`，Rust 沿用 `registry.close`/`handle.close`）并共用同一收敛式子树关闭内核：

1. **前置检查**：校验会话未关闭且 `ensureCompatible()` 通过（修复 Rust P1-3）。
2. **引用计数内存关闭屏障 `closingConversations: Map<string, number>`（修复 P0-1、P0-3、P1-1）**：
   - 使用**引用计数 Map**（非普通 `Set`，避免并发重叠的 `close(P)` 与 `close(child_of_P)` 互相提前删掉屏障！）配合每调用独立的 RAII / `try...finally` 守卫（记录本调用递增过的去重集合，退出或被取消时精确递减，归 `0` 才移除）；
   - Round 1 在单写锁内：
     - 校验 `targetId` 存在（`404 conversation-not-found`）；
     - 校验 `targetId !== rootConversationId`（`409 cannot-close-root`）；
     - 若 `requiredAncestor` 非空（来自 `conversation_close` 工具），原子校验 `isDescendant(requiredAncestor, targetId)`（`403 not-descendant`，防 `reparent` TOCTOU）；
     - 以 **`includeClosed = true`** BFS 收集完整子树 `allSubtreeIds`（穿透已关闭中间节点）与非关闭子集 `targetIds`；
     - 为 `allSubtreeIds` 中本调用尚未登记的每个节点递增 `closingConversations` 引用计数！
   - **完整屏障拦截契约**：只要节点在 `closingConversations` 中（计数 `> 0`）：
     - `submit`/`directive`/`resume`/`spawnChild`/`create`/`drainOneFollowUp`/`compact`/`setForeground`/`startTurn` → `409 conversation-closed`；
     - `conversationSend` / `postEvent` → `409 target-closed`（与已关闭目标错误码完全一致：`postEvent` 仅 `{ conversationId }`，`conversationSend` 附纯结构化字段）；
     - `reparent(conversationId, newParentId)` 校验 **`conversationId` 与 `newParentId` 两者** → `409 conversation-closed`；
     - `rewind` → `409 rewind-busy`；`rebind` → `409 session-busy`；`whenIdle` → 在 `closingConversations` 非空期间持续等待直至关闭提交完成；`SidebandCommit.recordSyntheticExchange` 对处于 `closingConversations` 或 `lifecycle === "closed"` 的目标直接跳过写入（防止并发 `conversation_ask` 回填孤儿 `stagedBackfills` 毒化 `pointReady()`/`rewind`）；
     - 有此屏障兜底后，收敛在 `<= 2` 轮内确定性终止，彻底移除未立项的 `409 close-convergence-exceeded`。
3. **全子树运行时静默（优先于已关闭快路径，修复 P0-1、P0-3、P1-1）**：
   - **在检查 `targetIds.isEmpty() && !needsFgReset` 早退之前**，先对 **`allSubtreeIds`** 全部节点检查是否存在活 `driver` 或活 `compaction`；若存在则释锁中止并等待全部退出（每 driver 经 `abortLock` 序列化 `abortForCancel`），再回循环复查；
   - `TurnDriver` 退出后 `schedulePostTurnDrain` MUST 守卫 `if !cancelled && !closing`（修复 P0-3）；
   - `startTurn` 进入循环前及 `resumeRecoveredInteractions` 前 MUST 再次原子核验 `lifecycle !== "closed"` 且不在 `closingConversations` 中（修复 P0-1）。
4. **单次原子持久化收口（修复 P0-2、P0-5、P1-1、P2-3、P2-4）**：
   - 确认 `allSubtreeIds` 零活跃 driver/compaction 后，经共享 `settleConversationForStopLocked` 单次原子提交全部 `targetIds`：
     - 结算未决 HITL 交互、排队 `pending_directive`、排队 `conv:<tid>:inbox:*`（置为 `cancelled`/丢弃）、`running` turn、`running` call（`cancelled`/`result-unknown`）、未配对 `assistant(toolCalls)`；
     - **结算孤儿 `pending` `attempt:*`（三语言按各自记录模型对齐，修复 P0-2 & P1-1）**：解析尝试归属 `(conversationId, purpose)`（Python/Rust 直接读 `attempt` 记录，TS 关联伴生 `request:<requestRef>` 记录），仅对 `conversationId === tid && status === "pending" && purpose ∈ {"turn", "compaction", "recall"}` 的尝试按本语言取消终态收尾（TS 同步结算 `purpose ∈ {"compaction", "recall"}` 的孤儿 `running` `sideband:<runId>` 记录），**严禁触碰合法并发只读 `"sideband"` / `"probe"` 尝试**；
     - 清除 `pauseReason`/`pauseNote`，清空 `stagedBackfills = []`，写入 `lifecycle = "closed"`、`closedAt = stamp`、`updatedAt = stamp`，并调用 `maybeResetForegroundOnClose`；
     - 有业务结算时经 `commitWithTimelinePoint(..., "conversation-turn")` 落盘，纯空闲关闭经 `commitChanges` 落盘（不新建冗余安全点，已在 `conversation-runtime/spec.md` 明文声明）。
   - **全写路径 `closed` 守卫（修复 P0-5、P2-2、P2-3）**：
     - `completeTurn` / `failTurn` 同时校验 `lifecycle !== "closed" && turn.status === "running"`；
     - `commitCallTerminalWithParts`、游离 approval monitor（纳入 `TurnScheduler` 取消追踪）、`commitBatchReceipts`、`sampling` Commit 1、`settle` 写回、`task_board` 与 `collaboration` 回执提交均守卫 `lifecycle !== "closed"`（且协作工具分支在已取消时同步检查取消标志）。
5. **取消安全的提交后清理 & `ephemeral` 自动关闭完整性（修复 P0-5、P1-2）**：
   - 离开单写锁后**立即同步执行** `interactions.finalizeSettledRecords` 与 `notifyStateChange()`（严禁排在任何 `.await` 之后）；
   - 对 `allSubtreeIds` 全部节点取消安全地执行 `backgroundTasks.stopConversation(tid)`（清含 `detached` 后台任务；Rust 使用受保护清理任务且 `Session::close()` 排空所有后台任务），并修复 Rust `background.rs:217` 竞态（`else { handle.abort(); }`）；
   - **`ephemeral` 自动关闭完整性**：`ephemeral` 对话在 `completeTurn`/`failTurn`/`cancel` 自动转 `closed` 时，在同一原子批次内同步取消该对话全部 `status === "queued"` 的 `pending_directive` 与 `conv:<cid>:inbox:*`、清空 `stagedBackfills = []`（并清空内存指令队列，防止 `pointReady()` / `rewind` 永久被毒化）、调用 `maybeResetForegroundOnClose`，并在退出 teardown 时同步执行 `backgroundTasks.stopConversation(cid)`。
6. **`conversation_cancel` 与 TS `cancel` 语义三语言对齐（修复 P0-3、P1-6）**：
   - 三语言 `conversation_cancel` 与默认级联 `cancel()` 均**绝不永久关闭 `persistent` 目标或后代**（修复 TS `conversation.ts:748` / `session.ts:1374` / `directive.ts:578` 将 `persistent` 永久关闭的历史偏差！），均在单写锁内原子校验 `requiredAncestor`，均以 `includeClosed = true` 穿透已关闭中间节点，且不对已关闭节点写冗余 `conversation_change`；
   - TS 特有 `cancel({ closeConversation: true })` 同步拒绝根对话（`409 cannot-close-root`），非根目标复用同一收敛式关闭、前台回退与 detached 后台任务清理语义。

### 3.4 可发送性元数据与纯结构化错误回执（Decision A2）

1. **`ObserveItem` 与 `conversation_spawn` 扩展**：
   - `conversation_observe` 每项快照新增 `acceptsSend: boolean`（`lifecycle !== "closed"`；`paused` 为 `true`）及已关闭时的可选 `closedAt?: string`；
   - `conversation_spawn` 成功回执新增 `acceptsSend: true`。
2. **纯结构化 `details`（零散文 `details.hint`）**：
   - `conversation_send` 命中已关闭目标报 `409 target-closed`，`details` 严格仅含 `{ conversationId, retention, canAsk: true, closedAt? }`；
   - 宿主 `session.postEvent` 命中已关闭目标保持既有 `409 target-closed` 且 `details` 仅含 `{ conversationId }`（不混入面向模型的 `canAsk`）；
   - `max-active-children`（`409`）保持既有纯结构化配额字段（`{ parentId, limit }` 等），绝不在宿主 `conversations().create()` 泄露模型工具名；
   - 自指投递保持既有 `400 self-target-forbidden`。
3. **能力感知、有界、保 `details` 的协作工具错误回执（修复 P1-4、P2-1、P2-2）**：
   - `collaboration_error_receipt_and_record(err, callerCanSpawn)` 统一服务全部协作工具错误分支：
     - 模型错误先经 `publicDiagnostics(err.code, err.details)` 脱敏；
     - 仅面向模型工具回执生成精简单句 `error.message`（绝不写入 `details.hint` 双倍重复）：
       - `target-closed`：`callerCanSpawn === true` 提示只读用 `conversation_ask` 或新任务用 `conversation_spawn`；叶节点 `callerCanSpawn === false` 仅提示 `conversation_ask`；
       - `max-active-children`（仅 `conversation_spawn` 回执分支）：提示用 `conversation_close` 回收已完成持久化子对话；
     - `boundedErrorReceiptAndRecord(code, message, details)` 严格按 `serializedInnerJsonBytes <= ERROR_CONTENT_MAX_BYTES` 校验回执与 `CallRecord.error`：快路径同样将 `code` 限幅至 `<= 256` 序列化 UTF-8 字节；超限时**先在保留 `details` 的前提下按 UTF-8 码点二分截断 `message`**，仅当剥离 `message` 后 `details` 自身仍超预算时才丢弃 `details`。

---

## 4. Pillar 3：Rust `reqwest` TLS Feature 解耦修补（仅 Rust 构建配置）

```toml
reqwest = { version = "0.13", default-features = false, features = ["json", "stream", "http2"] }

[features]
default = ["default-tls"]
default-tls = ["reqwest/default-tls"]
rustls-no-provider = ["reqwest/rustls-no-provider"]
mcp = ["dep:rmcp"]
```

- 默认构建（`default = ["default-tls"]`）开箱支持 HTTPS；`--no-default-features` 零 TLS 依赖、纯 HTTP 测试零 panic；`default-features = false, features = ["rustls-no-provider"]` 供宿主自装 `ring` 并彻底去除 `aws-lc-sys`；`--all-features` 完全可叠加。同步更新 `rust/README.md`、`rust/src/llm/README.md`、`rust/src/llm/proxy.rs` 与 `rust/openspec/specs/native-runtime/spec.md`。

---

## 5. 兼容性、受影响既有测试清单与版本规划

- **版本与 Schema**：整体与三语言包统一升至 **`0.17.0`**；升版 5 项共同 Schema（`model-catalog@0.9.0`、`sideband-and-collaboration@0.3.0`、`conversation-delegation@0.9.0`、`conversation-runtime@0.9.0`、`tool-conversations@0.13.0`）；`SESSION_SCHEMA_VERSION = 6`、`INDEX_VERSION`、`implementationHash` v6 保持不变。
- **须按新合同定向更新的既有测试（严禁放宽无关断言）**：
  1. 合成线格式投影更新：`typescript/test/synthetic-reasoning-wire.test.ts`、`typescript/test/v0-5-0-protocols-multimodal-and-watch.test.ts`、`python/tests/test_provider_wire_and_lock.py`、`python/tests/test_v0_5_0_protocols_multimodal_and_watch.py`；
  2. `openai-responses` 相邻 `user` 合并更新：`typescript/test/v0-11-1-openai-responses-reasoning-and-synthetic.test.ts:758-765`、`rust/src/llm/openai_responses.rs:1914-1955`；
  3. TS 叶节点 `conversation_cancel` 收紧挂载更新：`typescript/test/collaboration-ask-send-observe.test.ts:188-238`；
  4. Rust `v0_16_1_*` & `v0_16_2_*` 整合迁入 `v0_17_0_*`（同步加入 `rust/scripts/check-package.py` `REQUIRED_ENTRIES` 连同 `src/llm/projection.rs`，并在源码外消费者用例中核验 `conversations().close(...)` 与 `409 cannot-close-root`）。
