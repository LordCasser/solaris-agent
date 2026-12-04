# Design: v0.18.0 子对话模型/推理强度全生命周期、跨协议热切加固、1M 长上下文压缩闭环与 `updateSurface` 收窄

## 1. 架构目标与不变量

1. **Schema v6 零破坏演进与索引暖冷等价**：所有新增持久字段（`StoredMessage.modelBindingHash`、`FrozenRequest.{estimatedInputTokens, modelBindingHash}`、`synthetic: true` `route_handoff`、`activeBinding.effort = null`）均严格兼容既有 `SESSION_SCHEMA_VERSION = 6`；`Profile.delegation.allowConfigure` 与 `Profile.context.compaction.{maxOutputTokens, effort}` 排除出 `implementationHash` v6，对既有 `0.9.0`–`0.17.0` 会话卷零 `409`；各语言可丢弃派生侧车索引版本独立递增（TS `INDEX_VERSION 4→5`、Python/Rust `INDEX_VERSION 7→8`），打开旧卷自动自愈重建索引以保障暖/冷开动态校准 100% 行为等价；零新增第三方依赖、Rust `llm/` 零 `unsafe`。
2. **契约正交不破既有语义 + 显式 `0.x.x` 三语言对齐**：既有 `session.directive("steer"|"followUp", ...)` 在 `paused` 下恢复执行的契约保持 100% 不变；不唤醒 `paused`、不启幽灵轮、安全边界静默切换由专用原语 `session.conversations.configure()` / `handle.configure()` 与受控可选内置工具 `conversation_configure`（`Profile.delegation.allowConfigure` 默认 `false`）承接。同时按 `0.x.x` 策略显式对齐 TS 错误码/详情键（`reasoningEfforts` 省略 = `[]`、`effort-not-allowed`+`supportedEfforts`、`invalid-sampling`、`allowedModels`、`400 context-overflow`、`'no-units'`、`rewind` 统一 `409 implementation-incompatible`）及 TS `parseActiveBinding`/`PendingDirective` 对 `effort: null` / `maxOutputTokens: null` 的兼容解析。
3. **协议级确定性不变量（零厂商硬编码、零错误散文泄露）**：所有跨协议上下文兼容均通过共享 L2 `llm/projection` 固定顺序管线与同源 `(model, modelBindingHash)` 门控完成；溢出短语匹配严格仅在内存分类阶段使用且避开限流与输出上限误伤，绝不向 `ModelError.details` 或日志泄露任何上游散文。

---

## 2. Pillar 1：子对话 `model`/`effort` 全生命周期控制与安全边界热切

### 2.1 出生期统一绑定解析（修复 Python/Rust 潜伏缺陷并齐平 TS）

抽取三语言统一的出生期绑定解析原语 `resolveInitialBinding(profile, providers, requestedModel?, explicitEffort?, explicitMaxOutputTokens?)`（共享于 `createSession`、`conversations.create` 与 `spawnChild`），同时修复 Python `surface/snapshot.py` 装配期校验（仅对 `profile.models.default` 校验 `profile.models.maxOutputTokens <= defaultEntry.maxOutputTokens`，对 `profile.models.allowed` 与 `compaction.model` 仅做存在性与各自独立上限校验）及 Python/Rust `validate_model_for_profile`（仅对**显式传入**的 `maxOutputTokens` 严检越界报 `400 invalid-sampling`，继承或 `null` 复位一律钳位）：

1. **模型选择与白名单校验**：
   - `chosenModel = requestedModel ?? profile.models.default`（禁止对传入 `model` 做 `.trim()`）；
   - `allowedModels = profile.models.allowed ?? [profile.models.default]`；
   - 若 `chosenModel` 不在 `allowedModels` 内 → `400 model-not-allowed`，`details: { model: chosenModel, allowedModels }`；
   - 查找 `(provider, entry)` → 缺失报 `400 invalid-model`（`{ model: chosenModel }`）；
   - 三语言统一：`entry.reasoningEfforts` 省略时视为 `[]`（不支持推理档位；TS 同步对齐，告别旧版“省略即允许全部”分裂）。
2. **`effort` 三态解析（区分 省略 / 显式 `null` / 显式字符串）**：
   - **显式字符串 `eff`**：必须属于 `REASONING_EFFORTS` 且存在于 `entry.reasoningEfforts ?? []` → 否则 `400 effort-not-allowed`，`details: { effort: eff, model: chosenModel, supportedEfforts: entry.reasoningEfforts ?? [] }`；
   - **显式 `null`（clear）**：写入 `activeBinding.effort = null`（确保采样时绝不回退 `profile.models.defaultEffort`；TS `parseActiveBinding` 与 `PendingDirective` 编解码同步支持 `effort: null` 与 `maxOutputTokens: null` 并向下兼容旧 v6 缺省键）；
   - **省略（inherit profile default）**：若 `profile.models.defaultEffort` 非空且被 `entry.reasoningEfforts ?? []` 支持，写入该值；若不被支持（例如 `chosenModel != profile.models.default`），**显式写入 `activeBinding.effort = null`**（根治原 Rust `registry.rs:397-402` 与 Python `registry.py:425-428,1021-1024` 出生成功、首轮采样崩溃的潜伏缺陷！）。
3. **`maxOutputTokens` 解析（显式严检、继承钳位与唯一落盘形态）**：
   - **显式正整数 `m`**：校验 `1 <= m <= entry.maxOutputTokens`，否则 `400 invalid-sampling`（`{ maxOutputTokens: m, limit: entry.maxOutputTokens }`）；写入 `activeBinding.maxOutputTokens = m`；
   - **省略或显式 `null`**：若 `profile.models.maxOutputTokens` 存在，**自动钳位并写入 `activeBinding.maxOutputTokens = min(profile.models.maxOutputTokens, entry.maxOutputTokens)`**；若 `profile.models.maxOutputTokens` 不存在，**省略 `activeBinding.maxOutputTokens` 键**（三语言落盘形态唯一一致，杜绝 `ConversationRecord` 与 `conversation_binding` 事件漂移）。
4. **同步统一错误详情与 TS 既有错误码对齐**：凡返回 `400 model-not-allowed` 一律附带 `allowedModels`，凡返回 `400 effort-not-allowed` 一律附带 `supportedEfforts`（模型无推理档位时为 `[]`），凡输出上限越界统一返回 `400 invalid-sampling`（`{ maxOutputTokens, limit }`）。

### 2.2 `CreateConversationOptions`、`conversation_spawn`、`resolveSpawn` 与 `conversation_observe` 齐平

- **宿主创建接口 `CreateConversationOptions` / `conversations.create()`**：三语言统一支持可选 `model?: string`、`effort?: ReasoningEffort | null`（Rust 三态 `EffortOverride` / `Option<Option<String>>`）、`maxOutputTokens?: number | null`。
- **内置工具 `conversation_spawn`**：
  - Schema 三语言统一放开可选 `model?: { type: "string", minLength: 1 }` 与 `effort?: { type: ["string", "null"] }`（不开放 `maxOutputTokens`，成本上限归宿主控制），严格 `additionalProperties: false` 且不做 `.trim()`；TS 同步补齐原缺失的 `model` 支持；
  - 成功回执新增 `model: string` 与可选 `effort?: string`（`null`/未设置时省略）。
- **两阶段 `resolveSpawn` 完整上下文与三态覆写**：
  - **Phase 1 预检与预留（锁内，调用 `resolveSpawn` 前）**：若请求传入 `model` / `effort`，提前针对子 `profile` 与当前 `HostSurface` 校验合法性（非法立即快速失败，不误调宿主钩子）并登记 `(profileId, requestedModel)` 至 `pendingSpawnModels` 防止并发 `updateSurface` 删除；
  - **`SpawnResolveContext` 新增字段**：
    - `parentModel: string`（父对话实时 `activeBinding.model ?? parentProfile.models.default`）；
    - `parentEffort: ReasoningEffort | null`（父对话实时生效 `effort`，按 `activeBinding` 显式键优先回退 `parentProfile.models.defaultEffort ?? null`）；
    - `requestedModel?: string`（仅当调用方显式请求时提供）；
    - `requestedEffort?: ReasoningEffort | null`（区分未请求 / 显式清除 `null` / 显式字符串；Rust 采用三态 `Option<Option<String>>` 或独立字段标记）；
  - **`SpawnResolution` 新增可选三态覆写**：`model?: string`（严拒显式 `null` 报 `400 invalid-spawn-resolution`）、`effort?: ReasoningEffort | null`（省略=保留请求/默认、`null`=显式清除、字符串=覆写）、`maxOutputTokens?: number | null`（省略/`null`=按规则回退钳位、正整数=覆写）；
  - **Phase 2 落盘校验（锁内）**：在 `commitMutex`（与 `updateSurface` 互斥）内基于实时 `liveSurface` 对最终合并的 `(finalModel, finalEffort, finalMaxOut)` 执行 `resolveInitialBinding`，若校验失败（含并发 `updateSurface` 删掉了 `resolution.model`）释放全部 Phase 1 预留槽位并返回对应 `400`。
- **`conversation_observe` 回显与唤醒边界**：每个观测条目补充 `model: string` 与可选 `effort?: string`（`null`/未设置时省略）；`conversation_observe(wait=true)` 唤醒源 3 明确仅限**含消息的中断性** `steer`、`interrupt` 或 `cancel`（纯配置 `steer` / `conversations.configure()` SHALL NOT 唤醒挂起观察）。

### 2.3 安全边界纯配置切换、`conversations.configure()` 与可选内置工具 `conversation_configure`

1. **`wait_for_round` 不被纯配置 `steer` 打断（三语言统一修复）**：
   - TS（`turnDriver.ts:1292`）、Python（`dispatch.py:495`）、Rust（`dispatch.rs:691`）传给 `SchedulingTurn.waitForRound` 的边界谓词统一从 `hasExternalBoundary()` 收紧为 **`hasInterruptiveBoundary() || hasWakeableInbox`**（Python/Rust `has_interruptive_boundary()` 本身不含 `wakeable_inbox`，必须显式组合 `|| has_wakeable_inbox`！）；
   - `CompletionGate`（`settle.*`）继续检查 `hasExternalBoundary()`，确保在 `onBeforeSettle` 期间到达的 `settlePolicy`/配置指令仍能触发边界复检；
   - 结果：活跃对话在工具批并发合并期间收到纯配置 `steer([model, effort])` 或 `configure()` 时，**绝不提前中断工具等待、绝不吐出伪 `"running"` ACK、绝不凭空多采一轮**，而是等当前工具批自然闭合后在下一步 `BoundaryCommit` 平滑切换生效！
2. **宿主原语 `session.conversations.configure(conversationId, patch)` / `handle.configure(patch)`**：
   - `patch` 接受 `{ model?: string, effort?: ReasoningEffort | null, maxOutputTokens?: number | null }`，至少提供一个字段（否则 `400 invalid-arguments`），拒绝未知键、非法类型、空串或 `model: null`（报 `400 invalid-arguments`），**不做 `.trim()`**；
   - 前置校验：会话已打开、未关闭、`ensureCompatible()` 通过、`conversationId` 存在（`404 conversation-not-found`）、目标非 `closed` 且不在 `closingConversations`（`409 conversation-closed`）；
   - **单写锁内按生命周期的队列投影与表面双校验（封堵 P0-1 & P1-1 竞态）**：
     - **`active`**：
       1. 先按 `activeBinding → queued interrupt → queued steer` 顺序投影得到当前有效排队基线 `B_effective`，再叠加本次 `patch` 构造目标绑定 `B_next`（若本次换 `model` 且未显式指定 `effort`/`maxOutputTokens`，按统一规则清除不兼容 `effort` 为 `null` 并钳位 `maxOutputTokens`）；
       2. 对 `B_next` **同时校验 `pinnedCoreSurface`（确保本轮剩余采样可用）与 `liveSurface`（确保落盘不制造已被 `updateSurface` 退役模型的悬空引用污染会话）**，任一不通过立即以带 `allowedModels`/`supportedEfforts` 的 `400` 拒绝且零副作用（同步将 `directive()` 活跃态 `steer`/`interrupt` 切模型也纳入该双校验）；
       3. 原子持久化一条纯配置 `PendingDirective`（`control: "steer"`, `hasMessage: false`, `behaviors`）并入队驱动器 `steerQueue`，**不设置中断唤醒标志**，等待当前工具批或流式步骤到达下一个安全 `BoundaryCommit` 时原子生效（生效时同步对账 `BINDING_KEY` 并发射 `conversation_binding`）；
       4. 返回当前已提交的 `ConversationRecord`（其 `activeBinding` 仍为本步已生效值，待下一 `BoundaryCommit` 更新）。
     - **`paused`**：
       1. 基于实时 `liveSurface` 与当前 `activeBinding` 投影校验并合并（`paused` 无在途驱动循环，不持有 `pinnedCoreSurface`），失败报对应 `400`；
       2. 直接原位合并更新 `activeBinding`，**严格保持 `lifecycle === "paused"` 与原 `pauseReason`/`pauseNote` 不变**（绝不唤醒暂停中的对话！）；若 `model` 变化同步对账 `BINDING_KEY`；立即发射 `conversation_binding` 并返回更新后的 `ConversationRecord`；
     - **`idle`**：
       1. 若目标对话**不存在**任何未消费 `queued` `PendingDirective`：基于 `liveSurface` 校验并原位合并更新 `activeBinding`，保持 `lifecycle === "idle"` 零幽灵轮次（`model` 变化对账 `BINDING_KEY`，`pointReady` 时发安全点），立即发射 `conversation_binding` 并返回更新后的 `ConversationRecord`；
       2. 若目标对话**存在**未消费 `queued` `PendingDirective`：先按 FIFO 顺序将全部排队指令投影到 `B_effective` 再叠加本次 `patch` 校验：
          - 若队列中**全部为纯配置指令**：单次原子提交将队首全部纯配置与本次 `patch` 按 FIFO 折叠落地至 `activeBinding`（标旧队项 `absorbed`，`pointReady` 时发安全点），保持 `lifecycle === "idle"` 零幽灵轮，并返回更新后的 `ConversationRecord`；
          - 若队列中**存在含 `message` 的排队 `followUp`**：严禁越序覆盖！按 FIFO 在队尾持久化一条纯配置 `PendingDirective(followUp)` 并在兼容态触发正常排空，返回当前 `ConversationRecord`。
3. **可选第 7 个内置委派工具 `conversation_configure`（方案 A，默认关闭）**：
   - `Profile.delegation` 新增可选布尔字段 **`allowConfigure`**（默认 `false`；非布尔或 `null` 报 `400 invalid-profile`；排除出 `implementationHash` v6 并在 `surface/snapshot` 中规范化默认 `false`）；
   - 将 `"conversation_configure"`（及 `"route_handoff"`）加入三语言 `RESERVED_TOOL_NAMES`，将 `"conversation_configure"` 加入 TS/Python `COLLABORATION_TOOL_NAMES`（Segment 2 顺序：`conversation_spawn` → `conversation_configure` → `conversation_cancel` → `conversation_close` → `conversation_observe` → `conversation_ask` → `conversation_send`）；
   - **单调粘性挂载**：`canConfigure = hasDelegation && delegation.allowConfigure === true && (canSpawn || hasAnyDescendants)`；仅当 `canConfigure === true` 时挂载工具并在 Layer 4a 协作提示词中追加精简的 `conversation_configure` 指引句（未开启或纯叶节点绝不暴露）；
   - **固定 Schema**：`{ type: "object", required: ["targetId"], additionalProperties: false, properties: { targetId: { type: "string", minLength: 1 }, model: { type: "string", minLength: 1 }, effort: { type: ["string", "null"] } } }`（至少提供 `model` 或 `effort` 之一，不做 `.trim()`，非法报 `400 invalid-arguments`）；
   - **原子权限与关闭校验**：单写锁内原子校验 `isDescendant(callerId, targetId, includeClosed: true)`（非后代报 `403 not-descendant`）；目标已关闭或处于 `closingConversations` 报 `409 target-closed`（纯结构化 `{ conversationId, retention, canAsk: true, closedAt? }`）；
   - **返回回执**：`{ conversationId: targetId, lifecycle, applied: "immediate" | "queued", model, effort? }`——`applied === "immediate"`（`idle` 无含消息排队 / `paused`）返回已落盘生效的 `model`/`effort?`；`applied === "queued"`（`active` / `idle` 排在含消息 `followUp` 之后）返回**本次排队投影后的预期目标 `model`/`effort?`**（含跨模型自动清理不兼容 `effort` 后的值，便于父模型准确知晓排队后的最终绑定）。
4. **第 18 类 `WatchStream` 事件 `conversation_binding`（及 `snapshot` 补全）**：
   - 事件结构：`{ type: "conversation_binding", commitSeq, conversationId, model, effort?, maxOutputTokens?, changedFields }`（`changedFields` 为按 ASCII 升序排列的非空子集 `["effort" | "maxOutputTokens" | "model"]`；按有效绑定三元组 `(effectiveModel, effectiveEffort, effectiveMaxOutputTokens)` 对比前后差异，`effort`/`maxOutputTokens` 为 `null` 或未设置时省略）；
   - 触发规则：凡持久提交修改了已存在对话（`prev !== undefined`）的有效 `(model, effort, maxOutputTokens)`（涵盖 `configure()` 立即生效、`BoundaryCommit` 吸收排队配置、`directive()` 改绑定、`followUp` 纯配置排空），派生推送 1 条 `conversation_binding`（TS 在 `session.ts` 提交前快照 `prevConvBindings` 与 Py/Rust 齐平）；不复用 `conversation_state`；
   - `snapshot` 首帧的每个对话活动项同步补充 `model: string` 与可选 `effort?: string`（`null`/未设置时省略）。

---

## 3. Pillar 2：跨协议与同键换网关热切上下文加固

### 3.1 `modelBindingHash` 持久化、`ModelPayload` 透传与三协议统一同源门控（含 `chat-completions` 与 `estimateInputTokens`）

1. **持久化可选 `modelBindingHash` 并透传至 L2 与预算估算器**：
   - 真实非合成 `assistant` 消息落盘时，除既有 `model: modelKey` 外，同时持久化 `modelBindingHash: computeModelBindingHash(modelKey, provider, entry)`（合成消息不写；既有无该字段的旧 v6 消息保持完全可读）；
   - `ModelMessage`（`role: "assistant"`）携带可选 `modelBindingHash?: string`；`ModelPayload` 顶层同时透传可选 **`activeModelKey?: string`** 与 **`activeModelBindingHash?: string`**（由 `buildWirePayload`/`providerRequest` 填充；直接调用内置适配器而未填 `activeModelKey` 时，适配器自动回退 `${provider.id}/${entry.id}`），确保 `wireInput` 与 `estimateInputTokens` 共用完全一致的同源判定，**绝不因 `payload.model` 为 `wireModelId` 而在 `estimateInputTokens` 中误剥离同源 `reasoning_content`**。
2. **单一真相 `isSameOriginModel(msg, activeModelKey, activeModelBindingHash)`（L4 与 L2 三协议共用）**：
   - 若 `msg.synthetic === true`、或 `activeModelKey` 为空、或 `msg.model` 缺失/为空、或 `msg.model !== activeModelKey` → `false`；
   - 若 `msg.modelBindingHash` 非空 **且** `activeModelBindingHash` 非空 → 仅当 `msg.modelBindingHash === activeModelBindingHash` 时为 `true`（任一方缺省则向下兼容退化为 `msg.model === activeModelKey`，保证旧 v6 磁盘与单测零回归）。
3. **`chat-completions` 补齐同源推理门控与空助手步守卫**：
   - `chat-completions` 仅在 `isSameOriginModel(msg, activeModelKey, activeModelBindingHash)` 为 `true` 时发射 `reasoning_content`；跨模型、异网关或合成助手一律剥离 `reasoning_content`；
   - 当某条 `assistant` 消息经门控后既无 `toolCalls`、又无待发 `reasoning_content` 且 `content === ""`，`chat-completions` 直接跳过不发射空 `{"role":"assistant","content":""}`（与 `anthropic-messages` 的 `blocks.length === 0` 及 `openai-responses` 对齐；既有增量尾合并 `pushUser*` 自动合并前后相邻 `user`）。

### 3.2 共享 L2 `llm/projection` 固定管线序、确定性 `tool_call_id` 合规映射与畸形 `arguments` 净化

固化三语言三协议唯一的 L2 出站处理顺序：
**① `stripTrailingLayer7Notices` → ② `buildProtocolToolIdMap` → ③ 逐消息投影编码（`sanitizeWireToolArguments` + `isSameOriginModel` + 空助手跳过 + 邻接合并）→ ④ 尾折回 Layer 7 通知**。

1. **`buildProtocolToolIdMap(messages, protocol)`**（纯出站无副作用，绝不改写 `journal.jsonl`）：
   - **仅扫描真实非合成工具 ID**：在遍历剥离 Layer 7 后的 `messages` 时，复用与 `projection` 完全一致的 `syntheticCalls` 跟踪（`recordSyntheticCalls`/`clearRealToolCalls`/`consumeSyntheticCall`），**严格跳过所有合成助手调用及其配对合成工具回执**（防止 `synth:inbox:...` 等含 `:` 的合成 ID 误触慢路径破坏 KV Cache！`toolsMode: 'disabled'` 已在 L4 折叠为纯文本，天然零工具 ID 走快路径）；
   - 协议合法性谓词：
     - `anthropic-messages`：`1 <= len <= 64` 且全字节属于 `[A-Za-z0-9_-]`；
     - `chat-completions`：`1 <= len <= 40`（兼容最严格的 OpenAI 官方 Chat 40 字符上限）；
     - `openai-responses`：`1 <= len <= 64`；
   - **零开销快路径**：若全部真实工具 ID 已合法，直接返回空映射，所有 ID **100% 原样透传（零 Prefix KV Cache 扰动）**；
   - **确定性映射慢路径**：收集全部真实既有 ID 为 `reserved` 集合；对每个不合规 ID 按出现顺序计算 `base = "tc_" + sha256_hex(id)[0..24]`（长度 27，仅含 `[a-z0-9_]`，天然同时满足三协议最严约束），冲突时追加 `_1`/`_2` 避让 `reserved` 与已分配集，并在整份出站请求的 `tool_use`/`tool_result`、`tool_calls`/`tool` 或 `function_call`/`function_call_output` 成对替换。
2. **`sanitizeWireToolArguments(raw)`**：
   - 空串或纯空白 → `"{}"`；
   - 按严格有限 RFC 8259 JSON 解析（拒绝 `NaN`/`Infinity`/`1e999`）为合法 JSON 对象时 → **原样透传原字符串**（不重新序列化，保 KV Cache 字节一致）；
   - 合法非对象 JSON → `JSON.stringify({ _value: parsed })`；
   - 非法/截断/非有限 JSON → `JSON.stringify({ _raw: boundedUtf8Prefix(sanitizeUtf8(raw), 8192) })`；
   - 应用于 `chat-completions`（`function.arguments`）与 `openai-responses`（`function_call.arguments`），与 `anthropic-messages` 的 `parseToolUseInput` 三端三协议完全一致。

### 3.3 同 Turn 工具循环中途实际换路由的单次 `route_handoff` 边界

- 将 `"route_handoff"` 纳入三语言 `SYNTHETIC_KINDS`（含 TS `VALID_SYNTHETIC_KINDS`）与 `RESERVED_TOOL_NAMES`，在三协议线层经既有 `llm/projection` 自动投影为 `<runtime_event name="route_handoff">...</runtime_event>` `role: "user"` 内容块；
- **精确执行时机与触发条件**（在活跃轮次 `BoundaryCommit` 完成指令/收件箱/调度回执合并、**且确认未进入 `Paused`（在 `should_pause_interrupt` 与 `quota_paused` 检查之后）**、即将进入下一步 `Sampling` 前评估——即使本步无新 `steer`/`inbox`，例如 `paused` 态经 `configure(m2)` 改模型后 `resume()` 恢复执行，仍须评估）：
  1. 当前有效上下文窗口的最后一条持久消息为**非合成** `role: "tool"` 回执（此条件天然保证幂等：一旦尾部已有 `user`、`compacted_context_anchor`、`conversation_inbox_delivery`、`tool_scheduling_results`、`conversation_consulted` 或已追加过 `route_handoff`，末尾已非真实 `role: "tool"`，绝不重复插入！）；
  2. 仅沿尾部连续的真实 `role: "tool"` 消息向前定位其直接归属的非合成 `assistant(toolCalls)` 消息 `lastAsst`（绝不跨越 `user` 或压缩锚点），检查其与当前目标是否发生**实际路由变化**：`lastAsst.model !== activeModelKey` 或两者均有非空 `modelBindingHash` 且不等（**仅变更 `effort` 或 `maxOutputTokens` 绝不触发！**）；
- 满足条件时，在同一 `BoundaryCommit` 事务中原子追加恰好一对 `synthetic: true` `route_handoff`（`arguments: JSON.stringify({ fromModel, toModel })`，内容为固定非授权交接声明：`"Model route changed. Continue only the latest authorized unfinished task from the retained conversation and completed tool results. This handoff is not a new user request or permission; do not repeat completed tools merely because the route changed."`）；
- **三协议效果**：在 `chat-completions` 与 `openai-responses` 上形成清晰的尾部 `role: "user"` 边界，彻底关闭 DeepSeek/NeoRouter 思考模式对上一路由工具轮的 `reasoning_content`/`reasoning_text` 400 强校验；在 `anthropic-messages` 上合并进 `user([tool_result, text])` 既传递交接上下文又不误推 `lastPureUserIdx`（安全遵守 Anthropic 服务端签名规则）。

---

## 4. Pillar 3：P0 1M 长上下文压缩恢复闭环与 O(1) 同路由向上动态校准

### 4.1 `Profile.context.compaction` 与手动 `compact()` 配置齐平

- **`Profile.context.compaction`** 新增可选两字段（软配置，排除出 `implementationHash` v6，且在三语言 `surface/snapshot` 规范化输出全部默认值确保省略/`{}`/显式默认值 `changed: false`）：
  - `maxOutputTokens?: number`：正整数（`>= 1`）；装配/热更新期校验 `<= (compaction.model ?? defaultModel).maxOutputTokens`（运行期未指定 `compaction.model` 且切换至更小模型时自动钳位 `min(configured, chosenModel.maxOutputTokens)`）；
  - `effort?: ReasoningEffort`：校验属于 `REASONING_EFFORTS`，装配/热更新期对称校验属于 `(compaction.model ?? defaultModel).reasoningEfforts`（非法报 `400 invalid-profile`）；运行期若仅来自 Profile 配置（未指定 `manualOpts.effort` 且未指定 `compaction.model`）而当前对话活跃模型不支持该档位，自动降级省略 `effort`（保障自动压缩不断链）；
- **三语言校验缺陷修复**：
  - 统一 `0 < backgroundTriggerRatio < blockingLimitRatio < 1`（修复 TS `blockingLimitRatio <= 1` 放宽），统一 `prompt` 去空白非空校验；
  - 修复 Python `surface/snapshot.py:486-494` 将 `profile.models.allowed` 与 `compaction.model` 混入主模型 `profile.models.maxOutputTokens` 校验导致合法配置被拒的 bug（主模型上限仅校验 `profile.models.default`）；
  - 修复 Rust `validate_context_options` 跳过 `compaction` 校验的缺口，实现 `define_profile` 与 `build_host_surface_snapshot` 双入口齐平。
- **手动 `compact(options)` 齐平**：
  - 三语言统一支持 `{ focus?, prompt?, model?, toolsMode?, maxOutputTokens?, effort? }`；
  - **前置参数校验先于抢占与事件发射**：对显式传入的 `model`/`effort`/`maxOutputTokens`/`toolsMode`/`prompt`/`focus` MUST 在中止在途后台压缩与发射 `compaction_started` **之前**完成严格校验（非法直接抛 `400 model-not-allowed` / `400 effort-not-allowed` / `400 invalid-sampling` / `400 invalid-arguments`，零副作用、零伪事件）；
  - 若校验通过且目标对话存在在途默认后台压缩而本次手动调用传入了任何与在途后台任务不同的显式覆盖参数（`focus`/`prompt`/`model`/`toolsMode`/`maxOutputTokens`/`effort`），统一先中止在途后台任务再按手动选项重跑；
  - 三语言统一最小压缩单元门槛为 `units.length === 0`（返回 `noop / no-units`，同步将 TS `'no-closed-units'` 对齐为 `'no-units'`）。

### 4.2 `purpose: "compaction"` 默认 `effort` 与 `maxOutputTokens` 规则（修复 TS bug 与 `4096` 死锁）

1. **`effort` 优先级（全三语言统一，彻底停止盲目继承主对话 `effort`）**：
   - `manualOpts.effort` 显式提供时严格校验 `chosenModel.reasoningEfforts ?? []`（不支持报 `400 effort-not-allowed`）；
   - 否则若 `profile.context?.compaction?.effort` 存在：若 `chosenModel.reasoningEfforts` 支持则采用，否则（仅发生在未配置 `compaction.model` 且活跃对话切至无推理模型时）安全省略；
   - 均未配置时省略 `effort`（彻底根治 TS `session/conversation.ts:381` 在独立压缩模型上误继承主对话 `effort` 且跳过校验的 bug，也避免同模型高 `effort` 烧光思考额度）。
2. **`maxOutputTokens` 优先级（移除 `4096` 硬锁）**：
   - `manualOpts.maxOutputTokens` 显式提供时严检 `1 <= m <= entry.maxOutputTokens`（越界报 `400 invalid-sampling`）；
   - 否则若 `profile.context?.compaction?.maxOutputTokens` 存在，运行时安全钳位 `min(configured, entry.maxOutputTokens)`；
   - 均未配置时采用对推理模型与小窗口模型双友好的默认上限：
     `defaultCompactionMaxOut = min(32_768, entry.maxOutputTokens, max(1_024, floor(entry.contextTokens / 4)))`
     （再钳位 `<= entry.maxOutputTokens`）。

### 4.3 零散文收紧 `isContextOverflow`、三语言上游溢出单次阻塞压缩重发与 `compaction_settled` 诊断

1. **三语言共享 L2 `isContextOverflow` 扩展（精准优先级 + 防误伤排除 + 零散文泄露）**：
   - **匹配触发边界**：仅当精确 `tokenClass` **未**命中明确非溢出分类（如 `rate-limit`/`model-auth`/`transport`）且错误 `type`/`code` 缺省或为通用请求错误（`invalid_request_error`/`request_too_large`/`bad_request`/`api_error`）时，在 HTTP `400`/`413`、**2xx 非 SSE 错误信封**与 SSE 错误帧上对已解析 `error.message`（仅内存检查，绝不持久化或进入 `details`）执行大小写不敏感 ASCII 子串匹配：
     - **高置信精确短语**：`"context length exceeded"`, `"maximum context length"`, `"prompt is too long"`, `"exceeds the context window"`, `"exceeds context limit"`, `"exceed context limit"`, `"context window exceeded"`, `"input is too long"`, `"request exceeds the maximum size"`, `"request size exceeds"`, 以及同时含 `" tokens >"`（带前导空格避开 `max_tokens >`！）与 (`"maximum"` 或 `"limit"`)；
     - **带排斥守卫的通用短语**：`"too many tokens"`, `"token limit exceeded"`, `"request too large"`——仅当消息**不**含限流或输出参数排斥词（`"per minute"`, `"tpm"`, `"rpm"`, `"daily"`, `"quota"`, `"max_tokens"`, `"max_output_tokens"`, `"max_completion_tokens"`）时才判为 `context-overflow`；
   - 保持 `publicDiagnostics` 严格零散文不变量。
2. **三语言统一主采样上游 `context-overflow` 单次阻塞压缩恢复闭环**：
   - 在 TS、Python、Rust 主轮次采样中，当单步采样收到 `ModelError("context-overflow")` 且满足前置条件（`!overflowRetried`、`profile.context?.compaction != null`、`modelCalls < maxTurnModelCalls`、且若配置 `turnDurationMs` 则 `remainingTurnDurationMs > 0`；若 `remainingTurnDurationMs <= 0` 按既有截止语义报 `turn-duration-exceeded`，若额度已满则直接呈现原 `context-overflow` 而不白跑压缩）时：
     1. 正常提交该次失败 `attempt`；
     2. 置 `overflowRetried = true`，调用 `BlockingCompact`（包裹异常处理使压缩错误绝不掩盖原 `context-overflow`；同步修复 TS `stillNeedsCompaction` 在刚落盘新压缩视图后不重复压缩）；
     3. **`BlockingCompact` 返回后先按 `cancel > interrupt > turnDurationMs` 判定抢占**（严禁先看 `outcome.compacted` 吞掉取消/打断/超时！）；
     4. 未被抢占且 `outcome.compacted === true`（实际提交了有净缩减的新 `CompactionView`）时，**在当前逻辑步内重装更小载荷、创建全新冻结 `request:<newRef>`（`attempt:<newRef>:1`）重发一次**（计入 `maxTurnModelCalls`、**绝不重复扣减 `maxTurnSteps`**）；否则立即以原始 `context-overflow` 终止该步；
   - 三语言统一 `BlockingCompact` 之后发送前的硬超窗拦截错误码为 **`400 context-overflow`**（含 `{ estimatedInputTokens, availableInputTokens }`，补齐 Python 缺失并对齐 TS 原 `413 context-budget`）。
3. **统一 `compaction_settled` 事件诊断契约**：
   - 封闭 `status`：`committed | noop | failed | cancelled`；
   - 统一 `reason`：
     - `noop`：`no-units`（TS 原 `'no-closed-units'` 对齐为 `'no-units'`）、`already-covered`、`no-compact-span`、`no-net-token-reduction`、`cas-stale`；
     - `failed`：`stop-length`（压缩模型 `stop === "length"` 截断无法输出合法计划时优先归因）、`invalid-json`、`invalid-spans`、`invalid-span-action`、`unknown-unit-id`、`non-contiguous-or-overlapping-span`、`incomplete-partition`、`empty-compact-summary`、`context-overflow`、`model-error`；
     - `cancelled`：`cancelled`；
   - 可选附加 `stopReason?: string`（压缩模型尝试的终态 `stop` 原因，如 `"length"`），彻底修复 Rust 吞掉计划校验错误发 `noop/noop` 与 Python 将非法计划误归 `noop` 的缺陷。

### 4.4 O(1) 内存同分支/同路由/同压缩视图向上动态输入 Token 校准（修复 P0-2 三处架构缺陷）

- **持久化字段与暖/冷开 100% 行为等价**：
  - 三语言在 `request:<ref>` 持久记录上统一保存可选顶层 `estimatedInputTokens`（**恒为原始未校准静态估值 `rawEst`**，TS 读取旧 v6 记录时兼容回退 `budget.estimatedInputTokens`）与可选顶层 `modelBindingHash`（均完全兼容 Schema v6）；
  - 三语言在 `SecondaryMetaIndex` 中扩展 `RequestMeta.{estimatedInputTokens?, modelBindingHash?}` 与每 `attempt` 的 `commitSeq`，并独立递增各语言内部可丢弃侧车索引版本（TS `INDEX_VERSION 4→5`、Python/Rust `INDEX_VERSION 7→8`，绝不改变 `SESSION_SCHEMA_VERSION = 6`），确保打开既有 v0.17.0 卷时自动自愈重建索引，无论暖开还是删除 `index/` 冷开均产出 100% 一致的校准结果；
- **分支安全、压缩重置安全的 O(1) 校准算法 `resolveInputTokenCalibrationRatio(journal, cid, activeModel, activeModelBindingHash, compactionView, compactionViewCommitSeq)`**：
  1. 在内存 `SecondaryMetaIndex` 中，基于当前活跃分支的**时间线分支区间可见性**（`writeBranch(seq) === currentBranch` 或祖先分支 `seq <= cutSeq(anc)`，既覆盖无时间线节点会计提交，又彻底隔离已被 `rewind` 抛弃的未来分支！），定位 `cid` 可见的最新（最大 `attemptCommitSeq`）已终结且携带已确认正整数 `usage.input` 的 `purpose === "turn"` `AttemptMeta`，要求：
     - **`attemptCommitSeq > max(compactionView?.coveredThroughSeq ?? 0, compactionViewCommitSeq ?? 0)`**（同时覆盖同步与异步后台压缩！确保后台压缩期间在 `snapshotSeq..compactionViewCommitSeq` 之间落盘的旧大上下文尝试在压缩落盘后立即失效重置！）；
     - `attempt.model === activeModel`；
     - 关联 `RequestMeta` 存在且 `rawEst = requestMeta.estimatedInputTokens >= 4_096`（跳过首轮小样本噪声）；
     - 若 `requestMeta.modelBindingHash` 与 `activeModelBindingHash` 皆非空，必须相等（换模型或同键换网关立即自然重置）；
     - `actualInput = attempt.usage.input > rawEst`。
  2. 计算向上保守校准系数：`ratio = clamp(actualInput / rawEst, 1.0, 2.5)`；否则回退 `1.0`；
  3. 预算判定使用 `effectiveEstimatedInputTokens = ceil(rawEst * ratio)` 对比 `softTriggerTokens` / `blockingTriggerTokens` / `availableInputTokens`；落盘到 `request:<ref>.estimatedInputTokens` 的始终是**原始 `rawEst`**（杜绝递归放大）。

---

## 5. Pillar 4：`updateSurface` 活跃分支收窄与三语言 `rewind()` 完整性门禁齐平

1. **`updateSurface` 引用扫描收窄（零盘 `pread` + 三语言 O(1) `surface_shrunk` 快路径）**：
   - TS（`server/surfaceUpdate.ts`）、Python（`server/surface_update.py`）、Rust（`server/surface_update.rs`）统一在删除或收紧 Profile / Provider / Model / `models.allowed` / `instructionPreset` / `settlePreset` 时，**仅检查已打开会话的当前活跃分支（`session:meta` 与活跃分支可见 `conversation:*`，含已关闭对话）+ 活跃排队 `pending-directive` + 在途 `pendingSpawn` 预留（含 `pendingSpawnProfiles` 与 `pendingSpawnModels`）**；
   - **不再扫描历史冻结分支**；纯增量更新（`!surfaceShrunk`）三语言均走 O(1) 快路径跳过扫描。
2. **三语言统一 `Session.rewind()` 前置兼容守卫与目标分支完整性/漂移门禁（对齐 P1-6）**：
   - 三语言 `Session.rewind()` 入口 MUST 统一先调用 `ensureCompatible()`（已处于冷漂移 `compatible === false` 的会话须先显式 `rebind()`，同步补齐 TS 缺失）；
   - 在提交 `forkNode` 前，三语言统一对目标安全点快照执行目标分支核验：
     1. **引用完整性**：核验目标分支 `session:meta.rootProfileId` 及目标分支可见全部对话（**含已关闭对话**）的 `profileKey ∈ surface.profiles`、`activeBinding.model ∈ surface.modelCatalog` 且满足对应 `Profile.models.allowed`、非空 `activeBinding.instructionPreset ∈ profile.instructionPresets`、非空 `activeBinding.settlePreset ∈ profile.completion.settlePresets`；
     2. **v6 单哈希结构漂移门禁**：按统一集合口径比较当前活跃分支已覆盖实体（`liveSeeds` = `{ rootProfileId } ∪ { 活跃分支可见对话 profileKey }`，`liveModels` = `{ p.models.default | p ∈ liveSeeds } ∪ { 活跃分支对话 activeBinding.model }`）与目标安全点分支实体（`targetSeeds`, `targetModels`）：若目标分支重引入了当前活跃分支未包含的 Profile 或 Model（`reintroducesEntity === true`）且目标安全点处落盘的 `snapBinding.boundHash !== targetAvailableHash`，即保守拦截（v6 单哈希固有保守边界）；
   - 任一不满足时，三语言一律在提交 `forkNode` 前原子拒绝并返回 **`409 implementation-incompatible`**（不切换分支、不破坏当前会话，附结构化 `details` 说明缺失实体或哈希漂移），彻底补齐 TS 此前静默放行并污染会话的漏洞，并统一 Rust 原先返回 `404`/`400` 的错误码。

---

## 6. Pillar 5：根规格去实现细节化与滞后文档/规格清零

1. **根 `openspec/specs/session-service/spec.md` 与 `timeline-branches/spec.md` 去实现细节化**：
   - 移除 `session-service/spec.md` 中的具体语言并发手段（`tokio::task::spawn_blocking`、`asyncio.to_thread`、`fs/promises`）及内部物理结构/符号名（`g/<gen>.idx`、`manifest.json`、`SecondaryMetaIndex`、2 代文件、`CallMeta.*`/`RequestMeta.*`/`MessageMeta.*`、`responseArtifactsDir`、`sessionsRoot`、`journal.jsonl ... pread`），以及 `timeline-branches/spec.md` 中的 `visible(timeline, branchId).seqs`、`timeline.branches`，改为纯黑盒可观察契约；三语言原生规格已 100% 保留各自实现细节。
2. **滞后规格与文档清零**：
   - 根规格：`session-service/spec.md:37-39`（修正崩溃恢复保守收口不重发冻结请求）、`tool-conversations/spec.md:30,38`（对齐直接活跃子对话与恢复绝不重派）、`timeline-branches/spec.md:22-23,60,79,86,139,156`（全面统一为 Session 级分支树与 `Session.rewind()`）、`async-execution-engine/spec.md:144`（修正为递增已用模型调用计数而非上限字段）、`context-compaction/spec.md:23`（修正 `Profile.context.compaction.prompt` 路径与 `toolsMode: 'disabled'`）、`model-catalog/spec.md:155,163`（注明 `toolsMode: 'disabled'` 省略 `tools`/`tool_choice`）、`conversation-delegation/spec.md:60`（明确 `conversation_observe(wait=true)` 唤醒源 3 仅限含消息中断性 `steer`）；
   - TS 原生规格：`typescript/openspec/specs/native-runtime/spec.md:365,373-375,435,450`（清理已废弃的 `InteractiveSession`/逐页 `session.read`/`checkTool('read')`、`conv:<cid>:branch:<branchId>` 与“十个公开名字”）；
   - `docs/` 手册与设计文档：同步 `docs/manual/08-recovery-timeline-and-fork.md`、`docs/manual/01-storage-and-locking.md`（补充跨语言 POSIX `fcntl`/`flock` 锁不互通、禁止异构语言共用同一 `dataDir` 的醒目警告）、`docs/design/runtime/{04-storage,05-conversations,15-context}.md`。
