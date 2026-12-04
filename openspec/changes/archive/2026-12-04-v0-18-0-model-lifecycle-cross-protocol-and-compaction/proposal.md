# Change: v0.18.0 子对话模型/推理强度全生命周期控制、跨协议热切上下文加固、1M 长上下文压缩闭环与 `updateSurface` 活跃分支收窄

## Why

在 `v0.17.0` 落地三协议合成消息线层投影、内置 `conversation_close` 与收敛式子树关闭后，真实下游（Grow v3 桌面/终端代理、`macro-observatory` `ori5` 1M 长跑生产服务）与 2026-12-04 全仓架构实证审查集中暴露出五类跨语言 SDK 硬缺口：

1. **子对话 `model`/`effort` 派生与运行期安全边界热切缺口**：
   - `conversation_spawn` 与 `CreateConversationOptions` 尚未全三语言支持 `model`/`effort`（TypeScript 连 `model` 也未开放），`SpawnResolveContext` 缺失父级实时 `activeBinding.{model, effort}` 与调用方请求值，`SpawnResolution` 缺失 `{ model?, effort?, maxOutputTokens? }` 三态覆写；
   - Python 与 Rust 的对话出生路径存在潜伏缺陷：当 `chosen_model != profile.models.default` 时先按 `effort = None` 校验，再把 `profile.models.defaultEffort` 原样写入 `activeBinding.effort`（且 `profile.models.maxOutputTokens > entry.maxOutputTokens` 直接报 `400 invalid-sampling` 而非钳位），Python `surface/snapshot.py` 还拿主模型 `maxOutputTokens` 误校验 `allowed` 列表和 `compaction.model`，导致合法多模型配置装配或首轮采样即崩溃；
   - 三语言 `wait_for_round` 均监听包含纯配置 `steer` 的 `hasExternalBoundary()`，使运行期纯配置切模型/切 `effort` 提前打断正在合并等待的工具批并吐出伪 `"running"` ACK；
   - 既有 `directive("steer"|"followUp", ...)` 在 `paused` 态下会唤醒并恢复轮次（且有既有回归测试锁定），缺少不唤醒 `paused`、不启幽灵轮的专用配置入口 `conversations.configure()` 与受控可选内置工具 `conversation_configure`；
   - `WatchStream` 尚无独立的 `activeBinding` 变更事件，下游无法在安全边界切换生效时实时刷新模型与 `effort` 显示；此外 TypeScript 与 Python/Rust 在模型 `reasoningEfforts` 缺省语义、部分 400 错误码/详情键及 `activeBinding.effort = null` 解析上存在跨语言分裂。
2. **跨协议/同键换网关热切的线层上下文脆弱点（Grow v2 实战经验 + P6b 审计）**：
   - 三语言 `chat-completions` 漏做 `isSameOriginModel` 门控，跨模型热切后会把异源 `reasoning_content` 发往非推理/严格中转网关引发 HTTP 400，且异源剥离后的纯推理空助手步可能残留 `{"role":"assistant","content":""}`；
   - 三语言 `isSameOriginModel` 仅比对 `providerId/modelId` 字符串，同目录键经热更新/重绑切换底层 `wireModelId` 或上游网关后仍会回传旧签名/加密推理块；
   - 三语言三协议均直接透传历史 `tool_call_id`（跨协议切换时 OpenAI Responses/代理产出的含 `|`/`:`/`.` 或超长 ID 会被 Anthropic `^[a-zA-Z0-9_-]{1,64}$` 或 OpenAI Chat `<= 40` 字节限制拒收 400），且 `chat-completions`/`openai-responses` 透传历史非法 JSON `arguments` 未与 `anthropic-messages` 的非破坏 `{"_raw": ...}` 齐平；
   - 同一 Turn 工具循环中途发生实际路由变更（非纯 `effort` 变更）且尚无新 `user` 边界时，严格思考模式上游（DeepSeek/NeoRouter 等）会将旧路由工具往返视作本路由未闭合思考轮并拒收 400。
3. **1M 长上下文推理模型压缩恢复闭环缺陷（`ori5` 生产事故 + P0 审计）**：
   - 三语言 `purpose: "compaction"` 硬锁 `maxOutputTokens <= 4096`，同时 `Profile.context.compaction` 与手动 `compact()` 均未暴露独立的 `maxOutputTokens`/`effort`；TS 在独立 `compaction.model` 上还存在独有缺陷——未清零继承自父对话的 `effort` 且跳过能力校验；三语言在同模型压缩时均盲目继承主对话高 `effort`，在 4,096 输出上限下思考链直接吃光额度触发 100% `stop: "length"`；
   - 静态 `ceil(utf8_bytes / 3)` 对高密度 JSON/数字/中文载荷低估 ~1.5×，导致 1M 上下文估算停在 ~81% 未达 95% 阻塞线即顶穿 1M 硬限；
   - 仅 TypeScript 在主采样收到上游 `context-overflow` 时执行一次阻塞压缩并重发（且存在重复扣减 `maxTurnSteps`、未先判抢占优先级与未检剩余额度缺陷），Python 与 Rust 直接失败；三语言 `isContextOverflow` 仅认 3 个精确代码词，漏判主流上游在 HTTP `400`/`413`、2xx 非 SSE 错误信封或通用 `invalid_request_error` SSE 帧中返回的常见上下文溢出；Rust `compaction_settled` 吞掉计划校验失败发 `noop/noop`，三语言均未透传 `stop: "length"` 等明确拒绝原因。
4. **`updateSurface` 扫描冻结分支阻碍模型退役 + TS `rewind()` 缺少目标分支完整性门禁**：
   - 当前 `updateSurface` 扫描已打开会话的全部历史冻结分支，导致仅被旧冻结分支引用的模型/Profile/Preset 无法在线退役；与此同时，TypeScript `rewind()` 未在入口校验 `ensureCompatible()` 且在目标分支缺失 Profile/Model/Preset 或结构漂移时并未拦截拒绝（Rust 返回 404/400、Python 返回 `409 implementation-incompatible`，三端分裂）。
5. **根规格实现细节泄漏与滞后文档/规格清理**：
   - 根 `session-service/spec.md` 与 `timeline-branches/spec.md` 泄露了各语言并发调度原语、内部索引/数据结构符号名及滞后的对话级分支措辞，而三语言原生规格已完整承接内部实现约束；
   - 多份根规格、TS 原生规格与 `docs/` 手册/设计文档存在经实证核实的滞后条款（如 `recover()` 重派幂等工具、对话级 `rewind`、`conv:<cid>:branch:<branchId>`、TS 逐页 IAM 鉴权、`skillsDirectory`、`birthTools` 等）。

## What Changes

- **Pillar 1 · 子对话 `model`/`effort` 全生命周期控制与安全边界切换（`conversation-delegation@0.10.0`、`conversation-runtime@0.10.0`、`tool-conversations@0.14.0`、`async-execution-engine@0.6.0`、`session-service@0.15.0`）**：
  - 全三语言统一 `CreateConversationOptions`（`model?`/`effort?`/`maxOutputTokens?`）、`conversation_spawn`（`model?`/`effort?`）、`SpawnResolveContext`（新增 `parentModel`/`parentEffort`/`requestedModel?`/`requestedEffort?`）与 `SpawnResolution`（三态 `model?`/`effort?`/`maxOutputTokens?`）；修复出生绑定潜伏缺陷（非默认模型时自动清理不支持的 `defaultEffort` 为 `null` 并钳位继承 `maxOutputTokens`；修复 Python `snapshot.py` 拿主模型 `maxOutputTokens` 误校验 `allowed` 列表与 `compaction.model`）；统一 `reasoningEfforts` 缺省语义与错误详情 `allowedModels`/`supportedEfforts`；`conversation_spawn` 与 `conversation_observe` 回显 `model` 与可选 `effort`；
  - `wait_for_round` 在三语言统一改用 `hasInterruptiveBoundary() || wakeableInbox`（同步收紧 `conversation_observe(wait=true)` 唤醒源仅限含消息中断性 `steer`），使纯配置 `steer` / `configure()` 不打断运行中工具合并等待或挂起观察；
  - 三语言新增 `session.conversations.configure(cid, patch)` 与 `handle.configure(patch)`：`active` 经队列投影后对 `pinnedCoreSurface` 与 `liveSurface` 双校验并入队非中断安全边界配置 `steer`，`idle` 零幽灵轮（有排队含消息 `followUp` 时严守 FIFO 不越序），**`paused` 原地静默更新且绝不唤醒**（既有 `directive()` 保持 100% 后向兼容），`closed`/关闭屏障报 `409 conversation-closed`；
  - 新增第 7 个内置委派工具 **`conversation_configure`**（方案 A：由 `Profile.delegation.allowConfigure?: boolean` 显式开启，默认 **`false`**；纳入 `RESERVED_TOOL_NAMES`/`COLLABORATION_TOOL_NAMES`；按 `hasDelegation && allowConfigure && (canSpawn || hasAnyDescendants)` 单调粘性挂载并同源更新 Layer 4a 提示词；原子校验严格后代；目标已关闭/关闭中报 `409 target-closed`）；
  - 新增第 18 类 `WatchStream` 事件 **`conversation_binding`**（及 `snapshot` 对话活动项补齐 `model`/`effort?`），在持久提交实际改变有效 `(model, effort, maxOutputTokens)` 时发射。
- **Pillar 2 · 跨协议与同键换网关热切上下文加固（`model-catalog@0.10.0`、`sideband-and-collaboration@0.4.0`、`async-execution-engine@0.6.0`、`tool-conversations@0.14.0`）**：
  - 真实非合成 `assistant` 消息持久化可选 `modelBindingHash`，`ModelPayload` 透传可选 `(activeModelKey, activeModelBindingHash)`（同时供给 L2 三协议与 `estimateInputTokens`），全三协议（含 `chat-completions`）统一经 `isSameOriginModel(msg, activeModelKey, activeModelBindingHash)` 门控；`chat-completions` 异源剥离 `reasoning_content` 并跳过无文本无工具无推理的空助手步；
  - 在共享 L2 `llm/projection` 按固定管线序新增纯出站确定性 `tool_call_id` 协议合规映射（仅扫描真实非合成工具 ID，合规 ID 100% 原样透传保 KV Cache；Anthropic 限 `^[A-Za-z0-9_-]{1,64}$`、Chat 限 `<= 40`、Responses 限 `<= 64`，仅对不合规 ID 在请求内稳定短哈希成对映射，零日志改写）与统一历史工具 `arguments` 非法 JSON 线层非破坏包装（`{"_raw": ...}`/`{"_value": ...}`）；
  - 将 `"route_handoff"` 纳入保留名与 `SYNTHETIC_KINDS`；活跃轮次在 `BoundaryCommit`（暂停检查之后）且窗口末尾为非合成 `role: "tool"`、其直接所属非合成 `assistant` 发生**实际路由变化**（`(model, modelBindingHash)` 变化，纯 `effort`/`maxOutputTokens` 变更不触发）时，原子追加恰好一对非授权 `synthetic: true` `route_handoff` 边界（线层自动投影为 `user` 上下文块）。
- **Pillar 3 · P0 1M 长上下文压缩恢复闭环与 O(1) 同路由向上动态校准（`context-compaction@0.3.0`、`conversation-runtime@0.10.0`、`sideband-and-collaboration@0.4.0`、`async-execution-engine@0.6.0`、`model-catalog@0.10.0`、`session-service@0.15.0`）**：
  - `Profile.context.compaction` 与手动 `compact()` 新增可选 `maxOutputTokens` 与 `effort`（规范化进表面描述符、排除 `implementationHash` v6 零 `409`；对齐三语言 `blockingLimitRatio ∈ (0, 1)`、修复 Python `snapshot.py` 误校验与 Rust `validate_context_options` 遗漏；`compaction.effort` 装配期校验 `compaction.model ?? defaultModel`、运行期未显式指定且当前活跃模型不支持时自动省略降级；手动 `compact()` 参数严检早于抢占与 `compaction_started`，任意覆盖项抢占在途默认后台压缩；统一最小单元判定 `units.length === 0`）；
  - 取消 `purpose: "compaction"` 的 `4096` 硬锁与盲目继承主对话 `effort`（修复 TS 独立 `compaction.model` 误继承 `effort` bug）：未显式指定 `compaction.effort` 时缺省省略 `effort`，未显式指定 `compaction.maxOutputTokens` 时默认 `min(32_768, entry.maxOutputTokens, max(1_024, floor(entry.contextTokens / 4)))`（且 `<= entry.maxOutputTokens`）；
  - 扩展三语言 `wire` `isContextOverflow` 在精确非溢出分类未命中时的 HTTP `400`/`413`、2xx 非 SSE 错误信封与 SSE 通用错误帧上匹配收紧后的封闭 ASCII 溢出短语（排除限流 TPM/RPM 与 `max_tokens` 输出参数误伤，严格零散文泄露进 `details`）；三语言统一主采样遇上游 `context-overflow` 执行至多一次 `BlockingCompact` + 新冻结 `request:<newRef>` 有净缩减重发（先检额度与截止时间、不重扣 `maxTurnSteps`、返回后按 `cancel > interrupt > turnDurationMs` 先判抢占），并统一压缩后超窗前检返回 `400 context-overflow`；
  - 统一 `compaction_settled` 封闭 `status`（`committed | noop | failed | cancelled`）、统一 `reason` 词表（含 `stop-length`、`no-units` 等）与可选 `stopReason`；
  - 在 `request:<ref>` 持久化可选顶层 `estimatedInputTokens`（恒为未校准 `rawEst`）与 `modelBindingHash`，同步独立递增各语言可丢弃侧车衍生 `INDEX_VERSION`（TS `4→5`、Py/Rust `7→8`，不触碰 `SESSION_SCHEMA_VERSION = 6`）保障暖/冷开 100% 行为等价，在零磁盘正文 `pread` 下按分支区间可见性实现同分支/同实际路由/同压缩视图（`attemptCommitSeq > max(coveredThroughSeq, compactionViewCommitSeq)`）的**向上动态输入 Token 校准**（`rawEst >= 4096` 且 `actualInput > rawEst` 时按 `clamp(actualInput / rawEst, 1.0, 2.5)` 校正水位估算）。
- **Pillar 4 · `updateSurface` 仅保护活跃分支与排队工作 + 三语言统一 `rewind()` 完整性门禁（`session-configuration@0.8.0`、`timeline-branches@0.6.0`、`session-service@0.15.0`）**：
  - `updateSurface` 对已打开会话仅扫描当前活跃分支（`session:meta` 与活跃分支可见 `conversation:*` 含已关闭对话）、活跃排队 `pending-directive` 与在途 `pendingSpawn` 预留（零盘 `pread`，三语言均启用 `surface_shrunk` O(1) 快路径）；冻结历史分支不再阻止模型/Profile/Preset 退役；
  - 三语言 `Session.rewind()` 统一在入口执行 `ensureCompatible()`，并在提交 `forkNode` 前校验目标分支（含 `rootProfileId` 及目标分支可见全部对话含已关闭对话）引用完整性与 v6 单哈希结构漂移，失配时一律原子拒绝返回 **`409 implementation-incompatible`**（附结构化缺失/漂移诊断 `details`，补齐 TS 静默放行漏洞并统一 Rust 错误码）。
- **Pillar 5 · 根规格去实现细节化与滞后文档/规格清零**：
  - 将线程调度实现手段、内部索引/结构符号名与物理布局细节从根 `openspec/specs/session-service/spec.md` 与 `timeline-branches/spec.md` 下沉（三语言 `*/openspec/specs/native-runtime/spec.md` 已完整承接），根规格只保留黑盒可观察契约；
  - 清零经 2026-12-04 实证核查确认的根规格、TS 原生规格及 `docs/` 手册/设计文档滞后条款，并在 `docs/manual/01-storage-and-locking.md` 显式声明禁止异构语言 SDK 共用同一 `dataDir`。

## Impact

- **版本与存储兼容**：三语言包统一升至 **`0.18.0`**；沿用 **`SESSION_SCHEMA_VERSION = 6`** 与 `MAX_RECORD_BYTES = 1 MiB` 不变，零 `implementationHash` v6 漂移，零新增第三方依赖，Rust `llm/` 零 `unsafe`，100% 兼容既有 `0.9.0`–`0.17.0` v6 会话卷；各语言可丢弃派生侧车索引版本独立递增（TS `4→5`、Py/Rust `7→8`），打开旧卷时自动平滑重建索引确保暖/冷开 100% 行为等价。
- **`0.x.x` 显式破坏性对齐（主要影响 TypeScript 错误码与严格语义以与 Python/Rust 齐平）**：
  1. TypeScript `ProviderModel.reasoningEfforts` 省略时与 Python/Rust 统一视为 `[]`（不再默认允许任意标准 `ReasoningEffort`）；
  2. TypeScript 统一模型/采样/压缩错误码与详情键：`effort-not-supported` / `invalid-effort` → `400 effort-not-allowed`（`details.supportedEfforts`）；`max-output-tokens-exceeded` → `400 invalid-sampling`（`details: { maxOutputTokens, limit }`）；`model-not-allowed` 详情键 `details.allowed` → `details.allowedModels`；压缩后超窗前检 `413 context-budget` → `400 context-overflow`；`compaction_settled` 无单元原因 `'no-closed-units'` → `'no-units'`；
  3. `updateSurface` 不再因仅存于冻结历史分支的资源阻断模型/Profile/Preset 退役，转由三语言统一的 `Session.rewind()` 门禁以 `409 implementation-incompatible` 拦截（替代 TS 原先静默切换后标 `compatible: false` 及 Rust 原先返回 `404`/`400`）。
- **共同 Schema 升版（10 项）**：`conversation-delegation@0.10.0`、`conversation-runtime@0.10.0`、`tool-conversations@0.14.0`、`async-execution-engine@0.6.0`、`session-service@0.15.0`、`model-catalog@0.10.0`、`context-compaction@0.3.0`、`session-configuration@0.8.0`、`timeline-branches@0.6.0`、`sideband-and-collaboration@0.4.0`（其余 2 项 `human-interaction@0.1.0`、`usage-statistics@0.3.0` 维持原版）。
- **明确边界**：原生运行事件（`role: "event"`）、按委派子 Turn 解耦完成门/死锁图与 `usage-statistics` Schema 齐平保留给后续 **`v0.19.0`（Schema v7）**，本版不引入任何磁盘 `SESSION_SCHEMA_VERSION` 主版本迁移。
