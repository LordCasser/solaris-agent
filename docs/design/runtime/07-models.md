# 7. 模型接入、实时默认回落、协议投影与估算

> **架构状态说明**：本章定义 `v0.20.0`（Schema v7）的模型服务商目录（含单逻辑 Provider 多协议模型级覆写与原生可选代理）、**实时 O(1) `server.modelDefaults()` 观测与开放式 `bindingFallback` 兜底策略**、**解耦式 L2 `llm/` 流式线协议栈**、**原生 `role: "event"` 四步共享线层投影（`llm/projection`）**、**协议感知 L2 输入 Token 估算（`llm/estimate`）**、全三协议同源路由签名门控及跨用途步内退避重试（`modelRetry`）。五维用量统计见 [第 17 章](17-model-identity-and-usage.md)。

## 7.1 统一模型采样入口（`Sampler`）与五类用途

运行时内的全部模型调用覆盖五类用途——`turn`（主轮推理）、`sideband`（跨对话 `ask` 与自定义旁路）、`probe`（只读进度探针）、`compaction`（异步/阻塞/手动区间压缩）与 `recall`（历史召回辅助合成）——统一经由受控采样边界（`Sampler`）执行：

1. **绑定解析与确定性冻结落盘**：调用方按当前 `activeBinding`（若因配置变更失效，经 `bindingFallback` 统一解析有效绑定，显式非法当次入参直接报 `400`）选定 `<providerId>/<modelId>`，完成 [第 15 章](15-context.md) 八层组装与 [第 8 章](08-context-budget.md) 窗口预算预检（发前超窗统一报 `400 context-overflow`），在 `journal.jsonl` 持久化冻结请求 `request:<requestRef>`（记录原始未校准 `estimatedInputTokens`、完整模型身份与可选 `modelBindingHash`）。
2. **信号量获取与动态凭证解析**：登记 `attempt:<requestRef>:<n>`（初始 `status: 'pending'`），锁外申请服务级并发信号量，复核对话未取消/抢占，按有效 Provider（含模型级覆写）调用宿主 `resolveCredential(credentialRef)` 解析明文 BYOK 密钥（严禁写入日志、快照、错误详情或 `stderr`），发起流式 HTTP 请求。
3. **流完整性确认与响应提交**：L2 协议适配器经纯增量 SSE 分帧与纯同步解码器产出 `delta`、宽容五维 `usage` 与终态 `result`（统一延迟至干净 EOF 发射）；仅流正常闭合产出 `result` 后持久化助手响应、工具调用（带完整 `modelBindingHash`）与已确认用量，并派生第 16 类 `WatchEvent` `usage`。

## 7.2 Provider 目录、多协议模型级覆写、代理与实时默认回落

### 7.2.1 三内置流式协议与单逻辑 Provider 模型级覆写

`Provider.type` 支持三类内置流式协议（其余值在装配期以 `unsupported-provider` 拒绝），同时允许单个逻辑 `Provider` 在 `provider.models[]` 条目上声明可选的模型级接入覆写（`type`、`auth`、`baseUrl`、`endpoint`、`outputLimitField`），通过幂等公开函数 **`resolveEffectiveProvider(provider, model)`** 归一有效路由（兼容聚合网关在同一逻辑 Provider 下混挂多协议模型）：

| 协议标识（`type`） | 默认相对路径 | 允许的 `outputLimitField` | 核心协议语义与前缀缓存适配 |
|---|---|---|---|
| `chat-completions`（缺省） | `chat/completions` | `max_tokens` \| `max_completion_tokens` | OpenAI 兼容 Chat Completions 流式协议（同源门控 `reasoning_content`、空助手跳过、用户消息 `image_url` Data URI、工具回执图片原位占位文本降级［严禁伪造 `role: "user"`］、`x_groq.usage` 与缓存别名兼容） |
| `openai-responses` | `responses` | `max_output_tokens` | **无状态** OpenAI Responses 流式协议（固定 `"store": false` 保障分支回滚确定性；支持 `reasoning.encrypted_content`、孤立加密推理守卫、`reasoningSummary` 段落分隔、独立 `itemId`/`callId` 追踪、`input_image` 与工具回执原生传图） |
| `anthropic-messages` | `messages` | `max_tokens` | Anthropic Messages 流式协议（保证 `messages[0].role === "user"`；映射 `effort` 至 `thinking.budget_tokens`；维护 `<= 4` 个 `cache_control` 断点；精确 `lastPureUserIdx` 判定防止跨路由工具续行触发 HTTP 400；按总量语义归一 `Usage.input` 并识别 `thinking_tokens` 为 `reasoning`） |

`DefaultProtocol` 内置零新增第三方依赖的可选 HTTP(S) 代理配置 `ProxyConfig`（默认直连，支持 `'none' | 'env' | CustomProxyConfig`），三语言纯 BYOK、零 OAuth、零非流式 2xx JSON 回退。模型能力条目声明 `contextTokens`、`maxOutputTokens`、`inputModalities`（缺省 `['text']`）、`reasoningEfforts`（**省略时三语言统一视为 `[]`**）及可选 `thinkingBudgets`。

### 7.2.2 实时 O(1) 默认观测 `server.modelDefaults()` 与出生 `effort` 规则

`AgentServer` 暴露按 `HostSurfaceSnapshot` 代次缓存、深度冻结/不可变隔离、零磁盘读、零密钥泄露的真 O(1) 观测接口 **`server.modelDefaults()`**（Python/Rust `server.model_defaults()`），返回：

```ts
export type ModelDefaultsSnapshot = {
  readonly generation: number;
  readonly defaultProfileId: string;
  readonly profiles: Readonly<Record<string, ProfileModelDefaults>>;
  readonly models: Readonly<Record<string, ModelCapabilitySummary>>;
};
export type ProfileModelDefaults = {
  readonly profileId: string;
  readonly defaultModel: string;
  readonly defaultEffort: ReasoningEffort | null;
  /** 内置 bindingFallback 策略针对该 Profile 默认模型推导出的兜底档位（不预测自定义回调决策） */
  readonly fallbackEffort: ReasoningEffort | null;
  readonly defaultMaxOutputTokens: number | null;
  readonly allowedModels: readonly string[];
};
```

**关键不变量（出生规则 vs 回落规则）**：
- **新对话出生（`createSession` / `conversations.create` / `conversation_spawn`）**：调用方省略 `effort` 时，仅当 `profile.models.defaultEffort` 已配置且被所选模型支持时才写入并上送该档位；**若无有效配置的 `defaultEffort`，即使目标模型仅支持唯一 1 个 `reasoningEfforts` 档位，出生亦写入 `null` 且出站省略 `effort` 交由上游决定**（该行为由三语言 Pre-1.0 冻结消费端黄金用例 G1 硬门禁锁死）。
- **`fallbackEffort` 仅表达内置回落推导**：字段名冻结为 `fallbackEffort`（无旧名别名），表示当既有持久化绑定失效且启用内置 `'fallback'` 策略时，按三级顺序解析的结果：① 已配置且兼容的 `profile.models.defaultEffort` → ② 目标模型仅支持唯一 1 档时选用 `supported[0]` → ③ 其余情况回落 `null`（出站省略 `effort`）。

### 7.2.3 开放式绑定失效兜底策略 `AgentServerOptions.bindingFallback`

当 `updateSurface`、冷重启或 `rewind` 导致既有持久化 `(model, effort)` 绑定失效（`reason: 'model-unavailable' | 'effort-unsupported'`，`isSurfaceShrunk` 同步检测同键 `reasoningEfforts` 收窄）时，由 `AgentServerOptions.bindingFallback`（默认 `'fallback'`；可选 `'fallback' | 'strict' | ResolveBindingFallback`）通过唯一纯解析器在 5 个阶段（`phase ∈ { 'surface_update', 'open', 'rebind', 'rewind', 'execution' }`）统一裁决：

- **`'strict'` 或自定义回调返回 `{ action: 'reject' }`**：`surface_update` 报 `409 model-in-use` / `409 effort-in-use`；真冷开 `open` 标 `compatible = false`（诊断字段 `invalidFallbackBindings`）；`rebind` 报 `400`；`rewind`/`execution` 报 `409 implementation-incompatible`。
- **`'fallback'`（默认）**：`effort-unsupported` 保持原模型、`model-unavailable` 回落至实时 `profile.models.default`，按三级 `resolveFallbackEffort` 选档并钳位 `maxOutputTokens`；写边界（`directive`/`configure`/`BoundaryCommit`/`drain`/`rewind`/`rebind`，仅对非 `'closed'` 对话物化写回，绝不改写已 `'closed'` 对话）原子落盘并推送携带 `fallbackReason` 的第 18 类 `WatchEvent` `conversation_binding`；全部只读与辅助入口（`probe`/`sideband`/`ask`/`context`/`contextBudget`/`compact`/`recall_context`）在内存执行完全一致的等效解析且零盘写。
- **自定义同步回调 `resolveBindingFallback(ctx)`**：接收 `{ reason, phase, sessionId, conversationId, profileId, currentBinding, liveDefaults }`（在 `surface_update` 阶段读取候选快照 `ctx.liveDefaults`），返回合法回落决策或 `{ action: 'reject' }`；非法返回或抛错在写/执行期 fail-closed 报 `400 invalid-fallback-binding`。在途 `pendingSpawn` 预留属显式创建调用，恒不受回落豁免直接报 `409`；当次调用显式传入非法 `model`/`effort`/`maxOutputTokens` 永不走回落，严格报 `400`。

## 7.3 解耦式 L2 `llm/` 架构、原生 `role: "event"` 四步线层投影与同源门控

L2 `llm/` 彻底拆分为正交无环子模块，三内置协议之间**零横向耦合**：
- **纯基础层**：`sse`（纯增量 HTML SSE §9.2.6 分帧，跨分片 BOM、严格 UTF-8、总流与单帧 `1 MiB` 双上限）、`usage`（宽容安全非负整数五维归一）、`projection`（四步线层共享投影）、`wire`（共享 HTTP/SSE 驱动、错误信封与无散文 `isContextOverflow`）、`transportDiagnostics`（封闭 7 枚举 `transport.source` + 封闭 16 枚举 `INVALID_STREAM_REASONS` + 互斥 `publicDiagnostics` 白名单，默认零 `stderr`）。
- **严格层内 DAG**：**`projection -> {chat_completions, openai_responses, anthropic_messages} -> estimate`**。三协议适配器模块严禁反向重导出 `estimate`。

### 1. 旁路采样双模式前缀缓存策略（`toolsMode: 'inherit' | 'disabled'`）

- **主轮推理请求**：稳定序列化四段确定性 `tools[]` 数组（见 [第 15.1 节](15-context.md#151-八层确定性请求组装管线与四段工具排序)）。
- **`conversation.sideband` 旁路请求**：默认 `toolsMode: 'inherit'` 逐字节保留目标对话锁定 `tools[]` 并设 `tool_choice: 'none'`（同时在接收流阶段先于 `length` 截断强制拒收任何违规工具调用报 `disallowed-tool-call`），实现 100% 远端 Prefix KV Cache 复用；当切换异构模型或希望省去工具 Schema Token 时可显式指定 `toolsMode: 'disabled'`，省略 `tools`/`tool_choice` 并确定性折叠历史工具交互为纯文本。

### 2. 全三协议同源路由门控（`model` + `modelBindingHash`）与非破坏工具净化

- **同源路由门控 `isSameOriginModel(msg, activeModelKey, activeModelBindingHash)`**：真实 `assistant` 消息持久化源 `model` 与可选 `modelBindingHash`（`ModelPayload` 顶层透传当前 `(activeModelKey, activeModelBindingHash)`）。仅当历史消息与本次目标同源时，才回放不透明推理字段（Anthropic `signature`/`redacted_thinking`、Responses `encrypted_content`、Chat `reasoning_content`）；跨模型或同键换底层网关热切时全三协议一律剥离异源推理，`chat-completions` 同时跳过无文本无工具无推理的空助手步。
- **确定性协议工具 ID 重映射（`buildProtocolToolIdMap`）**：仅扫描真实 `assistant.toolCalls[].id` 与 `role: "tool".callId`：全合规时零开销原样透传保 KV Cache；遇超长或非法字符 ID（如跨协议热切）在出站层按 `tc_<sha256_24>` 成对映射（Anthropic `^[A-Za-z0-9_-]{1,64}$`、Chat `<= 40`、Responses `<= 64`），零日志改写。
- **历史工具参数非破坏净化（`sanitizeWireToolArguments`）**：空/空白归一 `"{}"`；合法有限 JSON 对象原样透传；合法非对象 JSON 包装为 `{"_value": parsed}`；非空非法/截断/非有限 JSON 包装为 `{"_raw": boundedUtf8Prefix(raw, 8192)}`（杜绝旧版退化 `{}`）。
- **多模态有效图片谓词与纯文本降级**：有效内联图片统一定义为 `type === "image"` 且非空 `mediaType` 与非空 `data`；空文本块不抑制非空 `content` 回退；纯文本模型自动将历史图片降级为占位说明，无需改写日志。

### 3. 原生 `role: "event"` 四步共享线层投影

Schema v7 不再使用合成工具对或 `syntheticCalls` 配对状态机，三内置协议在出站编码前共用单一四步管线：

1. **剥离尾部 Layer 7 通知**：从消息尾部循环剥离连续的瞬态通知事件（`role === "event"` 且 `event ∈ { "task_board_notice", "tool_changes_notice" }`）。
2. **`buildProtocolToolIdMap`**：仅扫描真实工具调用 ID，零合成 ID 劫持路径。
3. **逐消息线层投影**：
   - 所有 `role: "event"` 仅基于 `content` 与有效多模态 `parts`（`meta` 仅用于索引与审计，永不上送 LLM）投影为线层 `role: "user"`：
     - `event === "compacted_context_anchor"`：原样透传 `content` + 有效图片 `parts`；
     - 其余 11 类事件（`conversation_consulted`、`conversation_inbox_delivery`、`delegation_assigned`、`delegation_settled`、`route_handoff`、`tool_scheduling_results`、`strict_mode_nudge`、`task_board_settle_reminder`、`completion_settle_feedback` 等）：封装为 `<runtime_event name="${event}">${content}</runtime_event>` + 有效图片 `parts`；
   - **Anthropic `lastPureUserIdx` 精确规则**：仅当投影出的 `user` 消息**独立不含 `tool_result` 块**时（如前缀 `compacted_context_anchor`，或纯文本 `assistant` 后的 `delegation_settled` / `conversation_inbox_delivery`）才刷新 `lastPureUserIdx`；当 `role: "event"`（尤其是同轮换路由追加的 `route_handoff`）紧随 `role: "tool"` 并合并进含 `tool_result` 的同一 `user` 消息时，**绝不刷新 `lastPureUserIdx`**，确保跨路由工具续行遇无签名旧路由助手步时正确降级省略 `thinking` 防 HTTP 400。
4. **折回尾部 Layer 7 通知**：在 Anthropic BP3 与 thinking 校验完成后，按原序折叠追加至尾部 `user` 消息。

## 7.4 协议感知 L2 输入 Token 估算（`llm/estimate`）

`v0.20.0` 在三语言 L2 独立新增 **`llm/estimate`** 模块（公开根导出 `estimateInputTokens`），替代旧版固定按 Chat 结构粗估的做法：

- 依据有效 `provider.type`（`'chat-completions' | 'openai-responses' | 'anthropic-messages'`，缺省 `'chat-completions'`）派发至对应协议的纯线层请求编码器计量出站 UTF-8 字节并换算估算 Token，并复用同一 `(activeModelKey, activeModelBindingHash)` 同源判定避免误剥离同源推理块；
- **活图片先剥离防 Base64 灌水**：在调用协议编码器前统一剥离有效内联多模态图片 `parts`（视觉图片 Token 由独立瓦片规则核算，不将 Base64 文本灌入 JSON 字节估算）；
- 使 `openai-responses` 专有 `reasoningSummary` 与 `anthropic-messages` 块结构均能如实反映在上下文预算评估、发前超窗门卫与压缩前缀拟合中。

## 7.5 流式截断零容忍、封闭诊断与 `modelRetry` 有界步内重试

1. **工具派发延后至完整流闭合 & `length` 截断熔断**：流式 `delta` 期间不提前派发工具；遇 `finish_reason: 'length'` 严格清空半截工具调用，绝不派发或送入 `CompletionPolicy.validate`。
2. **全五用途步内退避重试（`Profile.limits.modelRetry`）**：覆盖 `turn | sideband | probe | compaction | recall` 全部五类采样，仅对封闭 4 码可重试集合（`transport`、`rate-limit`、`incomplete-stream`、`stream-idle-timeout`）在**同一冻结 `requestRef`** 下新建递增 `attempt` 退避重试（支持 HTTP `429`/`503`/`529` `Retry-After`、默认 `maxAttempts: 4, initialDelayMs: 500, maxDelayMs: 30_000, retryOnMidStream: true`），每次重试发射第 17 类 `WatchEvent` `attempt_retry`，退避睡眠 `0ms` 响应 `cancel > interrupt > turnDurationMs` 抢占；其余 11 类模型码（`context-overflow`、`model-auth`、`invalid-stream` 等）不可重试立即收敛（其中主轮 `context-overflow` 在启用 `compaction` 时按 [第 8.4 节](08-context-budget.md#84-统一压缩引擎基于-sideband-的异步阻塞与溢出恢复闭环) 执行单次阻塞压缩重发）。
3. **无散文封闭 `invalid-stream` 诊断**：L2 协议错误统一产出封闭 16 枚举 `INVALID_STREAM_REASONS` 并经 `publicDiagnostics` 净化，底层 HTTP 客户端严禁私自嵌套隐式重试。
