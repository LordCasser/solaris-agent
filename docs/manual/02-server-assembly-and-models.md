# 02 · 服务装配、动态 Host Surface 与三协议模型目录

> 对应共同合同：[model-catalog@0.12.0](../../openspec/specs/model-catalog/spec.md) · [tool-conversations@0.16.0](../../openspec/specs/tool-conversations/spec.md) · [session-configuration@0.10.0](../../openspec/specs/session-configuration/spec.md)

本层规范 `AgentServer` 的启动装配流水线、不可变版本化 `HostSurfaceSnapshot`、实时默认模型快照 `modelDefaults()` 与开放式绑定回落 `bindingFallback`、单一原子热更新入口 `updateSurface(patch)`、统一工具分类体系、解耦式 L2 三线协议架构、多模态图片管线，以及结构化 `implementationHash`（Descriptor v7）与显式重绑定（`rebind`）。

---

## 1. `createAgentServer` 确定性启动顺序

三语言严格按以下顺序装配服务，确保任意早期错误**零触盘、零锁泄漏、零 MCP 子进程泄漏**：

```text
1. 同步校验基础参数（dataDir 非空、profiles/providers 非空、resolveCredential/resolveSpawn 等回调类型、bindingFallback 策略；传入已移除的旧版派生钩子选项键报 400 invalid-server-config）
2. 同步校验 StorageOptions（UTF-8 字节上限、安全路径、设备名、保留名与 sidecar 碰撞）→ 失败报 400
3. 同步校验 Provider 目录、Profile 唯一性、模型引用存在性、toolPool.groups 合法性、delegation.allowedProfiles/maxOpenChildren、limits.modelRetry 与 defaultProfileId → 失败报 400
4. 若 lockScope === 'volume'，获取 VolumeLock → 冲突报 409 volume-already-open
5. 零写入扫描 detectStorageLayoutMismatch → 错配时先关锁再报 409 storage-layout-mismatch
6. 创建 dataDir / sessionsRoot（失败时先关锁再报 503 storage-failed）
7. 连接可选 mcpSources、合并 registeredTools（固定归属 'default' 核心组）与可选初始 toolGroups（键禁止 'default'），校验跨组无重名（409 tool-name-conflict）且 Profile.tools/deferredTools/serialTools 仅引用已注册的核心组工具（400 tool-not-registered）→ 任一步失败关闭全部已连接 MCP、解绑 skillLoader 并释放锁
8. 发布 generation = 1 的不可变 HostSurfaceSnapshot 并返回 AgentServer 句柄
```

### `AgentServer` 公开操作全集

| 方法（TS / Py / Rust） | 语义与关键约束 |
|---|---|
| `createSession` / `create_session` | 原子创建 `session:meta`（`schemaVersion: 7`、`rootConversationId: 'main'`）、根对话（按 `Profile.toolPool` 与对称出生绑定初始化，**拒绝 `retention: 'ephemeral'` 根 Profile 报 `400 invalid-input`**）与可选初始 `TaskBoard`；同名存在返 `409 session-already-exists` |
| `openSession` / `open_session` | 先只读预检 `schemaVersion === 7`（不符零副作用返 `409 session-schema-unsupported { found, supported: 7 }`），再异步冷加载已存在会话，**绝不隐式启动恢复、模型采样或工具重跑**；不存在返 `404`；跨进程持锁返 `409 session-already-open` |
| `forkSession` / `fork_session` | 存储层原生跨会话安全点分叉（详见 [第 08 章](08-recovery-timeline-and-fork.md#3-跨会话安全点分叉serverforksession)） |
| `deleteSession` / `delete_session` | 仅删除静止会话（未打开会话只读验证 `schemaVersion === 7` 与 `pointReady`，非静止返 `409 session-busy`）；持锁原子 `rename` 清理 |
| `listSessions` / `list_sessions` | 零写入按字典序枚举 `sessionsRoot` 内有效 `sessionId` |
| `listSessionSummaries` / `inspectSession` | 容错会话摘要列表（`unsupported_schema` 容错）与 100% 无锁只读检视句柄 `SessionInspector`（详见 [第 07 章](07-layer5-hitl-watch-taskboard-and-surface.md#53-零副作用纯同步只读观察表面与存储封装边界)） |
| **`modelDefaults` / `model_defaults`** | **零副作用、按代次缓存真 O(1)、零凭据泄露的实时默认模型与能力快照**（返回冻结/深拷贝隔离对象 `{ generation, defaultProfileId, profiles, models }`，详见 §5.3） |
| `updateSurface` / `update_surface` | **唯一原子热更新入口**（详见本文 §5），仅保护已打开会话的活跃分支与排队工作，支持热替换 Providers、Profiles、核心工具、动态 `toolGroups`、内存 `skills`（已绑定 `skillLoader` 时直接传 `skills` 返 `409 skill-loader-managed`）与工作区指令，返回 `{ generation, changed, retired }` |
| `listTools` / `list_tools` / `listSkills` / `list_skills` | 纯只读枚举当前 `HostSurfaceSnapshot` 的全量工具或内存技能目录（支持按 `prefix` 过滤，非法前缀报 `400 invalid-skill-id`，零宿主路径泄漏；`server.listTools({ owner: 'system' })` 返回 `[]`） |
| `profiles` / `is_closed`（Rust） | 返回当前 `HostSurfaceSnapshot` 的**不可变/独立克隆隔离副本**（TS `server.profiles()` 关闭后报 `503 server-closed` 并深度冻结；Python `server.profiles`/`providers`/`registered_tools`/`skills` 返回深拷贝隔离副本绝不污染活动 `_surface`；Rust `server.profiles()` 按 `id` ASCII 升序返回独立 `Vec<ProfileDefinition>` 并补齐 `server.is_closed()`） |
| `close` | 单飞异步释放进程资源句柄：同步标记关闭 → 先解绑 `skillLoader` 并停止/排空监控与重载 → 等待在途操作/热更新/删除/只读扫描排空 → 关闭全部会话与会话锁 → 关闭 MCP 连接 → 释放卷锁（持久数据保留可重开） |

---

## 2. 模型目录（`Provider`）与解耦式 L2 三线协议

每个模型在系统内以全局唯一目录键 **`"<providerId>/<modelId>"`** 标识（`providerId` 不得含 `/`），支持多个目录条目映射到同一远端 `wireModelId` 且各自独立设置上下文窗口、输出上限、流上限与推理档位。三语言包根统一导出标准 7 档推理力度常量 **`REASONING_EFFORTS = ['none', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max']`**。

### 2.1 `Provider` 与 `ProviderModel` 字段规格

| 字段 | 说明与约束 |
|---|---|
| `id` | 非空字符串，不含 `/`；同一服务内唯一（重名报 `400 duplicate-provider`） |
| `type` | `'chat-completions'`（默认）\| `'openai-responses'` \| `'anthropic-messages'`（其他值报 `400 unsupported-provider`） |
| `baseUrl` / `endpoint.url` | 二选一互斥。按原始字符串执行 RFC 3986 严格校验（禁止 C0/空格/反斜杠/`?`/`#`/空 authority/userinfo `@`/非 http(s)），合法地址原样保留不重序列化 |
| `endpoint.query` / `endpoint.headers` | 可选附加查询参数与普通请求头（禁止覆盖 `authorization`、`content-type`、`x-api-key`、`host` 等保留头） |
| `auth` | `{ scheme: 'bearer' \| 'x-api-key', credentialRef, header? }`；仅 `'x-api-key'` 允许自定义合法 `header` 名；凭据按每次请求经 `resolveCredential(credentialRef)` 现取，绝不缓存或写入日志 |
| `outputLimitField` | 可选覆写输出上限字段名：`chat-completions` 默认 `max_completion_tokens`（可改 `max_tokens`）；`openai-responses` 仅限 `max_output_tokens`；`anthropic-messages` 仅限 `max_tokens`（非法报 `400 invalid-output-limit-field`） |
| `models[].id` / `wireModelId` | 目录逻辑 ID 与实际出站模型名（缺省等于 `id`） |
| `models[].contextTokens` / `maxOutputTokens` | 正整数，决定上下文预算与语义输出上限 |
| `models[].streamByteLimit` | 可选正整数（`<= 64 MiB`），仅覆写传输流字节上限，不改变语义输出上限 |
| `models[].reasoningEfforts` | 可选支持档位白名单（子集自 `REASONING_EFFORTS`：`none \| minimal \| low \| medium \| high \| xhigh \| max`）；**三语言统一将省略 `reasoningEfforts` 视作 `[]`（不支持推理档位）** |
| `models[].inputModalities` | 可选 `('text' \| 'image')[]`（必须含 `'text'`），默认 `['text']` |
| `models[].thinkingBudgets` | 可选按推理档位（`minimal..max`）显式声明思考 token 预算（每项 `>= 1024`） |
| `models[].type` / `auth` / `baseUrl` / `endpoint` / `outputLimitField` | **单逻辑 `Provider` 多协议模型级可选接入覆写（严格 camelCase，三语言严禁显式 `null`/`None`）**：允许单一逻辑 Provider（如多协议聚合网关/路由器）在保留顶层默认 `auth` 与 `baseUrl` XOR `endpoint.url` 的前提下，按模型覆写协议类型、认证配置、目标地址/网关 `query`/`headers`（同条目 `baseUrl` 与 `endpoint.url` 互斥，换地址保留继承的 `query`/`headers`，`endpoint: {}` 全量继承，`headers: {}`/`query: {}` 显式清空）及 `outputLimitField`（跨协议省略时自动重置，不继承不兼容字段；跨层 `auth.header` 冲突报 `400 invalid-provider-header`）。运行时经幂等 `resolveEffectiveProvider(provider, entry)` 保留逻辑 `provider.id` 并剥离返回副本 `models[]` 中的 5 项覆写键，贯通 `turn`/`sideband`/`probe`/`compaction`/`recall` 凭据解析与出站派发 |

### 2.2 解耦式 L2 `llm/` 内部架构与共享出站投影

L2 `llm/` 在三语言均采用严格单向无环内部 DAG（零横向协议耦合、零新增第三方依赖、Rust `src/llm/` 零 `unsafe`）：

```text
sse (纯增量 HTML §9.2.6 分帧)  ──┐
usage (宽容 5 维用量归一化)    ──┼──► wire (共享 HTTP SSE/错误信封/Retry-After/EOF 延迟驱动)
projection (共享 4 步出站投影) ──┴──► { chat_completions, openai_responses, anthropic_messages } ──► estimate (协议感知输入估算)
```

1. **共享纯增量 SSE 分帧（`sse`）**：跨分片字节 0 UTF-8 BOM 剥离（绝不剥离流中 `\u{FEFF}`）、严格增量 UTF-8 解码（非法字节或 EOF 残缺多字节映射可重试 `transport`/`stream-read-exception`）、总流与单帧 `1 MiB` 双上限（空事件状态下的注释行不耗尽帧上限）、完整 `\r\n`/`\n`/`\r` 行尾、裸 `data` 与空 `data:` 心跳跳过、EOF 整行冲刷与半行截断精准区分（半行报可重试 `incomplete-stream`）。
2. **宽容统一 5 维用量归一化（`usage`）**：单一 `optionalSafeCount` 原语（子字段缺省或 `null` 视作未知，绝不降级已确认字段，接受 `0..=2^53-1` 整值含 `12.0`，拒绝布尔/负值/小数/非有限值报 `invalid-usage`）；兼容 `chat-completions` `x_groq.usage` 与 `prompt_cache_hit_tokens` / `cache_read_input_tokens` / `cache_write_tokens` / `cache_creation_tokens` / `cache_creation_input_tokens` 别名，以及 `anthropic-messages` `output_tokens_details.thinking_tokens` → `reasoning`。
3. **共享传输与中转兼容策略（`wire`）**：纯 BYOK（无 OAuth、无 Gemini 厂商特例、无非流式 2xx JSON 回退）；HTTP `407` 快速拒绝（`invalid-request` 零详情）；HTTP `429`/`503`/`529` 零依赖 `Retry-After` 解析（整数秒与 RFC 7231 IMF-fixdate，上限 `300_000 ms`）；兼容 Cloudflare `{"errors":[{...}]}` / `{"error":[{...}]}` / 扁平 `{"type":"error",...}` 错误信封；幂等工具身份合并 `mergeToolIdentity`（冲突非空值报 `conflicting-tool-identity`）；8 KiB 子分片喂入且将三协议终态 `result` 延迟至干净 EOF `finish()` 发射。
4. **共享四步出站投影管线（`projection`，适配 Schema v7 原生 `role: "event"`）**：
   - **Step 1 · 剥离尾部 Layer 7 通知**：从尾部循环剥离 `role === "event"` 且 `event ∈ { "task_board_notice", "tool_changes_notice" }` 的瞬态事件；
   - **Step 2 · 确定性 `tool_call_id` 合规映射（`buildProtocolToolIdMap`）**：仅扫描真实 `assistant.toolCalls[].id` 与 `role: "tool".callId`（`anthropic-messages`: `1..=64` `[A-Za-z0-9_-]`、`chat-completions`: `1..=40`、`openai-responses`: `1..=64`）。**全合规快路径零改动 100% 原样透传保 KV Cache**；不合规 ID 仅在出站载荷内按 `tc_<sha256_24>`（碰撞顺序追加 `_1`/`_2`）成对替换，绝不改写 `journal.jsonl`；
   - **Step 3 · 逐消息投影、非破坏参数净化与同源门控**：
     - **原生 `role: "event"` 线层投影**：所有 12 类原生事件统一仅基于 `content` + 有效多模态图片 `parts` 投影为线层 `user` 内容（永不序列化 `meta`）：`compacted_context_anchor` 原文透传，其余 11 类包裹为 `<runtime_event name="...">...</runtime_event>`；
     - **非破坏工具参数净化（`sanitizeWireToolArguments`）**：三协议一致处理历史 `toolCalls[].arguments`：空/空白 → `"{}"`；合法有限 RFC 8259 JSON 对象 → 原文透传；合法非对象 JSON → `{"_value": parsed}`；非空非法/遗留截断/非有限 JSON → `{"_raw": boundedUtf8Prefix(raw, 8192)}`（绝不静默退化 `{}`）；
     - **全三协议同源门控（`isSameOriginModel`）**：见 §2.4；
   - **Step 4 · 折回尾部 Layer 7 通知**：在 Anthropic BP3 定位与 Extended Thinking 判定后按原序折叠追加至尾部 `user` 消息。

### 2.3 三内置协议精确行为对照

| 协议 (`provider.type`) | 端点默认拼接 | 核心线协议机制与中转兼容加固 |
|---|---|---|
| **`chat-completions`** | `<baseUrl>/chat/completions` | 支持可空增量字段、整值浮点/缺省 `index` 确定性槽位、多段数组 `delta.content`、见过合法 `finish_reason` 后省略 `[DONE]` 的整行 EOF 闭合及 `end_turn`/`tool_use`/`max_tokens` 别名；统一 `pushChatAssistant` 合并相邻无 `tool_calls` 助手消息；**严格通过 `isSameOriginModel` 门控 `reasoning_content`（异源剥离并跳过无正文无工具无推理的空助手步）**；含图工具回执就地文本占位，绝不伪造额外 `role: "user"` |
| **`openai-responses`** | `<baseUrl>/responses` | **强制无状态**（`"store": false`、禁用 `previous_response_id`、输出上限固定 `max_output_tokens`）；独立追踪 `itemId` 与 `callId` 防冲突；双层 `(outputIndex, contentIndex)` 去重与 `reasoning_summary_part.added` 延迟 `"\n\n"` 段落分隔；无损支持官方 `summary_text + encrypted_content` 与兼容网关 `content[reasoning_text]` 双通道，双分支均守卫孤立 `encrypted_content` 推理项；统一 `pushUserParts` 合并相邻 `user`；兼容 `response.completed` 内 `status: "failed"` 与稀疏 `response.failed` |
| **`anthropic-messages`** | `<baseUrl>/messages` | 自动注入 `anthropic-version: 2023-06-01`；跳过 `data: [DONE]` 与 `ping`；安全忽略未知 `content_block.type` 与未知 `delta.type`；64 上限仅计 `tool_use`；`message_stop` 按索引升序冲刷未闭合块；最多安放 **4 个 `cache_control: { type: "ephemeral" }` 断点**；`effort` 映射 `thinking.budget_tokens` 并预留 `>= 1024` 非思考余量；**精确 `lastPureUserIdx` 规则**：仅独立未与 `tool_result` 合并的 `role: "event"` 投影 `user` 消息才刷新 `lastPureUserIdx`，紧随 `role: "tool"` 合并的 `role: "event"`（含 `route_handoff`）保持含 `tool_result` 判定，确保跨路由无签名工具续行安全省略 `thinking` 防 HTTP 400；按总量语义归一化 `Usage.input` |

### 2.4 全三协议同源路由门控（`model` + `modelBindingHash`）

每条真实 `assistant` 消息持久化生成它的精确目录键 `model: "<providerId>/<modelId>"` 与可选底层路由指纹 **`modelBindingHash`**；`ModelPayload` 顶层透传 `(activeModelKey, activeModelBindingHash)` 给 L2 三协议与 `estimateInputTokens`。全三协议（含 `chat-completions`）统一经 `isSameOriginModel(msg, activeModelKey, activeModelBindingHash)` 门控：
- **同源**（`msg.model === activeModelKey` 且双端均具非空 `modelBindingHash` 时二者相等）：原样回放不透明推理签名、通道元数据与 `reasoning_content`（`signature` / `redactedData` / `encryptedContent` / `reasoningId` / `reasoningFormat` / `reasoningSummary` / `reasoning_content`）。
- **跨模型热切或同键换底层网关/路由**：自动剥离全部源绑定推理元数据与 `reasoning_content`（`chat-completions` 同步跳过无文本无工具的空助手残余步），绝不触发上游 HTTP 400。

### 2.5 双独立输出上限、协议感知估算、代理与封闭诊断

- **语义输出上限**：`clamp(min(maxOutputTokens, contextTokens) × 4, 1 MiB, 8 MiB)`，按解码后的正文 + 推理 + 工具参数 UTF-8 字节累计，超限报不可重试 `ModelError('model-output-too-large')`。
- **传输流上限**：`min(max(4 MiB, 语义上限 × 8), 64 MiB)`（或由 `streamByteLimit` 覆写），单 SSE 帧独立受 `1 MiB` 保护，超限报不可重试 `ModelError('model-stream-too-large')`。
- **协议感知静态估算（`estimateInputTokens(payload, protocol?)`）**：位于 L2 `llm/estimate`（包根直接导出，三协议间零反向依赖），先统一剥离有效内联多模态图片 `parts`（按 512×512 瓦片另算），再按有效 `provider.type`（缺省 `'chat-completions'`）调用目标协议纯线层编码器计量出站 UTF-8 字节，确保 `openai-responses` 推理摘要与 `anthropic-messages` 块结构如实进入上下文预算。
- **零散文 `isContextOverflow` 分类**：全局非溢出排斥优先（排除限流 TPM/RPM、`max_tokens` 输出参数及无 token/context/prompt 证据的纯 HTTP 载荷字节超限），覆盖 HTTP `400`/`413`、2xx 非 SSE 错误信封与 SSE 错误帧（含 `model_context_window_exceeded` 与前导空格 `" tokens >"`）。
- **封闭 16 枚举 `INVALID_STREAM_REASONS` 与无散文 `publicDiagnostics`**：`invalid-stream` 互斥双分支白名单——2xx 非 SSE 仅保留 `{ status: 200..=299, code? }`，SSE/L2 协议校验仅保留 `{ reason }`（16 封闭枚举：`malformed-json`、`non-object-frame`、`invalid-choices`、`invalid-delta`、`invalid-tool-call`、`conflicting-tool-identity`、`incomplete-tool-call`、`duplicate-tool-id`、`tool-call-limit`、`disallowed-tool-call`、`legacy-function-call`、`invalid-content-block`、`unexpected-post-terminal-output`、`empty-tool-stop`、`invalid-result-shape`、`missing-response-body`）；`ModelError.message === 'invalid-stream'` 且默认向 `stderr`/`fd 2` 写入 `0` 字节。
- **`DefaultProtocol` 装饰器与原生可选代理（默认直连）**：三语言包根导出 `defaultProtocol` / `createDefaultProtocol` / `DefaultProtocol` 及 `ProxyConfig`，缺省直连，支持 `env` 与 `custom`（非法配置报 `400 invalid-proxy`，HTTPS `CONNECT` 握手零上游头泄露）。Rust `Cargo.toml` 公开可组合 TLS features：`default = ["default-tls"]`、`default-tls`、`rustls-no-provider`（支持下游自行注入 `ring` 且 `--no-default-features` 零运行期 panic）与 `mcp`。

```ts
// TypeScript：使用 createDefaultProtocol({ proxy }) 包装自定义协议观察/代理路由
import { createDefaultProtocol, type ProviderProtocol } from 'solaris-agent';

const baseProtocol = createDefaultProtocol({
  proxy: { url: 'http://proxy.corp:8080', noProxy: ['localhost', '127.0.0.1', '.internal.corp'] },
});

const auditedProtocol: ProviderProtocol = {
  async *stream(request, signal) {
    const start = Date.now();
    for await (const event of baseProtocol.stream(request, signal)) {
      if (event.type === 'result') {
        metrics.record(request.provider.id, request.payload.model, Date.now() - start, event.usage);
      }
      yield event;
    }
  },
};
```

---

## 3. 多模态 `image` 内容块规范

适用于宿主 `Directive` `message` 块（`InputContentPart[]`）、原生 `role: "event"` `parts` 与领域工具 `toModelParts()` 返回值：

1. **规范形态**：有效内联图片严格定义为 `{ type: 'image', mediaType, data }` 且 `mediaType` 与 `data` 均非空（纯 Base64，**严禁传外链 URL**）；空文本块 `{"type":"text","text":""}` 绝不抑制非空消息正文的文本回退。
2. **严格魔数与尺寸校验**：仅允许 `image/png`、`image/jpeg`、`image/webp`、`image/gif` 四种魔数且须含非零宽高头，单张原始二进制上限 **`20 MiB`**，违规同步报 `400 invalid-image`。
3. **存储分层**：`<= 8,192` 字节内联保存；**`> 8,192` 字节**在提交锁外原子落盘为 `artifacts/<sha256>.bin`（`'flat'` 下为 `<sid>.artifacts/<sha256>.bin`），日志仅持久化 `{ type: 'image', mediaType, bytes, width, height, artifactRef }`。
4. **模态能力门控与无损降级**：
   - 当次向未声明 `'image'` 模态的模型提交图片 → 预检立即拒绝 **`400 modality-not-supported`**。
   - 历史已含图片的对话中途热切至纯文本模型 → 自动无损降级为 `[Image omitted: <mediaType> <bytes>B ...]` 文本占位符，不中断对话。

---

## 4. 统一工具分类：`Tool` 模型、`defineTool`、`defineMcpTools` 与保留工具名

内核建立**统一工具本体**：无论系统内置工具、宿主本地业务工具还是远端 MCP 工具，全部归属统一的 `Tool` 实体，并通过四个正交元数据维度精确分类：

| 维度 | 取值与默认规则 | 说明 |
|---|---|---|
| **`owner`** | `'system' \| 'registered'` | `'system'` 专指 SDK 内置运行时工具；宿主通过 `registeredTools`、`toolGroups` 与 `mcpSources` 注册的全部工具（含 MCP）均归属 `'registered'` |
| **`kind`** | `'system' \| 'builtin' \| 'mcp' \| 'custom'` | 内置运行时工具恒为 `'system'`；`defineMcpTools` 自动标注 `'mcp'`；`toolGroups` 中省略组 `kind` 时按组内工具一致 `kind` 自动推导（无显式声明取 `'custom'`，混杂报 `400 invalid-tool`） |
| **`group`** | 字符串键 | 系统工具恒为 `'system'`；`registeredTools` 核心工具固定为 `'default'`；`toolGroups` 动态组键匹配 `^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$` 且禁止 `'default'`（如 `'mcp:github'`、`'plugin:billing'`） |
| **`delivery`** | `'eager' \| 'deferred'` | 出站呈现模式：`'eager'` 直接注入完整 Schema；`'deferred'` 仅通过 `search_tools` 按需发现（优先级：`session override > toolGroup.delivery > Profile.toolPool.dynamicDelivery`） |

每个注册工具与系统工具均具备确定性 SHA-256 描述符指纹 **`fingerprint`**（覆盖名称、描述、参数 Schema、`usagePrompt`、`kind`、`idempotent`、`background` 等），用于热更新变更检测与执行前防漂移校验。

### 4.1 32 个 `RESERVED_TOOL_NAMES` 与 `conversation_*` 命名空间守卫

三语言同步维护完全一致的保留超集 **`RESERVED_TOOL_NAMES`**（32 项）及 **`isReservedToolName(name)`**（额外守卫全部 `conversation_*` 前缀，自动持续保留历史已更名内置名防冲突）；宿主注册撞名即报 `400 reserved-tool-name`：

| 分类 | 保留名 |
|---|---|
| 交付、黑板、调度与 HITL | `submit_turn_output`、`task_board`、`background_task`、`ask_user` |
| 附件与按需发现/召回 | `read_artifact`、`recall_context`、`search_tools`、`search_skills`、`load_skill`、`read_skill_resource` |
| 跨对话协作（8 正交 + `conversation_*` 前缀） | `conversation_spawn`、`conversation_configure`、`conversation_cancel`、`conversation_terminate`、`conversation_observe`、`conversation_ask`、`conversation_delegate`、`conversation_send`（以及所有 `conversation_*` 命名空间） |
| 12 类原生运行事件与历史保留事件名 | `conversation_consulted`、`conversation_inbox_delivery`、`delegation_assigned`、`delegation_settled`、`compacted_context_anchor`、`route_handoff`、`tool_scheduling_results`、`strict_mode_nudge`、`task_board_settle_reminder`、`completion_settle_feedback`、`task_board_notice`、`tool_changes_notice`、`completion_gate_reminder`、`completion_output_required` |

### 4.2 `defineTool` 完整字段与执行契约

| 字段 | 必填 | 说明与边界 |
|---|---|---|
| `name` | 是 | 匹配 `^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`，不得触发 `isReservedToolName`，跨组/同组全局唯一 |
| `description` | 是 | 非空字符串，发送给模型的工具说明 |
| `parameters` | 是 | `type: 'object'` 的 JSON Schema（运行时校验器支持 `anyOf`、联合 `type` 与 `additionalProperties: false`） |
| `kind` | 否 | `'builtin' \| 'mcp' \| 'custom'`（默认 `'custom'`；禁止用户声明 `'system'`） |
| `usagePrompt` | 否 | 工具激活时自动注入 Layer 4b 系统提示词的专项操作手册（延迟工具仅在被 `search_tools` 准入后注入） |
| `parse(raw)` | 否 | 参数结构化与归一化回调；准备后序列化值上限 `1 MiB`（超限报 `tool-arguments-too-large` 且零外部执行）；大于 `64 KiB`（按外置 JSON 序列化字节判定）自动卸载为附件引用，冷恢复不重调 `parse`；历史消息中单调用 `toolCalls[].arguments` `<= 256 KiB` 原样保真，超限生成 `<= 8 KiB` 确定性合法 JSON 摘要 |
| `execute(args, ctx)` | 是 | 业务执行逻辑（同步或异步）；`ctx` 携带 `sessionId`、`conversationId`、`parentConversationId`、`depth`、`profileKey`、`turnId`、`callId`、`callRef`、`signal`、只读 `conversationMetadata`、`heartbeat()`、`reportProgress(summary)`（512 码点截断实时推送至 `WatchStream` `tool_progress`，零日志落盘）、`expiresAt` 与服务工具 `ready(val)` |
| `toModel(evidence)` / `toModelParts(evidence)` | 否 | 自定义模型可见投影（默认按当前模型 `contextTokens` 的 `10%` 动态计算有界截断上限，未传入兜底 `64 KiB`、单调用硬上限 `256 KiB`、并行批次共享 `<= 384 KiB`，超限自动转存 `p1.` 供 `read_artifact` 按需分页；`toModelParts` 可返回图文混合块且双份持久化时自动减半文本预算） |
| `idempotent` / `replay` | 否 | 默认 `idempotent: false`（`replay: 'unsafe'`）；进程崩溃已落盘 `dispatchStarted` 但缺回执时，`recover()` **永不自动重派外部工具**——幂等项（`replay: 'safe'`）收敛为 `status: 'failed', error.code: 'interrupted-by-crash'`，非幂等项收敛为 `status: 'failed', error.code: 'interrupted-unknown', effectUncertain: true`（活态 `cancel`/`terminate` 排空超时未归的非幂等项收敛为 `result-unknown + effectUncertain: true`） |
| `approvalPolicy` | 否 | `'never' \| 'always' \| (args, ctx) => boolean \| { status: 'allow' \| 'deny' \| 'require_approval', summary?, reason?, metadata? }`；优先级 **`Tool > Profile.humanInteraction.approvalPolicy > 'never'`** |
| `background` | 否 | `{ foregroundTimeoutMs?: 100..60_000 (默认 15_000), maxLifetimeMs?: 1_000..7_200_000 (默认 1_800_000), allowDetach?: boolean, kind?: 'service' }`；必须满足 `foregroundTimeoutMs < maxLifetimeMs` |

### 4.3 MCP 工具源 (`defineMcpTools`)

- 可选依赖按需安装（TS 动态 `import()`；Python `solaris-agent[mcp]`；Rust `--features mcp`）。
- 通过唯一 `name_prefix` 命名空间隔离远端工具，自动标注 `owner: 'registered'`、`kind: 'mcp'`；装配或握手失败时公开错误 `details` **仅回显 `name_prefix` 与稳定分类码，绝不回显启动命令、环境变量或子进程 stderr 原文**。
- 对于需要后台异步加载、故障重连或按服务独立启停的 MCP 场景，推荐在宿主侧异步建连后以 `toolGroups: { 'mcp:<server>': { kind: 'mcp', tools, delivery: 'deferred', enabled: true } }` 经 `server.updateSurface(patch)` 动态注入，启动零阻塞。

---

## 5. 动态 Host Surface：`updateSurface(patch)`、`modelDefaults()` 与 `bindingFallback`

`AgentServer` **有且仅有唯一的热更新原语 `updateSurface(patch)`**，以单次原子快照切换更新整个服务器面：

### 5.1 `UpdateSurfacePatch` 可更新字段与合并语义

| 字段 | 合并语义与约束 |
|---|---|
| `providers` | 全量替换 Provider 目录；结合 `bindingFallback` 校验活跃分支与在途 `pendingSpawn` 引用完整性 |
| `profiles` | 全量替换 Profile 集合；严格校验所有 `Profile.tools`/`deferredTools`/`serialTools` 仅引用 `'default'` 核心组工具 |
| `defaultProfileId` | 替换默认 Profile ID（须存在于更新后的 `profiles` 中） |
| `registeredTools` | 全量替换非 `mcpSources` 的宿主核心工具（固定归属 `'default'` 组，保留装配期已连接 `mcpSources` 工具） |
| `toolGroups` | **按组键局部合并**：`{ [groupKey]: ToolGroupUpdate \| null }`；传 `ToolGroupUpdate`（`{ tools, kind?, delivery?, enabled? }`）原子 upsert 该组，传 `null` 删除整组，未提及的既有组保持不变（支持多个后台 MCP 协程并发增量注入零丢更新） |
| `skills` | 全量替换服务器级内存 `HostSurface.skills` 技能目录（零磁盘写入，立即对全部会话生效；若服务已绑定 `skillLoader`，宿主直接传入 `skills` 将被以 **`409 skill-loader-managed`** 拒绝） |
| `workspaceInstructions` | 替换工作区级共享系统指令（传 `null` 清除） |

### 5.2 锁序、活跃分支收窄预检与统一内存 `SkillLoader`

1. **严格全局锁序**：`update_mutex → 全部已打开及正在打开会话的 commitMutex（按 sessionId 字典序升序）→ 短暂快照写锁`，彻底杜绝死锁与 TOCTOU；任务级重入守卫（TS `AsyncLocalStorage` / Python `ContextVar` / Rust `task_local!`）拦截回调内重入 `updateSurface` 或 `skillLoader.reload()` 并立即抛出 **`409 reentrant-surface-update`**。
2. **活跃分支收窄预检与 O(1) `surfaceShrunk` 快路径**：
   - `updateSurface` 仅扫描已打开会话的**当前活跃分支**（含活跃分支上的已关闭对话）+ 活跃排队 `pending-directive` + 在途 `pendingSpawn`（`{ profileKey, model, effort? }`），**冻结的历史分支不再阻断模型/Profile/预设在线退役**（后续 `rewind()` 时由单哈希与完整性门禁守护）；
   - `isSurfaceShrunk(prev, next)` 同时检测 Profile/Model/Preset 移除以及同键模型 `reasoningEfforts` 档位收窄；无收缩时 O(1) 快速放行；
   - 删除活跃分支或 `pendingSpawn` 引用的 Profile/Preset → **`409 surface-in-use`**；收缩掉在途 `pendingSpawn` 预留的 `model` 或 `effort` → **无论 `bindingFallback` 策略为何均恒拒 `409 model-in-use` / `409 effort-in-use`**；已持久化对话或排队指令的 `model`/`effort` 失效时按 §5.3 `bindingFallback` 策略裁决。
3. **规范等价与闭包同一性解耦**：
   - 规范描述符等价且执行闭包全部同一 → no-op，返回 `{ generation, changed: false, retired: resolved }`；
   - 规范描述符等价但执行闭包已更新（如 MCP 断线重连新客户端）→ 原子安装新快照并返回 `retired` 排空 Promise，同时 `changed: false`、**不递增 `generation`、不发 `tools_changed`/`skills_changed`、不注入 `<tool_changes>`**。
4. **两档生效粒度、`skills_changed` 与 `retired` 排空**：
   - **Turn Start 锁定不可变内存 `HostSurfaceSnapshot`**：`providers`、`profiles`、`registeredTools`、`skills`、`workspaceInstructions` 贯穿整轮；
   - **步级 `BoundaryCommit` 生效动态面**：`toolGroups` 增删启停与会话覆盖层在下一步 `BoundaryCommit` 生效；
   - `retired` 在旧版本工具无在途执行且无已批准待派发调用时 resolve，宿主可据此安全关闭旧 MCP 进程。
5. **统一内存 `SkillLoader`（零第三方依赖）**：
   - 支持 `createSkillLoader({ roots, staticSkills?, transform?, discoverOptions?, watch?, onReload? })` 1-to-1 后置原子绑定至 `AgentServerOptions.skillLoader`（与 `skills` 互斥）；合并序 `[...transformedDiscovered, ...staticSkills]`；内置防抖 `lstat` 指纹监控，也支持关闭轮询由宿主显式调 `await loader.reload()`（关闭后报 `503 loader-closed`）。

### 5.3 实时默认模型快照（`server.modelDefaults()`）与开放式回落策略（`bindingFallback`）

#### `server.modelDefaults()` / `server.model_defaults()`
按 `HostSurfaceSnapshot` 代次构建一次并缓存只读冻结投影（真 O(1) 读取、零磁盘 I/O、零密钥泄露）：

```ts
type ModelDefaultsSnapshot = {
  readonly generation: number;
  readonly defaultProfileId: string;
  readonly profiles: Readonly<Record<string, ProfileModelDefaults>>;
  readonly models: Readonly<Record<string, ModelCapabilitySummary>>;
};
type ProfileModelDefaults = {
  readonly profileId: string;
  readonly defaultModel: string;
  readonly defaultEffort: ReasoningEffort | null;
  readonly fallbackEffort: ReasoningEffort | null; // 内置回落策略针对该 Profile 默认模型推导出的档位
  readonly defaultMaxOutputTokens: number | null;
  readonly allowedModels: readonly string[];
};
type ModelCapabilitySummary = {
  readonly model: string;
  readonly providerId: string;
  readonly protocol: ProviderType;
  readonly contextTokens: number;
  readonly maxOutputTokens: number;
  readonly reasoningEfforts: readonly ReasoningEffort[];
  readonly inputModalities: readonly InputModality[];
};
```

> **重要语义区分（出生规则 vs `fallbackEffort`）**：
> - **新对话出生（`resolveInitialBinding`）**：若 `Profile.models.defaultEffort` 已配置且被目标模型支持，则采用之；若省略或不被目标模型支持，则写入 `effort: null` 并**在出站线层省略 `effort` 交由上游 LLM 自行决定**——**即便目标模型仅声明了唯一 1 个 `reasoningEfforts` 档位亦不自动带上该档位**。
> - **`fallbackEffort`**：严格定义为**内置 `'fallback'` 回落策略针对该 Profile 默认模型推导出的档位**（不预测自定义回调决策，也不改变上述出生规则），用于失效绑定兜底观测。

#### 开放式 `AgentServerOptions.bindingFallback`
默认值为 **`'fallback'`**，支持 `'fallback' | 'strict' | ResolveBindingFallback`（非法值装配期报 `400 invalid-server-config`），贯通 `phase ∈ { 'surface_update', 'open', 'rebind', 'rewind', 'execution' }`：

- **内置 `'fallback'` 三级 `effort` 兜底规则（`resolveFallbackEffort`）**：
  - `reason === 'effort-unsupported'` 时保持当前模型；`reason === 'model-unavailable'` 时回落至实时 `profile.models.default` 并钳位 `maxOutputTokens`；
  - 兜底 `effort` 严格按三级推导：① 已配置且被目标模型支持的 `profile.models.defaultEffort`；② 目标模型 `reasoningEfforts` 仅有唯一 1 档时选用该唯一档位；③ 其余情况（0 档或多档无合法默认）回落为 `null`（线层不传 `effort`）。
- **`'strict'` 或自定义回调返回 `{ action: 'reject' }`**：`surface_update` 报 `409 model-in-use` / **`409 effort-in-use`**（`{ sessionId, conversationId, profileId, model, effort, supportedEfforts }`）；真冷开 `open` 标 `compatible: false`；`rebind` 报 `400`；`rewind`/`execution` 报 `409 implementation-incompatible`。
- **自定义同步回调 `resolveBindingFallback(ctx)`**：接收 `{ reason, phase, sessionId, conversationId, profileId, currentBinding, liveDefaults }`（在 `phase === 'surface_update'` 中请读取 `ctx.liveDefaults` 而非尚未切换的 `server.modelDefaults()`），返回 `{ action: 'fallback', model?, effort?, maxOutputTokens? }` 或 `{ action: 'reject' }`。返回非法值或抛错在写路径 fail-closed 报 **`400 invalid-fallback-binding`**，在冷开 `open` 阶段记 `compatible: false` 并填充诊断 `invalidFallbackBindings`。
- **严格区分在线相位与真冷开相位**：已打开兼容会话（含活态 `forkSession`）在热更与运行期使用 `surface_update` / `execution`；仅真正冷开 `openSession`（及冷开即漂移未 `rebind` 的会话）使用 `phase: 'open'`。写边界（`directive`/`configure`/`BoundaryCommit`/`drain`/`rewind`/`rebind`）仅对非 `'closed'` 对话原子落盘回落绑定并发射携带 `fallbackReason` 的 `conversation_binding` 事件；所有只读与辅助入口（`probe`/`sideband`/`conversation_ask`/`context`/`compact`/`recall_context`）在内存执行完全一致的等效解析并钳位继承 `maxOutputTokens`；**当次显式传入非法 `model`/`effort`/`maxOutputTokens` 绝不走回落，仍严格报 `400`**。

```ts
// TypeScript：自定义 bindingFallback 策略（如将退役的 xhigh 平滑降档为 high）
const server = await createAgentServer({
  dataDir,
  profiles, providers, registeredTools, resolveCredential,
  bindingFallback: ctx => {
    if (ctx.reason === 'effort-unsupported' && ctx.currentBinding.effort === 'xhigh') {
      const cap = ctx.liveDefaults.models[ctx.currentBinding.model];
      if (cap?.reasoningEfforts.includes('high')) {
        return { action: 'fallback', effort: 'high' };
      }
    }
    return { action: 'fallback' }; // 其余字段交由内置三级规则兜底
  },
});

const defaults = server.modelDefaults(); // O(1) 实时只读快照
```

---

## 6. 结构化 `implementationHash`（Descriptor v7）与显式 `session.rebind()`

每个 `Session` 持久化其**基于活动分支结构契约不变量**的确定性 SHA-256 指纹 `implementationHash`（Descriptor **`version: 7`**）：
- **仅哈希活动分支结构面**：`seedProfileIds = { rootProfileId } ∪ { 当前活动分支可见对话的 profileKey }` 与 `boundModels = { p.models.default } ∪ { 当前活动分支经有效绑定解析后的对话模型 }`，仅涵盖可达 Profile 的结构字段（静态核心工具结构定义［不含 `description`/`usagePrompt`］、`toolPool`、`completion` 结构、`retention`、`delegation` 结构开关［不含 `allowedProfiles` 与 `allowConfigure`］、`toolScheduling`、`background`、`humanInteraction` 结构开关［不含软超时］、`taskBoard`）。
- **明确剔除软文本与增量项（冷开零 `409`）**：修改 `workspaceInstructions`、`profile.instructions`、`profile.instructionPresets`、`profile.knowledge`、`profile.limits`（含 `limits.modelRetry`）、`profile.context`（含 `compaction.{maxOutputTokens, effort}`）、`profile.delegation.allowConfigure`、`server.skills`、`toolGroups` 或新增未使用的 `models.allowed`/`delegation.allowedProfiles`/`settlePresets` **绝不改变指纹、绝不触发 `409 implementation-incompatible`**。
- **v7 卷平滑兼容**：`v0.20.0` 保持 `implementationHash` v7 内部规范键与 `v0.19.0` 按位等价，既有 `v0.19.0` v7 会话卷直接打开零 `409`。
- **精确引用完整性守卫与原子对账**：`compatible = (boundHash === availableHash) && referentialIntegrityOk`；在首次引入新 `profileKey`、任意变更 `activeBinding.model` 的提交（含回落物化）及 `rewind(pointId)` 同步原子对账 `BINDING_KEY`。

1. **指纹或引用漂移保护**：重启部署后若结构指纹变化或已绑定 Profile/模型/在用预设/回落校验失败，`openSession()` 仍允许全部只读查询与 `cancel` 收尾，但拒绝新轮次、`resume()`/`resumeAll()` 或未绑定恢复（报 `409 implementation-incompatible`）。
2. **`updateSurface` 协同推进与冷漂移隔离**：运行期调用 `server.updateSurface(patch)` 导致结构指纹变化时，仅对**更新前已处于 `compatible === true` 的已打开会话**同步推进其绑定记录（软变更零写入）；对**冷打开时本身已漂移的旧会话**绝不静默“洗白”，仍严格要求宿主显式 `rebind()`。
3. **显式静止重绑定**：宿主确认全会话静止（无活跃对话/未决回调/关闭屏障，否则报 `409 session-busy`）后调用 `session.rebind({ expectedCommitSeq?, expectedHash? })`，完成引用完整性核验并对活跃分支所有非 `'closed'` 对话物化合法回落绑定（已 `'closed'` 对话永不改写），再以 CAS 原子追加新绑定记录；**历史已冻结模型请求保留原绑定，新绑定仅作用于其后新轮次**。
