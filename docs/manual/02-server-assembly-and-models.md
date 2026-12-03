# 02 · 服务装配、动态 Host Surface 与三协议模型目录

> 对应共同合同：[model-catalog@0.7.0](../../openspec/specs/model-catalog/spec.md) · [tool-conversations@0.12.0](../../openspec/specs/tool-conversations/spec.md) · [session-configuration@0.7.0](../../openspec/specs/session-configuration/spec.md)

本层规范 `AgentServer` 的启动装配流水线、不可变版本化 `HostSurfaceSnapshot` 与单一原子热更新入口 `updateSurface(patch)`、统一工具分类体系、三套内置模型线协议、多模态图片管线，以及实现兼容性指纹（`implementationHash`）与显式重绑定（`rebind`）。

---

## 1. `createAgentServer` 确定性启动顺序

三语言严格按以下顺序装配服务，确保任意早期错误**零触盘、零锁泄漏、零 MCP 子进程泄漏**：

```text
1. 同步校验基础参数（dataDir 非空、profiles/providers 非空、resolveCredential 等回调类型）
2. 同步校验 StorageOptions（UTF-8 字节上限、安全路径、设备名、保留名与 sidecar 碰撞）→ 失败报 400
3. 同步校验 Provider 目录、Profile 唯一性、模型引用存在性、toolPool.groups 合法性、delegation.allowedProfiles 与 defaultProfileId → 失败报 400
4. 若 lockScope === 'volume'，获取 VolumeLock → 冲突报 409 volume-already-open
5. 零写入扫描 detectStorageLayoutMismatch → 错配时先关锁再报 409 storage-layout-mismatch
6. 创建 dataDir / sessionsRoot（失败时先关锁再报 503 storage-failed）
7. 连接可选 mcpSources、合并 registeredTools（固定归属 'default' 核心组）与可选初始 toolGroups（键禁止 'default'），校验跨组无重名（409 tool-name-conflict）且 Profile.tools/deferredTools/serialTools 仅引用已注册的核心组工具（400 tool-not-registered）→ 任一步失败关闭全部已连接 MCP 并释放锁
8. 发布 generation = 1 的不可变 HostSurfaceSnapshot 并返回 AgentServer 句柄
```

### `AgentServer` 公开操作全集

| 方法（TS / Py / Rust） | 语义与关键约束 |
|---|---|
| `createSession` / `create_session` | 原子创建 `session:meta`（`schemaVersion: 6`）、根对话 `'main'`（按 `Profile.toolPool` 初始化）与可选初始 `TaskBoard`；同名存在返 `409 session-already-exists` |
| `openSession` / `open_session` | 先只读预检 `schemaVersion === 6`（不符零副作用返 `409 session-schema-unsupported`），再异步冷加载已存在会话，**绝不隐式启动恢复、模型采样或工具重跑**；不存在返 `404`；跨进程持锁返 `409 session-already-open` |
| `forkSession` / `fork_session` | 存储层原生跨会话安全点分叉（详见 [第 08 章](08-recovery-timeline-and-fork.md#3-跨会话安全点分叉-forksession)） |
| `deleteSession` / `delete_session` | 仅删除静止会话（未打开会话只读验证 `pointReady`，非静止返 `409 session-busy`）；持锁原子 `rename` 清理（并尽力清理旧版遗留 `skills.json`） |
| `listSessions` / `list_sessions` | 零写入按字典序枚举 `sessionsRoot` 内有效 `sessionId` |
| `listSessionSummaries` / `inspectSession` | 容错会话摘要列表与 100% 无锁只读检视句柄 `SessionInspector`（详见 [第 07 章](07-layer5-hitl-watch-taskboard-and-surface.md#5-零副作用纯同步只读观察表面)） |
| `updateSurface` / `update_surface` | **唯一原子热更新入口**（详见本文 §5），支持运行期热替换 Providers、Profiles、核心工具、动态 `toolGroups`、内存 `skills`（未绑定 `skillLoader` 时；已绑定直接传 `skills` 返 `409 skill-loader-managed`）与工作区指令，返回 `{ generation, changed, retired }` |
| `listTools` / `list_tools` / `listSkills` / `list_skills` | 纯只读枚举当前 `HostSurfaceSnapshot` 的全量工具或内存技能目录（支持按 `prefix` 过滤，非法前缀报 `400 invalid-skill-id`，零宿主路径泄漏） |
| `profiles` | 返回当前 `HostSurfaceSnapshot` 的 `ProfileDefinition` 只读列表 |
| `close` | 单飞异步关闭：同步标记关闭 → 先解绑 `skillLoader` 并停止/排空监控与重载 → 等待在途操作/热更新/删除/只读扫描排空 → 关闭全部会话与会话锁 → 关闭 MCP 连接 → 释放卷锁 |

---

## 2. 模型目录（`Provider`）与内置三线协议

每个模型在系统内以全局唯一目录键 **`"<providerId>/<modelId>"`** 标识（`providerId` 不得含 `/`），支持多个目录条目映射到同一远端 `wireModelId` 且各自独立设置上下文窗口、输出上限、流上限与推理档位。

### 2.1 `Provider` 与 `ProviderModel` 字段规格

| 字段 | 说明与约束 |
|---|---|
| `id` | 非空字符串，不含 `/`；同一服务内唯一（重名报 `400 duplicate-provider`） |
| `type` | `'chat-completions'`（默认）\| `'openai-responses'` \| `'anthropic-messages'` |
| `baseUrl` / `endpoint.url` | 二选一互斥。按原始字符串执行 RFC 3986 严格校验（禁止 C0/空格/反斜杠/`?`/`#`/空 authority/userinfo `@`/非 http(s)），合法地址原样保留不重序列化 |
| `endpoint.query` / `endpoint.headers` | 可选附加查询参数与普通请求头（禁止覆盖 `authorization`、`content-type`、`x-api-key`、`host` 等保留头） |
| `auth` | `{ scheme: 'bearer' \| 'x-api-key', credentialRef, header? }`；仅 `'x-api-key'` 允许自定义合法 `header` 名；凭据按每次请求经 `resolveCredential(credentialRef)` 现取，绝不缓存或写入日志 |
| `outputLimitField` | 可选覆写输出上限字段名：`chat-completions` 默认 `max_completion_tokens`（可改 `max_tokens`）；`openai-responses` 仅限 `max_output_tokens`；`anthropic-messages` 仅限 `max_tokens` |
| `models[].id` / `wireModelId` | 目录逻辑 ID 与实际出站模型名（缺省等于 `id`） |
| `models[].contextTokens` / `maxOutputTokens` | 正整数，决定上下文预算与语义输出上限 |
| `models[].streamByteLimit` | 可选正整数（`<= 64 MiB`），仅覆写传输流字节上限，不改变语义输出上限 |
| `models[].reasoningEfforts` | 可选支持档位白名单（子集自 `none \| minimal \| low \| medium \| high \| xhigh \| max`）；省略表示允许全部标准档位 |
| `models[].inputModalities` | 可选 `('text' \| 'image')[]`（必须含 `'text'`），默认 `['text']` |
| `models[].thinkingBudgets` | 可选按推理档位（`minimal..max`）显式声明思考 token 预算（每项 `>= 1024`） |
| `models[].type` / `auth` / `baseUrl` / `endpoint` / `outputLimitField` | **`v0.14.0` 模型级可选接入覆写（严格 camelCase，三语言严禁显式 `null`/`None`）**：允许单一逻辑 Provider（如多协议聚合网关/路由器）在保留顶层默认 `auth` 与 `baseUrl` XOR `endpoint.url` 的前提下，按模型覆写协议类型、认证配置、目标地址/网关 `query`/`headers`（同条目 `baseUrl` 与 `endpoint.url` 互斥，换地址保留继承的 `query`/`headers`，`endpoint: {}` 全量继承，`headers: {}`/`query: {}` 显式清空）及 `outputLimitField`（跨协议省略时自动重置，不继承不兼容字段；跨层 `auth.header` 冲突统一在有效配置上校验报 `400 invalid-provider-header`）。运行时经幂等 `resolveEffectiveProvider(provider, entry)` 保留逻辑 `provider.id` 并剥离返回副本 `models[]` 中的 5 项覆写键（确保 `validateProvider(eff)` 恒通过且自定义 `Protocol` 装饰器对 `req.provider` 的运行时改写委托给 `DefaultProtocol` 时绝不被覆盖），贯通 `turn`/`sideband`/`probe`/`compaction`/`recall` 凭据解析与出站派发，同时保持既有单协议 Provider 的 `modelBindingHash` 按位零漂移（零 `409`） |

### 2.2 三内置协议精确行为对照

| 协议 (`provider.type`) | 端点默认拼接 | 核心线协议机制 |
|---|---|---|
| **`chat-completions`** | `<baseUrl>/chat/completions` | 解析 `delta.content` 与 `delta.reasoning_content` 为有序 `ContentBlock`；同帧正文先于推理；所有含 `tool_calls` 的 `synthetic: true` 助手消息自动注入 `"reasoning_content": ""` 兼容强制校验网关；含图工具回执就地文本占位，绝不伪造 `role: "user"` |
| **`openai-responses`** | `<baseUrl>/responses` | **强制无状态**：固定 `"store": false`、禁用 `previous_response_id`、输出上限固定 `max_output_tokens`；非 `'none'` 推理档位自动发送 `reasoning: { effort, summary: "auto" }` 与 `include: ["reasoning.encrypted_content"]`（`effort: "none"` 仅发 `reasoning: { effort: "none" }`）；同时无损支持官方 OpenAI `summary_text` + `encrypted_content` 与 DeepSeek 等兼容网关的 `content[reasoning_text]` 推理通道（通过 `reasoningFormat` / `reasoningSummary` 区分，严格按源 `<providerId>/<modelId>` 隔离）；在线层剥离尾部 Layer 7 通知（`task_board_notice`/`tool_changes_notice`）并将所有剩余 `synthetic: true` 合成工具对投影为结构化 `role: "user"` 项（保留多模态 `input_image`，持久化日志不变），彻底避免未声明合成 `function_call` 引发 HTTP 400 |
| **`anthropic-messages`** | `<baseUrl>/messages` | 自动注入 `anthropic-version: 2023-06-01`；最多安放 **4 个 `cache_control: { type: "ephemeral" }` 前缀断点**；`effort` 映射为 `thinking.budget_tokens` 并自动夹取预留 `>= 1024` 非思考输出余量；若尾部助手消息无签名（如 `postEvent` 唤醒、压缩锚点、跨模型切换后）自动省略 `thinking` 避免 HTTP 400，待下一真实用户轮自动恢复；按总量语义归一化 `Usage.input` |

### 2.3 跨模型不透明推理签名隔离

每条非合成 `assistant` 消息持久化生成它的精确目录键 `model: "<providerId>/<modelId>"`。重放上下文时（L4 上下文装配与 L2 线协议双层门控）：
- **目标模型 + 网关绑定与历史源一致**：原样回放不透明推理签名与通道元数据（`signature` / `redactedData` / `encryptedContent` / `reasoningId` / `reasoningFormat` / `reasoningSummary`）。
- **热切模型或切换网关**：自动剥离全部 6 项源绑定推理元数据，保证跨厂商/跨模型平滑续跑不触发上游 400 验签或格式报错。

### 2.4 双独立输出上限与可重试分类

- **语义输出上限**：`clamp(min(maxOutputTokens, contextTokens) × 4, 1 MiB, 8 MiB)`，按解码后的正文 + 推理 + 工具参数 UTF-8 字节累计，超限报不可重试 `ModelError('model-output-too-large')`。
- **传输流上限**：`min(max(4 MiB, 语义上限 × 8), 64 MiB)`（或由 `streamByteLimit` 覆写），单 SSE 帧独立受 `1 MiB` 保护，超限报不可重试 `ModelError('model-stream-too-large')`。
- **`DefaultProtocol` 装饰器与原生可选代理配置（默认直连 `no_proxy`）**：三语言均从包根导出 `defaultProtocol` / `createDefaultProtocol` / `DefaultProtocol` 及 `ProxyConfig`（零新增第三方依赖），缺省始终保持直连（`none` / `no_proxy`），按需支持 `env`（每次请求按小写优先解析 `http_proxy`/`HTTP_PROXY`/`https_proxy`/`HTTPS_PROXY`/`all_proxy`/`ALL_PROXY`/`no_proxy`/`NO_PROXY`，非法或不受支持协议如 `socks5://` 请求期 fail-closed 返回 `transport`/`send-exception`，Python 保持 `trust_env=False` 避免 `.netrc` 注入）与 `custom`（互斥 `url` 或分协议 `http`/`https` + 统一 `noProxy` 匹配器支持 `*`/域名后缀/IP/CIDR/`:port`，仅 `http://`/`https://`，构造期非法报 `400 invalid-proxy`，UTF-8 Basic 认证在 `Debug`/`repr` 脱敏防泄露，严禁自动跟随 3xx 且 HTTPS `CONNECT` 握手零上游头泄露）。宿主可继续用薄层装饰器包装自定义审计、指标或网关参数覆写，无需重写协议编解码：

```ts
// TypeScript：使用 defaultProtocol 或 createDefaultProtocol({ proxy }) 包装自定义协议观察/代理路由
import { createDefaultProtocol, defaultProtocol, type ProviderProtocol } from 'solaris-agent';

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

- **零依赖 HTTP `Retry-After`、无散文 `Error.details` 与默认零 `stderr`**：三内置协议在真实 HTTP `429`/`503` 读取响应体前解析 `Retry-After`（整数秒饱和钳位 + 严格 RFC 7231 IMF-fixdate，上限 `300_000 ms`），将封闭 7 枚举无散文 `details.transport` / `incomplete-stream` / `stream-idle-timeout` / `rate-limit` / 2xx 非 SSE `invalid-stream` 经按码白名单 `publicDiagnostics` 落盘至 `attempt.error.details` 与 `turn.error.details` 并透出 `turn_failed`/`attempt_retry`，默认向进程 `stderr`/`fd 2` 写入 `0` 字节（Rust `llm/` 零 `unsafe`）。

---

## 3. 多模态 `image` 内容块规范

适用于宿主 `Directive` `message` 块（`InputContentPart[]`）与领域工具 `toModelParts()` 返回值：

1. **规范形态**：`{ type: 'image', mediaType, data }`（纯 Base64，**严禁传外链 URL**）。
2. **严格魔数与尺寸校验**：仅允许 `image/png`、`image/jpeg`、`image/webp`、`image/gif` 四种魔数且须含非零宽高头，单张原始二进制上限 **`20 MiB`**，违规同步报 `400 invalid-image`。
3. **存储分层**：`<= 8,192` 字节内联保存；**`> 8,192` 字节**在提交锁外原子落盘为 `artifacts/<sha256>.bin`（`'flat'` 下为 `<sid>.artifacts/<sha256>.bin`），日志仅持久化 `{ type: 'image', mediaType, bytes, width, height, artifactRef }`。
4. **模态能力门控与无损降级**：
   - 当次向未声明 `'image'` 模态的模型提交图片 → 预检立即拒绝 **`400 modality-not-supported`**。
   - 历史已含图片的对话中途热切至纯文本模型 → 自动无损降级为 `[Image omitted: <mediaType> <bytes>B ...]` 文本占位符，不中断对话。

---

## 4. 统一工具分类：`Tool` 模型、`defineTool`、`defineMcpTools` 与 20 个保留工具名

自 `v0.8.0` 起，内核建立**统一工具本体**：无论系统内置工具、宿主本地业务工具还是远端 MCP 工具，全部归属统一的 `Tool` 实体，并通过四个正交元数据维度精确分类，便于宿主（如 Grow）无歧义枚举与按组管理：

| 维度 | 取值与默认规则 | 说明 |
|---|---|---|
| **`owner`** | `'system' \| 'registered'` | `'system'` 专指 SDK 内置运行时工具；宿主通过 `registeredTools`、`toolGroups` 与 `mcpSources` 注册的全部工具（含 MCP）均归属 `'registered'` |
| **`kind`** | `'system' \| 'builtin' \| 'mcp' \| 'custom'` | 内置运行时工具恒为 `'system'`；`defineMcpTools` 自动标注 `'mcp'`；`toolGroups` 中省略组 `kind` 时按组内工具一致 `kind` 自动推导（无显式声明取 `'custom'`，混杂报 `400 invalid-tool`） |
| **`group`** | 字符串键 | 系统工具恒为 `'system'`；`registeredTools` 核心工具固定为 `'default'`；`toolGroups` 动态组键匹配 `^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$` 且禁止 `'default'`（如 `'mcp:github'`、`'plugin:billing'`） |
| **`delivery`** | `'eager' \| 'deferred'` | 出站呈现模式：`'eager'` 直接注入完整 Schema；`'deferred'` 仅通过 `search_tools` 按需发现（优先级：`session override > toolGroup.delivery > Profile.toolPool.dynamicDelivery`） |

每个注册工具与系统工具均具备确定性 SHA-256 描述符指纹 **`fingerprint`**（覆盖名称、描述、参数 Schema、`usagePrompt`、`kind`、`idempotent`、`background` 等），用于热更新变更检测与执行前防漂移校验。

### 4.1 20 个内置保留工具名（禁止宿主注册重名）

以下名称由内核按 `Profile` 能力开关自动装配或用于合成历史/尾部通知，宿主传入 `defineTool`、`toolGroups` 或 MCP 前缀撞名即报 `400 reserved-tool-name`：

| 分类 | 保留工具名 |
|---|---|
| 交付与黑板 | `submit_turn_output`、`task_board` |
| 附件与按需召回 | `read_artifact`、`recall_context`、`search_tools`、`search_skills`、`load_skill` |
| 跨对话协作（5 正交） | `conversation_spawn`、`conversation_observe`、`conversation_ask`、`conversation_send`、`conversation_cancel` |
| 调度与人机交互 | `background_task`、`ask_user` |
| 合成记录与 Layer 7 保留符 | `task_board_notice`、`tool_changes_notice`、`conversation_consulted`、`conversation_inbox_delivery`、`completion_gate_reminder`、`completion_settle_feedback` |

### 4.2 `defineTool` 完整字段与执行契约

| 字段 | 必填 | 说明与边界 |
|---|---|---|
| `name` | 是 | 匹配 `^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`，不得与 20 个保留名冲突，跨组/同组全局唯一 |
| `description` | 是 | 非空字符串，发送给模型的工具说明 |
| `parameters` | 是 | `type: 'object'` 的 JSON Schema |
| `kind` | 否 | `'builtin' \| 'mcp' \| 'custom'`（默认 `'custom'`；禁止用户声明 `'system'`） |
| `usagePrompt` | 否 | 工具激活时自动注入 Layer 4b 系统提示词的专项操作手册（延迟工具仅在被 `search_tools` 准入后注入） |
| `parse(raw)` | 否 | 参数结构化与归一化回调；准备后序列化值上限 `1 MiB`（超限报 `tool-arguments-too-large` 且零外部执行）；大于 `64 KiB` 自动卸载为附件引用，冷恢复不重调 `parse` |
| `execute(args, ctx)` | 是 | 业务执行逻辑（同步或异步）；`ctx` 携带 `sessionId`、`conversationId`、`parentConversationId`、`depth`、`profileKey`、`turnId`、`callId`、`callRef`、`signal`、只读 `conversationMetadata`、`heartbeat()`、`reportProgress(summary)`（512 字符截断实时推送至 `WatchStream` `tool_progress`，零日志落盘）、`expiresAt` 与服务工具 `ready(val)` |
| `toModel(evidence)` / `toModelParts(evidence)` | 否 | 自定义模型可见投影（默认按当前模型 `contextTokens` 的 `10%` 动态计算有界截断上限，未传入兜底 `64 KiB`、单调用硬上限 `256 KiB`、并行批次共享 `<= 384 KiB`，超限自动转存 `p1.` 供 `read_artifact` 按需分页；`toModelParts` 可返回图文混合块且双份持久化时自动减半文本预算） |
| `idempotent` / `replay` | 否 | 默认 `idempotent: false`（`replay: 'unsafe'`）；设为 `true` 时，进程崩溃已落盘 `dispatchStarted` 但缺回执的调用在 `recover()` 时允许自动重派，否则严格收敛为 `result-unknown` 防止重复扣款/写副作用 |
| `approvalPolicy` | 否 | `'never' \| 'always' \| (args, ctx) => boolean \| { status: 'allow' \| 'deny' \| 'require_approval', summary?, reason?, metadata? }`；优先级 **`Tool > Profile.humanInteraction.approvalPolicy > 'never'`** |
| `background` | 否 | `{ foregroundTimeoutMs?: 100..60_000 (默认 15_000), maxLifetimeMs?: 1_000..7_200_000 (默认 1_800_000), allowDetach?: boolean, kind?: 'service' }`；必须满足 `foregroundTimeoutMs < maxLifetimeMs` |

### 4.3 MCP 工具源 (`defineMcpTools`)

- 可选依赖按需安装（TS 动态 `import()`；Python `solaris-agent[mcp]`；Rust `--features mcp`）。
- 通过唯一 `name_prefix` 命名空间隔离远端工具，自动标注 `owner: 'registered'`、`kind: 'mcp'`；装配或握手失败时公开错误 `details` **仅回显 `name_prefix` 与稳定分类码，绝不回显启动命令、环境变量或子进程 stderr 原文**。
- 对于需要后台异步加载、故障重连或按服务独立启停的 MCP 场景（如 Grow），推荐在宿主侧异步建连后以 `toolGroups: { 'mcp:<server>': { kind: 'mcp', tools, delivery: 'deferred', enabled: true } }` 经 `server.updateSurface(patch)` 动态注入，启动零阻塞。

---

## 5. 单一原子热更新：`server.updateSurface(patch)` 与版本化 `HostSurfaceSnapshot`

`AgentServer` **有且仅有唯一的热更新原语 `updateSurface(patch)`**（不提供碎片化的 `addTool`/`removeProvider` 多方法接口），以单次原子快照切换更新整个服务器面：

### 5.1 `SurfacePatch` 可更新字段与合并语义

| 字段 | 合并语义与约束 |
|---|---|
| `providers` | 全量替换 Provider 目录；严格校验全分支引用完整性（见下） |
| `profiles` | 全量替换 Profile 集合；严格校验所有 `Profile.tools`/`deferredTools`/`serialTools` 仅引用 `'default'` 核心组工具 |
| `defaultProfileId` | 替换默认 Profile ID（须存在于更新后的 `profiles` 中） |
| `registeredTools` | 全量替换非 `mcpSources` 的宿主核心工具（固定归属 `'default'` 组，保留装配期已连接 `mcpSources` 工具） |
| `toolGroups` | **按组键局部合并**：`{ [groupKey]: ToolGroupUpdate \| null }`；传 `ToolGroupUpdate`（`{ tools, kind?, delivery?, enabled? }`）原子 upsert 该组，传 `null` 删除整组，未提及的既有组保持不变（支持多个后台 MCP 协程并发增量注入零丢更新） |
| `skills` | 全量替换服务器级内存 `HostSurface.skills` 技能目录（零磁盘写入，立即对全部会话生效；若服务已绑定 `skillLoader`，宿主直接传入 `skills` 将被以 **`409 skill-loader-managed`** 拒绝以保证单一写入源） |
| `workspaceInstructions` | 替换工作区级共享系统指令（传 `null` 清除） |

### 5.2 锁序、防重入、引用完整性预检与统一内存 `SkillLoader`

1. **严格全局锁序**：`update_mutex → 全部已打开及正在打开会话的 commitMutex（按 sessionId 字典序升序）→ 短暂快照写锁`，彻底杜绝死锁与 TOCTOU；由任务级重入守卫（TS `AsyncLocalStorage` / Python `ContextVar` / Rust `task_local!`）拦截回调内重入 `updateSurface` 或 `skillLoader.reload()` 并直接抛出 **`409 reentrant-surface-update`**。
2. **副本全量预检（失败零副作用）**：
   - 保留名冲突 → `400 reserved-tool-name`；跨组或同组重名 → `409 tool-name-conflict`；
   - 删除被任意已打开会话全分支 `conversation:*` 或在途 `pendingSpawn` 引用的 Profile，或删除被全分支对话/排队指令引用的 `instructionPreset`/`settlePreset` → **`409 surface-in-use`**；
   - 删除被任意已打开会话全分支 `activeBinding.model` 或已排队 `PendingDirective.nextBinding.model` 引用的模型，或使 `activeBinding.model` 脱离新 `models.allowed` → **`409 model-in-use`**；
   - `Profile.knowledge.defaultSkills` / `allowedSkills` 仅校验 `SKILL_ID`/`SKILL_PATTERN` 语法，增删磁盘技能文件**永不阻断热更新**（已彻底移除 `409 skill-in-use` 与 `refreshOpenSessionSkills`）。
3. **规范等价与闭包同一性解耦**：
   - 若候选快照规范描述符（含排序后的 `skills` 完整规范元数据与 `sha256`）完全等价**且**所有可执行函数引用同一（TS `===` / Python `is` / Rust `Arc::ptr_eq`）→ 真正 no-op，返回 `{ generation, changed: false, retired: resolved }`；
   - 若规范描述符等价但执行闭包已更新（如 MCP 断线后以相同 Schema 重连新客户端）→ **仍原子安装新快照并返回 `retired` 排空 Promise**，使后续调用立即走新连接，同时返回 `changed: false`、**不递增 `generation`、不发 `tools_changed`/`skills_changed` 事件、不注入 `<tool_changes>` 噪音通知**。
4. **两档生效粒度、`skills_changed` 通知与 `retired` 排空**：
   - **Turn Start 锁定不可变内存 `HostSurfaceSnapshot`**：`providers`、`profiles`、`registeredTools`、`skills`、`workspaceInstructions` 在轮次接纳时原子锁定内存指针贯穿全轮（避免在途轮次中途突变破坏 KV Cache）；
   - **步级 `BoundaryCommit` 生效动态面**：`toolGroups` 增删启停与会话覆盖层在下一步 `BoundaryCommit` 生效；
   - **受影响会话实时通知**：在任意规范变更（`changed: true`，涵盖 `skills` 与 `profiles` 更新）导致任一未关闭对话的有效可见技能规范描述符变化时，零磁盘写入地通过 `WatchStream` 发射第 15 类事件 **`skills_changed`**（`{ conversationId, generation, addedSkills, removedSkills, updatedSkills }`）；
   - 返回值 **`retired: Promise<void>`**（Python `Awaitable[None]` / Rust `oneshot` future）在所有被替换/删除旧组工具无在途执行且无已批准待派发调用时 resolve，宿主可据此安全关闭旧 MCP 进程或连接池。
5. **统一内存 `SkillLoader`（`v0.11.0`，零第三方依赖）**：
   - 宿主既可继续使用 `discoverSkills(roots)` + `AgentServerOptions.skills` 静态注入，也可通过 **`createSkillLoader({ roots, staticSkills?, transform?, discoverOptions?, watch?, onReload? })`**（Python `SkillLoader` / `create_skill_loader`、Rust `SkillLoader::new`）建立进程内唯一内存技能目录并传给 `AgentServerOptions.skillLoader`（与 `skills` 二选一互斥，1-to-1 后置原子绑定，启动失败自动回滚解绑）；
   - 合并顺序固定为 `[...transformedDiscovered, ...staticSkills]`（按 `onDuplicate` 默认 `'first-wins'` 规范去重并剥离宿主磁盘路径）；内置零依赖防抖 `lstat` 指纹监控（覆盖目录项、`SKILL.md` 及附属资源 `(relPath, size, mtimeNs)`，半编辑损坏按 `'lenient'` 跳过、致命错误保留旧快照并通知 `onReload({ error })`），也支持关闭轮询由宿主自有 watcher 调 `await loader.reload()`（合并单飞、关闭后报 `503 loader-closed`、无锁派发 `onReload`）。

```ts
// TypeScript：使用统一内存 SkillLoader 自动监控技能目录热重载，配合后台 MCP 协程热注入
const skillLoader = createSkillLoader({
  roots: ['./skills', '~/.agents/skills'],
  transform: discovered => discovered.filter(s => s.metadata?.tier !== 'draft'),
  watch: { enabled: true, pollIntervalMs: 500, debounceMs: 150 },
});
const server = await createAgentServer({
  dataDir,
  skillLoader,
  profiles, providers, registeredTools, resolveCredential,
});

const update = await server.updateSurface({
  toolGroups: {
    'mcp:github': {
      kind: 'mcp',
      delivery: 'deferred',
      enabled: true,
      tools: githubMcpTools,
    },
  },
});
// 等待旧版本 githubMcpTools 在途调用全部排空后再安全关闭旧 MCP 传输连接：
await update.retired;
```

---

## 6. 结构化 `implementationHash`（Descriptor v6）与显式 `session.rebind()`

每个 `Session` 持久化其**基于活动分支结构契约不变量**的确定性 SHA-256 指纹 `implementationHash`（Descriptor `version: 6`）：
- **仅哈希活动分支结构面**：`seedProfileIds = { rootProfileId } ∪ { 当前活动分支可见对话的 profileKey }` 与 `boundModels = { p.models.default } ∪ { 当前活动分支对话的 activeBinding.model }`（不含未生效的排队指令模型），仅涵盖可达 Profile 的结构字段（静态核心工具结构定义［不含 `description`/`usagePrompt`］、`toolPool`、`completion` 结构、`retention`、`delegation` 结构开关［不含 `allowedProfiles`］、`toolScheduling`、`background`、`humanInteraction` 结构开关［不含软超时］、`taskBoard`）。
- **明确剔除软文本与增量项（冷开零 `409`）**：修改 `workspaceInstructions`、`profile.instructions`、`profile.instructionPresets`、`profile.knowledge`、`profile.limits`、`profile.context`、`server.skills`、`toolGroups` 或新增未使用的 `models.allowed`/`delegation.allowedProfiles`/`settlePresets` **绝不改变指纹、绝不触发 `409 implementation-incompatible`**。
- **精确引用完整性守卫与原子对账**：`compatible = (boundHash === availableHash) && referentialIntegrityOk`；在首次引入新 `profileKey`、任意变更 `activeBinding.model` 的提交（含 `M1 <-> M2` 切回与暂停出口）及 `rewind(pointId)` 同步原子对账 `BINDING_KEY`（严禁洗白离线漂移的冷冻分支）。

1. **指纹或引用漂移保护**：重启部署后若结构指纹变化或已绑定 Profile/模型/在用预设缺失，`openSession()` 仍允许全部只读查询与 `cancel` 收尾，但拒绝直接继续新轮次或未绑定恢复（报 `409 implementation-incompatible`）。
2. **`updateSurface` 协同推进与冷漂移隔离**：运行期调用 `server.updateSurface(patch)` 导致结构指纹变化时，仅对**更新前已处于 `compatible === true` 的已打开会话**同步更新其绑定记录（软变更零写入）；对**冷打开时本身已漂移的旧会话**绝不静默“洗白”，仍严格要求宿主显式 `rebind()`。
3. **显式静止重绑定**：宿主确认全会话静止（无活跃对话/未决回调）后调用 `session.rebind({ expectedCommitSeq?, expectedHash? })`，完成引用完整性核验（缺 Profile/模型/指令预设/结算预设分别报 `404`/`400`）并以 CAS 原子追加新绑定记录；**历史已冻结模型请求保留原绑定，新绑定仅作用于其后新轮次**。
