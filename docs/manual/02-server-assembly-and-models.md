# 02 · 服务装配、工具体系与三协议模型目录

> 对应共同合同：[model-catalog@0.4.0](../../openspec/specs/model-catalog/spec.md) · [tool-conversations@0.6.0](../../openspec/specs/tool-conversations/spec.md) · [session-configuration@0.4.0](../../openspec/specs/session-configuration/spec.md)

本层规范 `AgentServer` 的启动装配流水线、三套内置模型线协议、多模态图片管线、本机与 MCP 工具注册，以及基于会话可达子图的实现兼容性指纹（`implementationHash`）与显式重绑定（`rebind`）。

---

## 1. `createAgentServer` 确定性启动顺序

三语言严格按以下顺序装配服务，确保任意早期错误**零触盘、零锁泄漏、零 MCP 子进程泄漏**：

```text
1. 同步校验基础参数（dataDir 非空、profiles/providers 非空、resolveCredential 等回调类型）
2. 同步校验 StorageOptions（UTF-8 字节上限、安全路径、设备名、保留名与 sidecar 碰撞）→ 失败报 400
3. 同步校验 Provider 目录、Profile 唯一性、模型引用存在性、delegation.allowedProfiles 与 defaultProfileId → 失败报 400
4. 若 lockScope === 'volume'，获取 VolumeLock → 冲突报 409 volume-already-open
5. 零写入扫描 detectStorageLayoutMismatch → 错配时先关锁再报 409 storage-layout-mismatch
6. 创建 dataDir / sessionsRoot（失败时先关锁再报 503 storage-failed）
7. 连接可选 mcpSources、构建领域工具注册表并校验所有 Profile.tools 存在 → 任一步失败关闭全部已连接 MCP 并释放锁
8. 返回 AgentServer 句柄
```

### `AgentServer` 公开操作全集

| 方法（TS / Py / Rust） | 语义与关键约束 |
|---|---|
| `createSession` / `create_session` | 原子创建 `session:meta`、根对话 `'main'` 与可选初始 `TaskBoard`；同名存在返 `409 session-already-exists` |
| `openSession` / `open_session` | 冷加载已存在会话，**绝不隐式启动恢复、模型采样或工具重跑**；不存在返 `404`；跨进程持锁返 `409 session-already-open` |
| `forkSession` / `fork_session` | 存储层原生跨会话安全点分叉（详见 [第 08 章](08-recovery-timeline-and-fork.md#3-跨会话安全点分叉-forksession)） |
| `deleteSession` / `delete_session` | 仅删除静止会话（未打开会话只读验证 `pointReady`，非静止返 `409 session-busy`）；持锁原子 `rename` 清理 |
| `listSessions` / `list_sessions` | 零写入按字典序枚举 `sessionsRoot` 内有效 `sessionId` |
| `profiles` | 返回已冻结的 `ProfileDefinition` 只读列表 |
| `close` | 单飞异步关闭：同步标记关闭 → 等待在途操作/删除排空 → 关闭全部会话与会话锁 → 关闭 MCP 连接 → 释放卷锁 |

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

### 2.2 三内置协议精确行为对照

| 协议 (`provider.type`) | 端点默认拼接 | 核心线协议机制 |
|---|---|---|
| **`chat-completions`** | `<baseUrl>/chat/completions` | 解析 `delta.content` 与 `delta.reasoning_content` 为有序 `ContentBlock`；同帧正文先于推理；所有含 `tool_calls` 的 `synthetic: true` 助手消息自动注入 `"reasoning_content": ""` 兼容强制校验网关；含图工具回执就地文本占位，绝不伪造 `role: "user"` |
| **`openai-responses`** | `<baseUrl>/responses` | **强制无状态**：固定 `"store": false`、禁用 `previous_response_id`、输出上限固定 `max_output_tokens`；支持 `encrypted_content` 推理签名透传（严格按源 `<providerId>/<modelId>` 隔离） |
| **`anthropic-messages`** | `<baseUrl>/messages` | 自动注入 `anthropic-version: 2023-06-01`；最多安放 **4 个 `cache_control: { type: "ephemeral" }` 前缀断点**；`effort` 映射为 `thinking.budget_tokens` 并自动夹取预留 `>= 1024` 非思考输出余量；若尾部助手消息无签名（如 `postEvent` 唤醒、压缩锚点、跨模型切换后）自动省略 `thinking` 避免 HTTP 400，待下一真实用户轮自动恢复；按总量语义归一化 `Usage.input` |

### 2.3 跨模型不透明推理签名隔离

每条非合成 `assistant` 消息持久化生成它的精确目录键 `model: "<providerId>/<modelId>"`。重放上下文时：
- **目标模型 + 网关绑定与历史源一致**：原样回放不透明推理签名（`signature` / `redactedData` / `encryptedContent`）。
- **热切模型或切换网关**：自动剥离异源签名，保证跨厂商/跨模型平滑续跑不触发上游 400 验签报错。

### 2.4 双独立输出上限与可重试分类

- **语义输出上限**：`clamp(min(maxOutputTokens, contextTokens) × 4, 1 MiB, 8 MiB)`，按解码后的正文 + 推理 + 工具参数 UTF-8 字节累计，超限报不可重试 `ModelError('model-output-too-large')`。
- **传输流上限**：`min(max(4 MiB, 语义上限 × 8), 64 MiB)`（或由 `streamByteLimit` 覆写），单 SSE 帧独立受 `1 MiB` 保护，超限报不可重试 `ModelError('model-stream-too-large')`。
- **`DefaultProtocol` 装饰器**：三语言均从包根导出 `defaultProtocol` / `DefaultProtocol`，宿主可用薄层装饰器包装自定义审计、指标或网关参数覆写，无需重写协议编解码：

```ts
// TypeScript：使用 defaultProtocol 包装自定义协议观察/改写
import { defaultProtocol, type ProviderProtocol } from 'solaris-agent';

const auditedProtocol: ProviderProtocol = {
  async *stream(request, signal) {
    const start = Date.now();
    for await (const event of defaultProtocol.stream(request, signal)) {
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

适用于宿主 `Directive` `message` 块（`InputContentPart[]`）与领域工具 `toModelParts()` 返回值：

1. **规范形态**：`{ type: 'image', mediaType, data }`（纯 Base64，**严禁传外链 URL**）。
2. **严格魔数与尺寸校验**：仅允许 `image/png`、`image/jpeg`、`image/webp`、`image/gif` 四种魔数且须含非零宽高头，单张原始二进制上限 **`20 MiB`**，违规同步报 `400 invalid-image`。
3. **存储分层**：`<= 8,192` 字节内联保存；**`> 8,192` 字节**在提交锁外原子落盘为 `artifacts/<sha256>.bin`（`'flat'` 下为 `<sid>.artifacts/<sha256>.bin`），日志仅持久化 `{ type: 'image', mediaType, bytes, width, height, artifactRef }`。
4. **模态能力门控与无损降级**：
   - 当次向未声明 `'image'` 模态的模型提交图片 → 预检立即拒绝 **`400 modality-not-supported`**。
   - 历史已含图片的对话中途热切至纯文本模型 → 自动无损降级为 `[Image omitted: <mediaType> <bytes>B ...]` 文本占位符，不中断对话。

---

## 4. 工具体系：`defineTool`、`defineMcpTools` 与保留工具名

### 4.1 19 个内置保留工具名（禁止宿主注册重名）

以下名称由内核按 `Profile` 能力开关自动装配或用于合成历史，宿主传入 `defineTool` 或 MCP 前缀撞名即报 `400 reserved-tool-name`：

| 分类 | 保留工具名 |
|---|---|
| 交付与黑板 | `submit_turn_output`、`task_board` |
| 附件与按需召回 | `read_artifact`、`recall_context`、`search_tools`、`search_skills`、`load_skill` |
| 跨对话协作（5 正交） | `conversation_spawn`、`conversation_observe`、`conversation_ask`、`conversation_send`、`conversation_cancel` |
| 调度与人机交互 | `background_task`、`ask_user` |
| 合成记录保留符 | `task_board_notice`、`conversation_consulted`、`conversation_inbox_delivery`、`completion_gate_reminder`、`completion_settle_feedback` |

### 4.2 `defineTool` 完整字段与执行契约

| 字段 | 必填 | 说明与边界 |
|---|---|---|
| `name` | 是 | 匹配 `^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`，不得与保留名冲突 |
| `description` | 是 | 非空字符串，发送给模型的工具说明 |
| `parameters` | 是 | `type: 'object'` 的 JSON Schema |
| `usagePrompt` | 否 | 工具激活时自动注入 Layer 4b 系统提示词的专项操作手册（延迟工具仅在被 `search_tools` 准入后注入） |
| `parse(raw)` | 否 | 参数结构化与归一化回调；准备后序列化值上限 `1 MiB`（超限报 `tool-arguments-too-large` 且零外部执行）；大于 `64 KiB` 自动卸载为附件引用，冷恢复不重调 `parse` |
| `execute(args, ctx)` | 是 | 业务执行逻辑（同步或异步）；`ctx` 携带 `sessionId`、`conversationId`、`parentConversationId`、`depth`、`profileKey`、`turnId`、`callId`、`callRef`、`signal`、只读 `conversationMetadata`、`heartbeat()`、`reportProgress(summary)`（512 字符截断实时推送至 `WatchStream` `tool_progress`，零日志落盘）、`expiresAt` 与服务工具 `ready(val)` |
| `toModel(evidence)` / `toModelParts(evidence)` | 否 | 自定义模型可见投影（文本上限 8 KiB 有界截断；`toModelParts` 可返回图文混合块） |
| `idempotent` / `replay` | 否 | 默认 `idempotent: false`（`replay: 'unsafe'`）；设为 `true` 时，进程崩溃已落盘 `dispatchStarted` 但缺回执的调用在 `recover()` 时允许自动重派，否则严格收敛为 `result-unknown` 防止重复扣款/写副作用 |
| `approvalPolicy` | 否 | `'never' \| 'always' \| (args, ctx) => boolean \| { status: 'allow' \| 'deny' \| 'require_approval', summary?, reason?, metadata? }`；优先级 **`Tool > Profile.humanInteraction.approvalPolicy > 'never'`** |
| `background` | 否 | `{ foregroundTimeoutMs?: 100..60_000 (默认 15_000), maxLifetimeMs?: 1_000..7_200_000 (默认 1_800_000), allowDetach?: boolean, kind?: 'service' }`；必须满足 `foregroundTimeoutMs < maxLifetimeMs` |

### 4.3 MCP 工具源 (`defineMcpTools`)

- 可选依赖按需安装（TS 动态 `import()`；Python `solaris-agent[mcp]`；Rust `--features mcp`）。
- 通过唯一 `name_prefix` 命名空间隔离远端工具，装配或握手失败时公开错误 `details` **仅回显 `name_prefix` 与稳定分类码，绝不回显启动命令、环境变量或子进程 stderr 原文**。

---

## 5. `implementationHash` 与显式 `session.rebind()`

每个 `Session` 持久化其**按根 Profile 及委派可达子图裁剪**的确定性 SHA-256 指纹 `implementationHash`（覆盖可达 `Profile` 声明、引用 Provider/Model 绑定、工具参数 Schema / `usagePrompt` / `idempotent` / `approvalPolicy` / `background`、`workspaceInstructions`；**新增无关全局 Profile 不引起漂移**）：

1. **指纹漂移保护**：重启部署后若指纹变化，`openSession()` 仍允许全部只读查询与 `cancel` 收尾，但拒绝直接继续新轮次或未绑定恢复（报 `409 implementation-incompatible`）。
2. **显式静止重绑定**：宿主确认全会话静止（无活跃对话/未决回调）后调用 `session.rebind({ expectedCommitSeq?, expectedHash? })`，以 CAS 原子追加新绑定记录；**历史已冻结模型请求保留原绑定，新绑定仅作用于其后新轮次**。
