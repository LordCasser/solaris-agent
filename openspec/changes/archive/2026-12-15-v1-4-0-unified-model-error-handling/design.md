# Design: v1.4.0 统一模型错误处理能力

## 1. Context & Problem Evidence

### 1.1 上游 SSE `provider_protocol_error` 受控复现证据

在受控 Chat Completions 服务上将 `maxAttempts` 设为 `2`，先发送有效内容增量，再发送以下完整 SSE 事件并以空行结束：

```text
data: {"error":{"type":"provider_protocol_error","message":"Provider returned an invalid or incomplete event stream."}}

```

Rust SDK `1.3.0` 的实测结果如下（验证客户端分类路径，不假定所有上游故障均必然通过重试恢复）：

| 输入 | `1.3.0` 分类 | 实际尝试次数 | `1.4.0` 默认分类 |
| --- | --- | --- | --- |
| 上述 SSE 错误帧 | `model-error` | 1 | `transport`（`source: 'sse-error-token'`） |
| 增量后直接 EOF，缺少终止事件 | `incomplete-stream` | 2 | `incomplete-stream`（不变） |
| SSE 数据含畸形 JSON | `invalid-stream` | 1 | `invalid-stream`（不变） |
| HTTP 200 非流式 JSON 返回同一错误对象 | `invalid-request` | 1 | `invalid-request`（不变） |

### 1.2 结构性缺口

仅在 SDK 内置表不断追加单个上游 token 无法根治现实部署的多样性：
- 各类企业网关、聚合路由器、区域代理会返回私有错误 token（如 `gateway_reset`、`upstream_disconnected`）或非标准超窗文案；
- 某些上游通过 HTTP `429` 返回确定性配额/欠费错误（如 `insufficient_quota`、`billing_hard_limit_reached`），默认重试 4 次只会徒增延迟与噪声；
- 某些宿主对特定模型或特定错误希望自定义退避延迟，或希望在 `hadDelta: true` 时仅对白名单错误重试、对其他错误立即失败。

因此 `1.4.0` 将两层能力合并设计为单一闭环：
1. **Layer 1（L2 `wire` 默认分类补强）**：让标准内置 SSE 协议默认正确识别 `provider_protocol_error`；
2. **Layer 2（L4/L5 `AgentServerOptions.modelErrorPolicy` 可覆盖策略）**：参照 `bindingFallback` 的纯运行态开放策略范式，向宿主暴露统一、同步、零密钥、不可绕过硬安全边界的模型错误裁决入口。

---

## 2. End-to-End Architecture & Decision Flow

```text
Upstream / Protocol.stream() / L2 attempt watchdog
        │
        ▼ (ModelError thrown/returned)
┌──────────────────────────────────────────────────────────────┐
│ Layer 1: L2 wire classification (built-in protocols only)    │
│  - Existing TOKEN_CLASSES -> embeddedStatus -> overflow      │
│  - [NEW, SSE only, right before unknown model-error]:        │
│    exact structured `provider_protocol_error` -> transport   │
│    (source: 'sse-error-token', bounded upstream)             │
│  - Else fallback `model-error`                               │
└──────────────────────────────┬───────────────────────────────┘
                               ▼
┌──────────────────────────────────────────────────────────────┐
│ Step 1: Preemption & Close Guard (STRICT, before policy)     │
│  - cancel > interrupt > turnDurationMs deadline > closed     │
│  - Non-ModelError (AttemptAborted/ServiceError) bypasses     │
└──────────────────────────────┬───────────────────────────────┘
                               ▼
┌──────────────────────────────────────────────────────────────┐
│ Step 2: Compute `defaultDecision` (pure, zero side effects)  │
│  1. turn && code=='context-overflow' && !overflowCompacted   │
│     && compactionConfigured && hasModelCallBudget            │
│     && (remainingTurnMs is None || remainingTurnMs > 0)      │
│     => { action: 'compact_and_retry' }                       │
│  2. else if isRetryableModelError(err)                       │
│     && attemptNumber < maxAttempts                           │
│     && !(hadDelta && !retryOnMidStream)                      │
│     && (non-turn || hasModelCallBudget):                     │
│       d = computeRetryDelayMs(policy, attempt, retryAfterMs) │
│       if non-turn || remainingTurnMs is None || d < rem:     │
│         => { action: 'retry', delayMs: d }                   │
│       else => { action: 'fail' }                             │
│  3. else => { action: 'fail' }                               │
└──────────────────────────────┬───────────────────────────────┘
                               ▼
┌──────────────────────────────────────────────────────────────┐
│ Step 3: Evaluate `modelErrorPolicy` (OUTSIDE commitMutex!)   │
│  - Mode 'default' => fast-path, adopt `defaultDecision`      │
│  - Custom fn(ctx) => catch throw/panic/err/awaitable/shape   │
│    * Invalid/threw => persist original attempt:k + fail with │
│      400 `invalid-model-error-policy` (recall/compaction     │
│      degrade cleanly per existing sub-call semantics)        │
│    * 'default' => adopt `defaultDecision` (exact delayMs)    │
│    * 'fail'    => effective = fail                           │
│    * 'retry'   => delay = clamped(customDelay ?? computed)   │
│    * 'compact_and_retry' => effective = compact_and_retry    │
└──────────────────────────────┬───────────────────────────────┘
                               ▼
┌──────────────────────────────────────────────────────────────┐
│ Step 4: Enforce Hard SDK Invariants (CANNOT BE BYPASSED)     │
│  - If effective == 'retry':                                  │
│      require attemptNumber < maxAttempts                     │
│      require !(hadDelta && !retryOnMidStream)                │
│      if turn: require hasModelCallBudget                     │
│      if turn && remainingMs <= 0 => 408 turn-duration-exceeded│
│      if turn && remainingMs <= delay => degrade to 'fail'    │
│      => persist failed attempt:k -> emit `attempt_retry`     │
│         (real err.code + publicDiagnostics) -> sleep(delay)  │
│         -> post-sleep preemption check -> increment calls    │
│         -> next attempt:(k+1) on SAME frozen request         │
│  - If effective == 'compact_and_retry':                      │
│      require purpose == 'turn' && !overflowCompacted         │
│      require profile.context.compaction != None              │
│      require hasModelCallBudget                              │
│      if remainingMs <= 0 => 408 turn-duration-exceeded       │
│      (any structural guard unmet => degrade to 'fail')       │
│      => persist failed attempt:k -> run BlockingCompact once │
│         -> preemption check -> if compacted, new frozen req; │
│         else surface original ModelError                     │
│  - If effective == 'fail':                                   │
│      => persist failed attempt:k (+ sideband=failed atomically│
│         on sideband path) -> surface original ModelError     │
└──────────────────────────────────────────────────────────────┘
```

### 2.1 持久落盘与锁边界设计

- **`turn` 路径（`sampling`）**：先在 `commitMutex` 内原子提交 `attempt:<ref>:<k>` 为 `failed`（保留原始 `error.code`、`publicDiagnostics(error.code, error.details)` 与部分 `usage`），若提交前对话已关闭则直接返 `cancelled` 不调用策略；释放 `commitMutex` 后再在**锁外**计算 `defaultDecision` 并调用自定义 `modelErrorPolicy`。
- **`sideband` / `probe` / `compaction` /（Py/Rust/Go `recall`）路径**：先在**锁外**完成 `defaultDecision` 与 `modelErrorPolicy` 评估；若最终决定为 `fail` 或 `invalid-model-error-policy`，仍在单一原子提交批内同时写入 `[sideband:<ref>=failed, attempt:<ref>:<k>=failed]`（其中 `attempt:<ref>:<k>` 始终记录原始上游 `ModelError` 与部分 `usage`，保持与 `1.3.0` 相同的单批原子性）；若最终决定为 `retry`，则先提交 `[attempt:<ref>:<k>=failed]`（触发步级 `usage` Watch 事件），再发射 `attempt_retry`，随后执行可 0ms 抢占的退避休眠。
- **TypeScript `recall` 路径（`execution/builtins.ts`）**：接入同一共享 L4 评估器，在 `attempt:<ref>:<k>` 落盘后、锁外调用策略，并按相同硬守卫决定重试或降级 `synthesisStatus = 'unavailable'`。
- **关键不变量**：`modelErrorPolicy` **永不在 `commitMutex` 或任何内部互斥锁内调用**，且 `attempt_retry` **严格在 `attempt:<ref>:<k>` 持久化提交之后发射**（保持 `usage(attempt=k) -> attempt_retry -> delta(attempt=k+1)` 因果序）。

---

## 3. Layer 1 Design: Built-in SSE `provider_protocol_error` Classification

### 3.1 分类位置与匹配边界

仅在共享 SSE 错误帧分类入口（`streamError` / `classify_stream_error_object` / `classifyStreamErrorObject`）的**未知 `model-error` 兜底之前**增加精确判定：
1. 若 `tokenClass` 已命中任一显式类别（含 `context-overflow`、`model-auth`、`rate-limit`、`transport` 及显式 `api_error -> model-error`），保持原结果不进入此分支；
2. 若 `embeddedStatus` 命中（`401`/`403`/`429`/`>=500`），保持原状态码分类不进入此分支；
3. 若 `isContextOverflowMessage` 命中，保持 `context-overflow` 不进入此分支；
4. 仅在即将落入未知 `model-error` 兜底时，检查已提取错误对象的结构化候选字段 `[error.code, error.error_type, typeCandidate]`（当 `isFlatEnvelope === true` 且 `error.type === 'error'` 时跳过外壳 `typeCandidate`，与 `tokenClass`/`extractUpstream` 完全一致）：
   - 仅当任一候选字段为**精确字符串** `'provider_protocol_error'` 时，返回 `transportError('sse-error-token', started, { bytes, upstream })`；
   - 严禁检查 `error.message` / `error.detail`；
   - 非 SSE HTTP 非 2xx、HTTP 200 非 SSE JSON、畸形 SSE JSON、缺少终止事件的 EOF 路径**完全不改动**。

### 3.2 上游原始错误直传（`UpstreamRawError` / `ModelError.raw`）

SDK 的边界是尽量把上游原始错误直接交给下游业务处理，不在内存中制造人为信息屏障；同时保持既有 `ModelError.details` 与持久化 `publicDiagnostics` 白名单 100% 不破坏既有 `v1.1.0` 契约与 `512 KiB` 日志单批上限：

- **正交字段 `ModelError.raw`（`UpstreamRawError`）**：
  - `httpStatus?`：收到 HTTP 响应时的真实状态码（涵盖 `4xx`、`5xx`、`2xx` 非 SSE 及已建连 `200` SSE 流中的帧错误/断流）；
  - `contentType?`：响应 `Content-Type` 头（去首尾空白，`<= 256` UTF-8 字节）；
  - `retryAfter?`：任意非 2xx（或 2xx 非 SSE）响应上的原始 `Retry-After` 头文本（`<= 256` UTF-8 字节）；
  - `requestId?`：按优先级从响应头提取的上游追踪 ID（`x-request-id` → `request-id` → `openai-request-id` → `anthropic-request-id` → `cf-ray`，`<= 256` UTF-8 字节）；
  - `body?`：原始上游错误体或异常 SSE `data:` 帧文本（按安全 UTF-8 码点边界截断至 `<= 64 KiB`［`65_536` 字节］，零 SDK 内容改写脱敏；涵盖 HTML 502/524 页、截断 JSON、FastAPI `{"detail":[...]}`、裸字符串 `{"error":"..."}`、2xx 非 SSE 自定义体、畸形 SSE 帧文本）；
  - `truncated`：`boolean`，当 `body` 超出 `64 KiB` 被截断时为 `true`；
  - `json?`：上游响应体或 SSE 帧为合法 JSON 时原样保留的完整解析值（保留厂商私有字段如 `metadata.provider_name`/`metadata.raw`/`sub_code`/`param`/`detail` 数组，绝不按 `{type, code, message}` 裁剪）；
  - `cause?`：`send-exception` 或 `stream-read-exception` 时底层网络/TLS/DNS/流读错误描述（按安全 UTF-8 码点边界截断至 `<= 4096` 字节，并脱敏 `://userinfo@` 防止代理认证凭据泄露）。
- **安全与边界不变量**：
  - HTTP `407` 维持零读体快速返回（`details` 保持空，`raw` 仅含 `{ httpStatus: 407 }`，绝不读取体或泄露代理凭据）；
  - `ModelError.raw` 仅驻留内存直传给 `modelErrorPolicy(ctx)` 与直接捕获 `ModelError` 的宿主调用方（如 `sideband`/`probe`/自定义协议），不膨胀持久化 Journal 记录（`attempt.error.details`/`turn_failed.details`/`attempt_retry.details` 继续走 `publicDiagnostics` 有界持久化）。

### 3.3 四语言对应模块

- TypeScript：[typescript/src/llm/wire.ts](../../../typescript/src/llm/wire.ts)（`streamError`、`openSseResponse`、`nonSseError`、`runSseStream`）与 [typescript/src/errors/modelError.ts](../../../typescript/src/errors/modelError.ts)
- Python：[python/src/solaris_agent/llm/wire.py](../../../python/src/solaris_agent/llm/wire.py)（`stream_error`、`open_sse_response`、`non_sse_error`、`run_sse_stream`）与 [python/src/solaris_agent/errors.py](../../../python/src/solaris_agent/errors.py)
- Rust：[rust/src/llm/wire.rs](../../../rust/src/llm/wire.rs)（`classify_stream_error_object`、`open_sse_response`、`non_sse_error`、`run_sse_stream`）与 [rust/src/errors.rs](../../../rust/src/errors.rs)
- Go：[go/internal/llm/wire/wire.go](../../../go/internal/llm/wire/wire.go)（`classifyStreamErrorObject`、`OpenSSEResponse`、`NonSSEError`、`RunSSEStream`）与 [go/internal/errors/](../../../go/internal/errors/)

---

## 4. Layer 2 Design: `AgentServerOptions.modelErrorPolicy` Contract

### 4.1 装配校验与生命周期隔离

- **位置**：`AgentServerOptions.modelErrorPolicy`（TS/Go 风格）/`model_error_policy`（Python/Rust）。
- **默认行为**：省略或 `'default'` / `Default` 时零回调分配，直接执行 `defaultDecision`。
- **同步装配期校验**：在 `createAgentServer` 触碰磁盘、获取锁、连接 MCP 或绑定 `SkillLoader` 之前校验；非法值统一拒绝为 `400 invalid-server-config`（`details: { field: "modelErrorPolicy" }`）：
  - TypeScript：仅接受 `undefined`、`'default'` 或 `typeof value === 'function'`（拒绝 `null`、其他字符串、对象、数组、数字、布尔等；注意 JS 无法 100% 静态区分返回 Promise 的普通函数，但 `value.constructor?.name === 'AsyncFunction'` 可在装配期即拒，同时运行期统一拦截一切 thenable 返回）；
  - Python：仅接受 `"default"` 或非类、非 `inspect.iscoroutinefunction` 的同步 `callable`（拒绝 `None`、其他字符串、`async def`、类对象等）；
  - Rust：强类型 `enum ModelErrorPolicy { Default, Custom(ModelErrorPolicyFn) }`，编译期非法状态不可表达；
  - Go：`*ModelErrorPolicy`（`nil` 或零值 `{}` 归一为 `Default`）；`Mode == ""` 且 `CustomFn != nil` 归一为 `Custom`；`Mode == Default` 且 `CustomFn != nil` 报 `400`；`Mode == Custom` 且 `CustomFn == nil` 报 `400`；未知 `Mode` 报 `400`（与 `ValidateBindingFallbackPolicy` 100% 同构）。
- **运行态隔离**：不写入 `session:meta` 或任何 Journal 记录，不参与 `implementationHash` v7 计算，不随 `updateSurface` 热更；跨重启更换策略后旧会话保持 `compatible: true`。

### 4.2 上下文 `ModelErrorContext`（只读、零密钥、不可变隔离）

每次失败的 `ModelError` 尝试构造全新深拷贝/只读视图（回调内部即使尝试修改字段也绝不影响 SDK 状态）。语义字段在四语言严格一致，标识符命名、只读机制与快捷访问器各自贴合语言惯例：

| 语义概念 | TS / Python 风格 | Rust / Go 字段 | 类型与语义 |
| --- | --- | --- | --- |
| 会话 ID | `sessionId` / `session_id` | `session_id` / `SessionID` | 当前会话 ID |
| 对话 ID | `conversationId` / `conversation_id` | `conversation_id` / `ConversationID` | 当前对话 ID |
| 轮次 ID | `turnId?` / `turn_id` | `turn_id: Option<String>` / `TurnID: string` | 仅 `turn` 用途非空，非轮次用途省略/`None`/`""` |
| Profile ID | `profileId` / `profile_id` | `profile_id` / `ProfileID` | 对话绑定的 Profile ID |
| 采样用途 | `purpose` | `purpose: ModelErrorPurpose` / `Purpose: ModelErrorPurpose` | 封闭 5 值：`turn \| sideband \| probe \| compaction \| recall` |
| 请求引用 | `requestRef` / `request_ref` | `request_ref` / `RequestRef` | 当前冻结请求引用 |
| 模型键 | `model` | `model` / `Model` | 冻结请求的完整目录键 `<providerId>/<modelId>` |
| Provider ID | `providerId` / `provider_id` | `provider_id` / `ProviderID` | 目录键的 `providerId` 部分 |
| 有效线协议 | `protocol` | `protocol: ModelProtocol` / `Protocol: ModelProtocol` | 封闭 3 值：`chat-completions \| openai-responses \| anthropic-messages` |
| 失败尝试号 | `attemptNumber` / `attempt_number` | `attempt_number: u32` / `AttemptNumber: int` | 刚失败的尝试序号（从 `1` 起） |
| 最大尝试数 | `maxAttempts` / `max_attempts` | `max_attempts: u32` / `MaxAttempts: int` | 当前 Profile 生效的 `modelRetry.maxAttempts` |
| 是否已发预览 | `hadDelta` / `had_delta` | `had_delta: bool` / `HadDelta: bool` | 本次失败尝试是否已发出非空流式预览（非 `turn` 恒 `false`） |
| 允许流中重试 | `retryOnMidStream` / `retry_on_mid_stream` | `retry_on_mid_stream: bool` / `RetryOnMidStream: bool` | 当前 Profile 生效的 `modelRetry.retryOnMidStream` |
| 本步已压缩 | `overflowCompacted` / `overflow_compacted` | `overflow_compacted: bool` / `OverflowCompacted: bool` | 当前逻辑步是否已执行过一次 `compact_and_retry`（非 `turn` 恒 `false`） |
| 允许压缩重试 | `compactionAvailable` / `compaction_available` | `compaction_available: bool` / `CompactionAvailable: bool` | 当前是否满足 `compact_and_retry` 结构前提（`turn && !overflowCompacted && profile.context.compaction != None`） |
| 错误快照 | `error` | `error: ModelErrorSnapshot` / `Error: ModelErrorSnapshot` | 含 `code`、`message`（原样 `ModelError` 消息）、`retryable`（内置 4 码判定）、`retryAfterMs`/`retry_after_ms`/`RetryAfterMS`、**未经 `publicDiagnostics` 裁剪的只读 `details` 副本**（完整保留自定义 `Protocol` 附加字段与线层字段）、**`raw`（`UpstreamRawError`，直传上游原始状态码/头/正文/完整 JSON/传输 `cause`）**，以及语言原生快捷访问器 |
| 默认决策 | `defaultDecision` / `default_decision` | `default_decision: DefaultModelErrorDecision` / `DefaultDecision: DefaultModelErrorDecision` | SDK 内置策略预计算结论：`retry(delayMs)` \| `compact_and_retry` \| `fail` |

> 注：绝不暴露凭据值、`credentialRef`、`endpoint.url`/headers/query、内部 `Journal`/`SessionCore` 句柄或可变状态引用。

### 4.3 封闭决策 `ModelErrorDecision` 与 `delayMs` 语义

允许的 4 种封闭决策：
1. **`default`**：采纳 `defaultDecision`。当 `defaultDecision` 为 `retry` 时直接复用 `defaultDecision.delayMs`，**不二次重掷抖动**。
2. **`retry`（可选延迟覆盖）**：请求以同一冻结请求进入 `attempt:(k+1)`：
   - 省略延迟覆盖时：若 `defaultDecision` 为 `retry` 则复用其延迟，否则按标准公式计算 `computeRetryDelayMs(retryPolicy, attemptNumber, error.retryAfterMs)`；
   - 显式提供延迟覆盖时：须为非负安全整数毫秒值（TS：`Number.isSafeInteger(v) && v >= 0`；Python：`type(v) is int and 0 <= v <= 2**53 - 1`；Rust：`u64` 或 `Duration` 转 `u64` 毫秒；Go：`*int64` 且 `*v >= 0`，支持 `WithDelay(time.Duration)` 与 `WithDelayMS(int64)`），运行期钳位为 `effectiveDelayMs = min(delayMs, retryPolicy.maxDelayMs)`；
   - 负数、浮点、`NaN`/`Infinity`、布尔、字符串或在非 `retry` 决策上附带延迟覆盖均按非法决策拒绝（`400 invalid-model-error-policy { reason: 'invalid-decision' }`）。
3. **`compact_and_retry`**：请求在当前步执行单次 `BlockingCompact` 并基于新压缩视图构造新冻结请求重试（不含任何额外参数字段）。
4. **`fail`**：立即结束尝试循环并对外呈现原始 `ModelError`（不发 `attempt_retry`，不休眠，不压缩）。

### 4.4 四语言原生惯用实现设计（贴近各自语言特性，禁止跨语言机械照译）

四语言共享完全一致的可观察行为与硬边界，但在类型系统、只读隔离、快捷访问、延迟表达与错误处理上分别采用各语言最自然的惯用法：

#### 4.4.1 TypeScript（结构化只读类型 + 可辨识联合 + 零样板闭包）
- **位置**：`typescript/src/runtime/modelErrorPolicy.ts`（经 `typescript/src/index.ts` 重导出）。
- **语言特性贴合**：
  - 使用可辨识联合（discriminated union）表达 `DefaultModelErrorDecision` 与 `ModelErrorDecision`，直接配合 `switch` / 窄化使用；
  - `ModelErrorSnapshot.details` 类型采用既有的 `Readonly<ModelErrorDetails> & Readonly<Record<string, unknown>>`（运行期**未经 `publicDiagnostics` 裁剪**而原样深度冻结 `Object.freeze`，保留自定义 `Protocol` 与线层完整字段），让宿主可直接写 `ctx.error.details?.upstream?.type` 而无需冗长的 `'upstream' in details` 类型守卫；
  - `AgentServerOptions.modelErrorPolicy?: ModelErrorPolicy` 接受 `'default' | ResolveModelErrorPolicy`，零额外包装类。
```ts
export type DefaultModelErrorDecision =
  | { readonly action: 'retry'; readonly delayMs: number }
  | { readonly action: 'compact_and_retry' }
  | { readonly action: 'fail' };

export type ModelErrorDecision =
  | { readonly action: 'default' }
  | { readonly action: 'retry'; readonly delayMs?: number }
  | { readonly action: 'compact_and_retry' }
  | { readonly action: 'fail' };

export type UpstreamRawError = {
  readonly httpStatus?: number;
  readonly contentType?: string;
  readonly retryAfter?: string;
  readonly requestId?: string;
  readonly body?: string;
  readonly truncated?: boolean;
  readonly json?: unknown;
  readonly cause?: string;
};

export type ModelErrorSnapshot = {
  readonly code: string;
  readonly message: string;
  readonly retryable: boolean;
  readonly retryAfterMs: number;
  readonly details?: Readonly<ModelErrorDetails> & Readonly<Record<string, unknown>>;
  readonly raw?: Readonly<UpstreamRawError>;
};

export type ModelErrorContext = {
  readonly sessionId: string;
  readonly conversationId: string;
  readonly turnId?: string;
  readonly profileId: string;
  readonly purpose: RequestPurpose;
  readonly requestRef: string;
  readonly model: string;
  readonly providerId: string;
  readonly protocol: ProviderType;
  readonly attemptNumber: number;
  readonly maxAttempts: number;
  readonly hadDelta: boolean;
  readonly retryOnMidStream: boolean;
  readonly overflowCompacted: boolean;
  readonly compactionAvailable: boolean;
  readonly error: ModelErrorSnapshot;
  readonly defaultDecision: DefaultModelErrorDecision;
};

export type ResolveModelErrorPolicy = (ctx: ModelErrorContext) => ModelErrorDecision;
export type ModelErrorPolicy = 'default' | ResolveModelErrorPolicy;
```

#### 4.4.2 Python（冻结 `@dataclass(frozen=True, slots=True)` + `snake_case` + `MappingProxyType` 真只读 + 类方法构造与字典兼容）
- **位置**：`python/src/solaris_agent/runtime/model_error_policy.py`（经 `python/src/solaris_agent/__init__.py` 重导出）。
- **语言特性贴合**：
  - 使用 `@dataclass(frozen=True, slots=True)` 与纯 `snake_case` 属性定义 `DefaultModelErrorDecision`、`ModelErrorSnapshot`、`ModelErrorContext`、`ModelErrorDecision`，原生支持 IDE 补全、静态类型检查与 Python 3.10+ `match`/`case` 结构模式匹配；
  - `ModelErrorSnapshot.details` 递归包装为 `types.MappingProxyType`（及列表转 `tuple`）实现运行期真只读保护，同时提供 `@property` 便捷只读属性：`upstream_type`、`upstream_code`、`upstream_message`、`status`、`transport_source`、`invalid_stream_reason`；
  - `ModelErrorDecision` 提供 Pythonic 类方法构造器：`ModelErrorDecision.default()`、`ModelErrorDecision.retry(delay_ms=None)`、`ModelErrorDecision.compact_and_retry()`、`ModelErrorDecision.fail()`；同时延续本仓 Python SDK（如 `WatchOptions` / `StorageOptions`）的轻量脚本习惯，决策返回亦兼容普通 `dict`（如 `{"action": "retry", "delay_ms": 250}`，接受 `delay_ms` XOR `delayMs`，严格白名单校验）；
  - `create_agent_server(..., model_error_policy: ModelErrorPolicy = "default")` 同时按本仓惯例兼容 `modelErrorPolicy` XOR `model_error_policy`；装配期显式拒绝 `inspect.iscoroutinefunction`，运行期显式拦截 `inspect.isawaitable` 并调用 `.close()` 防止 `RuntimeWarning`。
```python
@dataclass(frozen=True, slots=True)
class DefaultModelErrorDecision:
    action: Literal["retry", "compact_and_retry", "fail"]
    delay_ms: int | None = None

@dataclass(frozen=True, slots=True)
class ModelErrorDecision:
    action: Literal["default", "retry", "compact_and_retry", "fail"]
    delay_ms: int | None = None

    @classmethod
    def default(cls) -> "ModelErrorDecision": ...
    @classmethod
    def retry(cls, delay_ms: int | None = None) -> "ModelErrorDecision": ...
    @classmethod
    def compact_and_retry(cls) -> "ModelErrorDecision": ...
    @classmethod
    def fail(cls) -> "ModelErrorDecision": ...

@dataclass(frozen=True, slots=True)
class UpstreamRawError:
    http_status: int | None = None
    content_type: str | None = None
    retry_after: str | None = None
    request_id: str | None = None
    body: str | None = None
    truncated: bool = False
    json: Any = None  # 递归 MappingProxyType / tuple 真只读
    cause: str | None = None

@dataclass(frozen=True, slots=True)
class ModelErrorSnapshot:
    code: str
    message: str
    retryable: bool
    retry_after_ms: int
    details: Mapping[str, Any] | None = None  # 未裁剪的递归只读副本
    raw: UpstreamRawError | None = None
    # + @property: upstream_type / upstream_code / upstream_message /
    #              status / transport_source / invalid_stream_reason
```

#### 4.4.3 Rust（零开销强类型枚举 + `Copy`/`const fn`/`Duration` + 借用上下文与模式匹配 + `catch_unwind`）
- **位置**：`rust/src/runtime/model_error_policy.rs`（经 `rust/src/server.rs` 与 `rust/src/lib.rs` 重导出）。
- **语言特性贴合**：
  - 用封闭枚举在编译期消除非法状态：`ModelErrorPurpose`（`Turn | Sideband | Probe | Compaction | Recall`，带 `as_str()`）、`ModelProtocol`（`ChatCompletions | OpenaiResponses | AnthropicMessages`，带 `as_str()`）、`DefaultModelErrorDecision`（`#[derive(Clone, Copy)]`）、`ModelErrorDecision`（`#[derive(Clone, Copy, Default)]`，非法 action 与负延迟在编译期不可表达）以及 `ModelErrorPolicy`（`#[default] Default | Custom(ModelErrorPolicyFn)`）；
  - `ModelErrorDecision` 提供 `const fn` 构造器（`use_default()`、`retry()`、`retry_after_ms(u64)`、`compact_and_retry()`、`fail()`）以及原生 `std::time::Duration` 构造器 `retry_after(Duration)`；
  - 回调接收不可变借用 `&ModelErrorContext`（零上下文克隆），`ModelErrorSnapshot` 保留完整 `pub message: String`、未经 `public_diagnostics` 裁剪的 `pub details: Option<Value>` 以及正交 `pub raw: Option<UpstreamRawError>`，同时提供零分配借用访问器（`upstream_type(&self) -> Option<&str>`、`upstream_code()`、`upstream_message()`、`http_status() -> Option<u16>`、`transport_source()`、`invalid_stream_reason()`），自然支持 `match (ctx.error.code.as_str(), ctx.error.upstream_type())` 模式匹配；
  - `ModelErrorPolicyFn = Arc<dyn Fn(&ModelErrorContext) -> ModelErrorDecision + Send + Sync>`，经 `std::panic::catch_unwind(AssertUnwindSafe(...))` 隔离 panic（全部公开异步 `Future` 保持 `Send`），`AgentServerOptions` 提供 `.with_model_error_policy(...)` 构建器。
```rust
#[derive(Clone, Debug, Default, PartialEq)]
pub struct UpstreamRawError {
    pub http_status: Option<u16>,
    pub content_type: Option<String>,
    pub retry_after: Option<String>,
    pub request_id: Option<String>,
    pub body: Option<String>,
    pub truncated: bool,
    pub json: Option<Value>,
    pub cause: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ModelErrorPurpose { Turn, Sideband, Probe, Compaction, Recall }

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ModelProtocol { ChatCompletions, OpenaiResponses, AnthropicMessages }

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DefaultModelErrorDecision {
    Retry { delay_ms: u64 },
    CompactAndRetry,
    Fail,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ModelErrorDecision {
    #[default]
    Default,
    Retry { delay_ms: Option<u64> },
    CompactAndRetry,
    Fail,
}
// + const fn use_default / retry / retry_after_ms / compact_and_retry / fail + fn retry_after(Duration)
```

#### 4.4.4 Go（显式 `(Decision, error)` 返回 + 类型化字符串常量 + `time.Duration` 链式值构造 + 零值默认与 `defer recover()`）
- **位置**：`go/internal/runtime/errorpolicy/`（在根包 `package solarisagent` 的 `go/definitions.go` 与 `go/server.go` 导出别名、常量与构造器，保持核心模块零 MCP 依赖）。
- **语言特性贴合**：
  - 遵循 Go 显式错误返回惯例：`type ModelErrorPolicyFn func(ctx ModelErrorContext) (ModelErrorDecision, error)`，与既有 `BindingFallbackFn` 完全同构；返回非 `nil` `error` 或发生 `panic`（由 `defer recover()` 隔离）统一 fail-closed 为 `400 invalid-model-error-policy { reason: "callback-threw" }`；
  - 定义类型化字符串常量：`ModelErrorPolicyMode`（`Default`/`Custom`）、`ModelErrorAction`（`Default`/`Retry`/`CompactAndRetry`/`Fail`）、`ModelErrorPurpose`（`Turn`/`Sideband`/`Probe`/`Compaction`/`Recall`）与 `ModelProtocol`（`ChatCompletions`/`OpenaiResponses`/`AnthropicMessages`）；
  - 遵循 Go 零值安全与不可变值构造风格：`AgentServerOptions.ModelErrorPolicy *ModelErrorPolicy` 为 `nil` 或零值结构体时自动归一为 `Default`；决策提供值构造器与流式方法：`DefaultErrorDecision()`、`RetryErrorDecision()`、`CompactAndRetryErrorDecision()`、`FailErrorDecision()`、`.WithDelay(time.Duration)`（负值保留为负数以便运行期校验拦截为 `invalid-decision`，非负值按 `d.Milliseconds()` 转为毫秒）与 `.WithDelayMS(int64)`；
  - `ModelErrorSnapshot` 保留完整 `Message string`、未经 `PublicDiagnostics` 裁剪的深拷贝 `Details map[string]any` 以及正交 `Raw *UpstreamRawError`，同时提供 nil-safe 值方法（`UpstreamType() string`、`UpstreamCode() string`、`UpstreamMessage() string`、`HTTPStatus() (int, bool)`、`TransportSource() string`、`InvalidStreamReason() string`），免除业务方手动做多层 `map[string]any` 类型断言。
```go
type UpstreamRawError struct {
    HTTPStatus  *int
    ContentType string
    RetryAfter  string
    RequestID   string
    Body        string
    Truncated   bool
    JSON        any
    Cause       string
}

type ModelErrorPolicyFn func(ctx ModelErrorContext) (ModelErrorDecision, error)

type ModelErrorDecision struct {
    Action  ModelErrorAction
    DelayMS *int64
}
func DefaultErrorDecision() ModelErrorDecision
func RetryErrorDecision() ModelErrorDecision
func CompactAndRetryErrorDecision() ModelErrorDecision
func FailErrorDecision() ModelErrorDecision
func (d ModelErrorDecision) WithDelayMS(ms int64) ModelErrorDecision
func (d ModelErrorDecision) WithDelay(delay time.Duration) ModelErrorDecision
```

---

## 5. Hard Safety Invariants & Fail-Closed Edge-Case Matrix

| 场景 | 预期行为（四语言严格一致） |
| --- | --- |
| 回调抛异常 / Rust `panic!` / Go `panic` 或返回非 nil `error` | 锁外捕获，保留原 `attempt:<ref>:<k>` 失败记录与部分 `usage`，零重试/零压缩；`turn`/`sideband`/`probe` 失败为 `400 invalid-model-error-policy { reason: 'callback-threw' }`；`recall` 降级 `synthesisStatus = 'unavailable'`；`compaction` 结算为 `failed`（不掩盖上游 `context-overflow`） |
| 回调返回 Promise/thenable（TS）或 awaitable/coroutine（Python） | Python 主动调用 `.close()` 防止 `RuntimeWarning`；按同上规则 fail-closed 返回 `400 invalid-model-error-policy { reason: 'async-callback' }` |
| 回调返回 `null`/`undefined`/非对象/未知 `action`/多余键/负或浮点 `delayMs`/非 `retry` 带 `delayMs` | 按同上规则 fail-closed 返回 `400 invalid-model-error-policy { reason: 'invalid-decision' }` |
| 策略返回 `retry`，但 `attemptNumber >= maxAttempts`（含 `maxAttempts: 1`） | 硬上限拦截，确定性退化为 `fail`（呈现原 `ModelError`，零 `attempt_retry`，零 `attempt:(k+1)`） |
| 策略返回 `retry`，但 `hadDelta === true && !retryOnMidStream` | Profile 流中重试硬守卫拦截，确定性退化为 `fail`（保护不可撤回的流式消费端） |
| 策略返回 `retry`，但 `turn` 的 `maxTurnModelCalls` 已耗尽 | 确定性退化为 `fail`（呈现原 `ModelError`，绝不掩盖为 `turn-model-limit`） |
| 策略返回 `retry`，但 `turnDurationMs` 剩余 `<= 0` | 立即返回 `408 turn-duration-exceeded`（不写幽灵 `attempt:(k+1)`） |
| 策略返回 `retry` 且 `0 < remainingMs <= effectiveDelayMs` | 不越界睡眠，确定性退化为 `fail`（呈现原 `ModelError`）；反之若策略将 `delayMs` 调小至 `< remainingMs` 则允许在剩余窗口内重试 |
| 策略返回 `retry` 且 `delayMs > retryPolicy.maxDelayMs` | 合法钳位至 `retryPolicy.maxDelayMs`（同 `Retry-After` 上界规则） |
| 策略返回 `compact_and_retry`，但 `purpose !== 'turn'`、`overflowCompacted === true`、`profile.context.compaction === undefined` 或 `maxTurnModelCalls` 耗尽 | 确定性退化为 `fail`（呈现原 `ModelError`，零压缩调用、不报错崩溃） |
| 策略返回 `compact_and_retry` 且 `BlockingCompact` 执行失败或返回 `compacted: false` | 先按 `cancel > interrupt > turnDurationMs` 抢占结算；未抢占时呈现原 `ModelError`（绝不被压缩失败掩盖） |
| 策略返回 `retry` 后退避休眠期间发生 `cancel` / `interrupt` / `turnDurationMs` 到期 | 0ms 抢占唤醒，严格按 `cancel > interrupt > turnDurationMs` 收尾，不覆写终态 `:k`，不写幽灵 `:(k+1)`，不泄露 `modelCalls` |
| `cancel` / `interrupt` / `deadline` / 对话关闭先于或伴随失败到达 | 抢占守卫优先结算，**绝不调用 `modelErrorPolicy`** |
| 策略对非 4 码错误（如 `model-error`）返回 `retry` | `attempt:<ref>:<k>` 与 `attempt_retry` 均保留真实 `code: 'model-error'` 与 `publicDiagnostics('model-error', details)`（含 `upstream`），绝不伪造 `transport`；若最终耗尽重试，`turn_failed` 与 `turns()` 亦保留真实 `code: 'model-error'`（`turns()` 读时派生 `retryable: false`） |

---

## 6. Diagnostic Honesty & Closed Enumeration Invariants

- **四大封闭枚举严格不变**：
  - `RETRYABLE_MODEL_CODES`（4）：`transport | rate-limit | incomplete-stream | stream-idle-timeout`
  - `NonRetryableModelCodes`（11）：保持原 11 项
  - `TRANSPORT_SOURCES`（7）：保持原 7 项（`provider_protocol_error` 复用既有 `sse-error-token`）
  - `INVALID_STREAM_REASONS`（16）：保持原 16 项
- **`publicDiagnostics(code, details)` 白名单严格不变**：不放宽 `publicDiagnostics('transport', ...)` 必须携带有效 7 枚举 `transport` 对象的约束。
- **`AttemptRetryWatchEvent.code` 诚实透传**：四语言统一由 `attempt_retry.code` 承载失败尝试的真实 `ModelError.code`（`string`），并以 `publicDiagnostics(error.code, rawDetails)` 生成 `attempt_retry.details`。TypeScript 同步将 `AttemptRetryWatchEvent.code` 放宽为 `string`（详见 `proposal.md` 兼容性披露），其余字段零增删。
- **`invalid-model-error-policy` 属非模型 `ServiceError`（400）**：归入 `session-service` 核心服务错误映射；在 `turns()` 中按非模型失败规则**不写 `retryable`**，并保留受控结构化 `details: { reason }`。

---

## 7. Risks, Trade-offs & Non-Goals

- **风险 1（持续损坏上游放大消耗）**：Layer 1 将 `provider_protocol_error` 纳入默认重试后，若上游持续返回该帧，单步最多执行 `maxAttempts` 次请求。缓解：既有 `maxAttempts` / `maxTurnModelCalls` / `turnDurationMs` 硬边界保底，且宿主可用 `modelErrorPolicy` 精准按模型或错误码压制重试；受控测试同时覆盖“首次失败二次恢复”与“持续失败耗尽预算”。
- **风险 2（宿主回调编写缺陷）**：同步回调若意外写成 `async`、抛异常或拼错 `action`，静默忽略会掩盖线上配置 bug。选择显式 fail-closed `400 invalid-model-error-policy`（与 `bindingFallback` 的 `400 invalid-fallback-binding` 保持同一哲学），同时保留底层 `attempt` 的真实上游错误与用量，避免静默吞错或无限重试。
- **风险 3（为什么将 `retryOnMidStream: false` 设为硬边界而非可覆写默认）**：若某 Profile 因下游不可撤回流式输出而显式关闭 `retryOnMidStream: false`，而服务端全局 `modelErrorPolicy` 仅根据错误 token 返回 `{ action: 'retry' }` 却忘记检查 `hadDelta`，允许突破会破坏下游语义；希望按条件流中重试的宿主只需保持默认 `retryOnMidStream: true` 并在策略内根据 `ctx.hadDelta` 决定是否 `fail`，表达能力零损失且安全性更高。
- **明确非目标**：
  - 步内跨模型自动 failover（需新建不同模型身份请求与 `route_handoff`，破坏 `M-03` 冻结请求边界）；
  - 领域工具执行失败自动重试（非幂等外部副作用）；
  - 异步 `modelErrorPolicy` 回调（避免在错误路径引入无界 I/O 阻塞、二次超时与重入锁风险）。
