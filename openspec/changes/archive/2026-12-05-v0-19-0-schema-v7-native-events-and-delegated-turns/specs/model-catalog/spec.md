## MODIFIED Requirements

### Requirement: 请求出生时固定模型身份
每个模型请求（覆盖主循环推理、`conversation.sideband` 旁路采样、上下文压缩及召回辅助合成）SHALL 在派发前固定所选 `provider/model` 目录键及协议配置快照。凭证引用、网关地址与流式字节上限均来自同一次目录解析，模型返回体中的 wire model 名称不反向覆盖目录身份；断线重试与恢复 MUST 沿用原请求出生时固定的模型身份（每次重发前重新调用 `resolveCredential(ref)` 以支持密钥轮换），若目录项已被移除无法安全解析则以 `implementation-incompatible` 阻止盲目续行。

三内置流式协议适配器（`chat-completions`、`openai-responses`、`anthropic-messages`）及 L2 尝试驱动层在失败归类时 MUST 遵守以下结构化诊断与退避提示契约：
- **零散文 `context-overflow` 分类收紧与全局排斥守卫**：除既有精确错误码（`context_length_exceeded`、`context_overflow`、`model_context_window_exceeded`）外，仅当精确分类未命中具体非溢出类别（如 `rate-limit`/`model-auth`/`transport`）且错误 `type`/`code` 为缺省或通用请求错误（`invalid_request_error`/`request_too_large`/`bad_request`/`api_error`）时，在 HTTP `400` 或 `413`、2xx 非 SSE 错误信封与 SSE 错误帧上，适配器 MUST 在内存中对已解析的 `error.message` 按以下三段严格顺序执行大小写不敏感 ASCII 子串匹配：
  1. **全局前置排斥守卫（`OVERFLOW_EXCLUSION_TOKENS`）**：只要消息包含任意排斥词（`"per minute"`、`"tpm"`、`"rpm"`、`"daily"`、`"quota"`、`"max_tokens"`、`"max_output_tokens"`、`"max_completion_tokens"`），**立即返回非溢出**（不再进入任何高置信或通用溢出短语匹配，杜绝限流/配额/输出上限错误误判为 `context-overflow`）；
  2. **高置信上下文溢出短语**：匹配 `"context length exceeded"`、`"maximum context length"`、`"prompt is too long"`、`"exceeds the context window"`、`"exceeds context limit"`、`"exceed context limit"`、`"context window exceeded"`、`"input is too long"`，或同时含前导空格 `" tokens >"` 与 `"maximum"` 或 `"limit"`；
  3. **带上下文证据守卫的通用与体量短语**：匹配 `"too many tokens"`、`"token limit exceeded"`、`"request too large"`，以及 `"request size exceeds"` / `"request exceeds the maximum size"`——其中 `"request size exceeds"` 与 `"request exceeds the maximum size"` **仅当消息同时包含明确 Token/上下文证据词（`"token"`、`"context"` 或 `"prompt"`）时才归类为 `context-overflow`**（纯 HTTP 载荷字节上限报错如 `"Request size exceeds 10MB body limit"` 绝不误判为 `context-overflow` 触发无效压缩）；
  命中后归类为不可重试 `context-overflow`；该匹配严格仅限内存分类，**严禁将上游错误散文写入 `ModelError.details`、日志或公开事件**；
- **HTTP `Retry-After` 解析**、**统一错误信封提取**、**无散文有界归因挂入 `ModelError.details`** 及 **`DefaultProtocol` 可选代理配置**均维持既有契约不变。

#### Scenario: 重试在途请求保持原冻结模型身份且支持凭证轮换
- **WHEN** 请求冻结绑定 `openai/gpt-5` 后因网络中断触发步内退避重试，期间宿主轮换了该 Provider 的 API 密钥
- **THEN** 重试请求保持原模型身份与冻结载荷，使用轮换后的最新有效凭证完成发送，且失败的 `attempt:1` 保留受控 `details.transport` 而不在 `stderr` 输出任何字节

#### Scenario: 上游 HTTP 400/413 或通用 invalid_request_error 携带常见上下文溢出短语时归类为 context-overflow 且零散文泄露
- **WHEN** 上游返回 HTTP `400` 携带 `{"error":{"type":"invalid_request_error","message":"prompt is too long: 1048576 tokens > 1000000 maximum (secret-token)"}}` 或 HTTP `413` 携带 `"Request too large"`；另测返回 `"input is too long for daily quota"`、`"prompt is too long: max_tokens=4096"` 以及 `"Request size exceeds 10MB body limit"`
- **THEN** 前两者归类为不可重试 `ModelError("context-overflow")` 且零散文与零 `secret-token` 泄露；后三者被前置排斥守卫或上下文证据守卫拦截，绝不误判为 `context-overflow`

#### Scenario: HTTP 429 与 503 解析 Retry-After 并产生无散文受控 details
- **WHEN** 上游返回 HTTP `429` 带 `Retry-After: 2` 与含敏感正文的错误体，另一次返回 HTTP `503` 带 `Retry-After: 3` 与敏感错误体，另一次返回不带 `Retry-After` 的 HTTP `429`
- **THEN** 三次失败分别归类为 `rate-limit`（`retryAfterMs = 2000`, `details = { status: 429, retryAfterMs: 2000 }`）、`transport`（`retryAfterMs = 3000`, `details.transport = { source: 'http-response-5xx', status: 503, elapsedMs }`）与 `rate-limit`（`retryAfterMs = 0`, `details = { status: 429 }` 且不含 `retryAfterMs`），均不泄露响应正文且默认零 `stderr` 写入

#### Scenario: HTTP 529 解析 Retry-After 并识别 Cloudflare 错误信封且拒绝非流式 2xx JSON
- **WHEN** 上游分别返回 HTTP `529`（`Retry-After: 4`）、HTTP `200` `application/json` 的 Cloudflare `{"errors":[{"code":"rate_limit_exceeded","message":"sk-LEAK"}]}` 和普通非流式 `{"choices":[{"message":{"content":"hi"}}]}`
- **THEN** HTTP `529` 归类为 `transport`（`status: 529`, `retryAfterMs = 4000`）；Cloudflare 错误信封归类为可重试 `rate-limit` 且不泄露 `sk-LEAK`；非流式普通 JSON 继续以 `invalid-stream`（`details: { status: 200 }`）拒绝而不回退为非流式成功

#### Scenario: DefaultProtocol 默认直连并按需通过显式或环境代理完成流式采样且不泄露代理凭据
- **WHEN** 宿主分别使用默认 `DefaultProtocol`（在存在 `HTTP_PROXY` 环境下）、`env` 代理模式以及带 Basic 认证与 `noProxy` 的显式 `custom` 代理模式访问模型流式端点（含代理连接失败与命中 `noProxy` 直连绕过）
- **THEN** 默认实例始终直连忽略环境代理；`env` 与 `custom` 实例将非绕过请求经代理（含 `Proxy-Authorization`）送达上游并保持不跟随 3xx、命中 `noProxy` 规则时直连绕过；非法代理配置构造期报 `400 invalid-proxy`，代理连接失败落 `transport`（`send-exception`）且任何错误、日志、`Debug`/`repr` 或 `WatchStream` 均不泄露代理凭据

### Requirement: 内置多模型线协议支持与归一化
Provider 声明的 `type` 字段 SHALL 支持 `"chat-completions"`（缺省）、`"openai-responses"` 与 `"anthropic-messages"` 三种内置流式协议，其他值 SHALL 在装配期以 `unsupported-provider` 拒绝：
- 当使用 `baseUrl` 声明地址时，三种协议分别拼接相对路径 `chat/completions`、`responses` 与 `messages`；当使用 `endpoint.url` 时直接作为精确 POST 目标；
- `outputLimitField` 在 `"chat-completions"` 下允许 `"max_tokens" | "max_completion_tokens"`，在 `"openai-responses"` 与 `"anthropic-messages"` 下分别固定对应 `max_output_tokens` 与 `max_tokens`，显式传入不兼容字段名 SHALL 在装配期以 `invalid-output-limit-field` 拒绝；
- **共享出站线层投影（固定四步管线序：Layer 7 `role: "event"` 尾通知剥离 → `buildProtocolToolIdMap` → 逐消息投影/净化/同源门控/空助手跳过/合并 → 尾折回 Layer 7 通知，三协议共用）**：
  - 持久化 `journal.jsonl` 与中性 `ModelPayload.messages` 在 Schema v7 下使用原生 **`role: "event"`** 记录（彻底废除 `synthetic: true` 假 `assistant`/`tool` 对及 `syntheticCalls` 配对防劫持状态机）；三内置协议在 L2 出站编码前 MUST 共用统一投影规则：先从尾部循环剥离连续的 Layer 7 瞬态事件（`role === "event"` 且 `event ∈ { "task_board_notice", "tool_changes_notice" }`），并在完成持久消息编码（含 Anthropic BP3 定位与 Extended Thinking 判定）后按原序折叠追加至尾部 `user` 消息；
  - 全部其余 `role: "event"` 消息在三内置协议出站线层 MUST 统一仅基于 `content` 与有效多模态 `parts` 投影为 `user` 消息内容（`event === "compacted_context_anchor"` 原样透传其锚点正文与有效多模态图片；其余含 `route_handoff`、`delegation_assigned`、`delegation_settled`、`tool_scheduling_results`、`conversation_inbox_delivery`、`conversation_consulted`、`strict_mode_nudge`、`task_board_settle_reminder`、`completion_settle_feedback` 封装为 `<runtime_event name="...">...</runtime_event>` 并保留有效多模态图片），严禁发出未声明的工具调用或伪造 `reasoning_content: ""`；
  - **纯出站确定性 `tool_call_id` 协议合规映射（`buildProtocolToolIdMap`）**：在剥离尾部 Layer 7 通知之后、逐消息投影之前，扫描全部真实 `assistant.toolCalls[].id` 与 `role: "tool".callId`，检查是否满足目标协议约束（`anthropic-messages`：`1..=64` 字符且全字节属于 `[A-Za-z0-9_-]`；`chat-completions`：`1..=40` 字符；`openai-responses`：`1..=64` 字符）：
    - **零开销快路径**：若全部真实工具 ID 已合规，**100% 原样透传零重命名**（保 Prefix KV Cache）；
    - **确定性慢路径**：仅对不合规 ID 在本次出站请求内按 `"tc_" + sha256_hex(id)[0..24]`（碰撞时顺序追加 `_1`/`_2` 避让所有既有与已分配真实 ID）成对替换对应的 `tool_use`/`tool_result`、`tool_calls`/`tool` 或 `function_call`/`function_call_output`，绝不改写底层 `journal.jsonl`；
  - **统一历史工具 `arguments` 线层非破坏净化（`sanitizeWireToolArguments`）**：三内置协议在回放历史助手消息的 `toolCalls[].arguments` 时 MUST 遵守完全一致的防御性非破坏规则（严禁将非空非法/遗留截断 JSON 静默退化为 `{}`）：空串或纯空白归一为 `"{}"`；按严格有限 RFC 8259 JSON（拒绝 `NaN`/`Infinity`/`1e999`）解析为合法 JSON 对象时**原样透传原字符串**（`anthropic-messages` 编码为对应 JSON 对象）；解析为合法非对象 JSON 时包装为 `{"_value": parsed}`；非空非法/截断/非有限 JSON 统一包装为 `{"_raw": boundedUtf8Prefix(sanitizeUtf8(raw), 8192)}`；
  - 三内置协议（及静态 `estimateInputTokens`）统一将有效内联多模态图片定义为 `type === "image"` 且同时具备非空 `mediaType` 与非空 `data`，空文本块 `{"type": "text", "text": ""}` 不得抑制非空消息正文的文本回退；`ModelPayload` 顶层同时透传可选 `activeModelKey` 与 `activeModelBindingHash`（直接调用适配器缺省 `activeModelKey` 时回退 `${provider.id}/${entry.id}`），使三内置协议与基于 `chat-completions` 线层消息计算的 `estimateInputTokens` 共享同一同源判定，绝不在预算估算期误剥离同源 `reasoning_content`；
- **共享增量 HTML SSE 9.2.6 分帧与宽容五维用量归一化（三协议共用）**：
  - 三协议 MUST 共用单一增量 SSE 分帧实现：在字节偏移 0 安全剥离（含跨分片）UTF-8 BOM、严格增量 UTF-8 解码（非法字节或 EOF 残缺多字节报可重试 `transport` / `stream-read-exception`）、实施总流与单帧 `1 MiB` 双上限（空事件状态下的注释行不累计耗尽帧上限）、支持全部 `\r\n`/`\n`/`\r` 行尾（含跨分片 `\r`+`\n`）、支持裸 `data` 行与空 `data:` 心跳跳过、忽略未知 SSE 字段与注释；EOF 时若无未闭合半行则冲刷待发整行事件，若存在非注释半行截断则统一报可重试 `incomplete-stream`；
  - 三协议用量归一化 MUST 共用宽容安全非负整数原语：子字段缺省或显式 `null` 视作未知（绝不触发 `invalid-usage` 或降级已有已确认字段），接受 `0..=2^53-1` 有限整数（含整值浮点 `12.0`），拒绝非法类型/负数/小数/非有限值（报 `invalid-usage`），忽略非对象 `*_details` 与未知附加字段；`chat-completions` 同时兼容 `x_groq.usage` 回退与 `prompt_cache_hit_tokens` / `cache_read_input_tokens` / `cache_write_tokens` / `cache_creation_tokens` / `cache_creation_input_tokens` 缓存别名，`anthropic-messages` 同时识别 `output_tokens_details.thinking_tokens` 为 `reasoning`；
  - 三协议均 MUST 遵守核心边界：统一强制 `toolChoice === "none"` 拒收任何工具调用（`disallowed-tool-call`，先于 `length` 截断清空）、64 工具调用上限（`tool-call-limit`，仅计工具调用不误限其他内容块）、重复工具 ID 拒收（`duplicate-tool-id`）、非空 `id`/`name` 校验（`incomplete-tool-call`）、空参数归一 `"{}"`、`stop === "tools"` 非空工具校验（`empty-tool-stop`）、幂等工具 `id`/`name` 合并（重复相同值无操作、冲突非空值报 `conflicting-tool-identity` 绝不拼接污染）及终态后防重复输出/重复 `result`（`unexpected-post-terminal-output`）；
- `"chat-completions"` 适配器在合并投影后的相邻 `role: "user"` 消息时 MUST 保持真实用户消息中的 `[text, image, text]` 交错顺序且严禁发出空数组 `content: []`，并按统一 `pushChatAssistant` 规则合并相邻无 `tool_calls` 的 `role: "assistant"` 文本消息（缺失/`null` `content` 归一为 `""`，**严格通过同源模型门控 `isSameOriginModel`：仅同源助手消息才发射 `reasoning_content`，跨模型/同键换网关异源一律剥离 `reasoning_content`，且任意既无 `toolCalls` 又无待发 `reasoning_content` 且 `content === ""` 的空助手步直接跳过不发出空 `{"role":"assistant","content":""}`**，同源非空 `content` 与非空 `reasoning_content` 按 `"\n\n"` 合并保留而不产生连续 `assistant`）；在处理含多模态 `image` 块的 `role: "tool"` 回执时，MUST 在该 `role: "tool"` 字符串内容中原位降级追加结构化图片占位说明（含 `mediaType`、`bytes` 与 `artifactRef`/`sha256`），**严禁在真实工具回执后伪造或插入额外的 `role: "user"` 消息承载工具图片**；`"openai-responses"` 与 `"anthropic-messages"` 在目标模型支持 `"image"` 模态时直接在工具回执结构内传图；入站 SSE 解码中转兼容形态与错误归类维持既有契约不变；
- `"openai-responses"` 适配器 MUST 采用无状态全量输入组装（`"store": false`），其余出站推理通道（含孤立 `encrypted_content` 守卫）与入站 SSE 解码维持既有契约不变；
- `"anthropic-messages"` 适配器 MUST 保证出站 `messages[0].role === "user"`，维护不超过 4 个 `cache_control` 断点，将 `input_tokens + cache_read_input_tokens + cache_creation_input_tokens` 归一化为 `Usage.input`，相邻 `assistant` 合并剥离后续 `thinking`/`redacted_thinking` 块并标记未签名，以及按既有规则映射 `effort` 至 `thinking.budget_tokens`；**若出站消息序列中最后一条纯 `user` 消息（内容非空且不含任何 `tool_result` 块；仅独立未与 `tool_result` 合并的 `role: "event"` 投影 `user` 消息——如前缀 `compacted_context_anchor` 或纯文本助手后的 `conversation_inbox_delivery`/`delegation_settled`——属于纯 `user` 边界并更新 `lastPureUserIdx`，而紧随 `role: "tool"` 合并进含 `tool_result` 消息的 `role: "event"`［含 `route_handoff`］保持含 `tool_result` 判定绝不刷新 `lastPureUserIdx`，从而在跨路由工具续行遇无签名旧路由助手时正确降级省略 `thinking` 防 HTTP 400）之后的任意 `assistant` 消息未以合法签名的 `thinking` 或 `redacted_thinking` 块开头，本次出站请求 MUST 自动降级省略 `thinking` 字段以避免上游 HTTP 400**；
- **全三协议同源路由门控（`model` + `modelBindingHash`）**：`assistant` 消息落盘时 MUST 同时持久化可选 `modelBindingHash`；全三协议对历史 `assistant` 推理块携带的不透明签名、加密状态、通道元数据或 `reasoning_content` MUST 统一通过 `isSameOriginModel(msg, activeModelKey, activeModelBindingHash)` 门控：仅当历史消息具有非空 `msg.model === activeModelKey`，且当双端均具非空 `modelBindingHash` 时二者相等（任一方缺失向下兼容退化为 `msg.model === activeModelKey`）才视为同源并允许回传；缺失 `model`、跨模型切换或同键换底层路由/网关热切时 MUST 一律视为异源并自动剥离。

#### Scenario: 无状态 OpenAI Responses 多轮工具与缓存统计
- **WHEN** Provider 配置 `type: "openai-responses"` 并执行多步工具循环及 `sideband` 采样（含默认 `toolsMode: 'inherit'` 与显式 `toolsMode: 'disabled'`）
- **THEN** 请求不携带 `previous_response_id`，`inherit` 模式保持锁定 `tools` 与 `tool_choice: "none"`、`disabled` 模式省略 `tools` 与 `tool_choice`，`response.completed` 的 `cached_tokens` 与 `reasoning_tokens` 准确计入会话 `usage`

#### Scenario: 跨协议与同键换网关热切自动剥离全三协议异源推理、跳过空助手步、重映射不合规 tool_call_id 并净化畸形参数
- **WHEN** 用例 A：在 `chat-completions` 模型 `p/m1` 产出带 `reasoning_content` 与仅推理空文本步后热切至 `p/m2`（或保持键 `p/m1` 经 `updateSurface` 更换底层 `wireModelId`/网关导致 `modelBindingHash` 变化）；用例 B：历史中含 OpenAI Responses 产出的含 `|`/`:` 且超 45 字节的 `tool_call_id` 以及截断非法 JSON `arguments`（及全合规短 ID 快路径），跨切发往 `anthropic-messages`、`chat-completions` 与 `openai-responses`
- **THEN** 用例 A 三协议均判定异源并剥离 `reasoning_content`/签名/加密推理块，`chat-completions` 跳过无文本无工具的空助手残余步；用例 B 全合规 ID 100% 原样透传零改动，不合规 ID 在各协议出站载荷中被确定性成对映射为 `tc_<sha256_24>`（不改写 `journal.jsonl`），三协议均将非法历史参数非破坏净化为 `{"_raw": ...}` 且零 HTTP 400

#### Scenario: Anthropic Messages 同协议跨模型热切或含合成工具步时自动安全降级 thinking 并归一化总输入
- **WHEN** 对话先在 `anthropic/claude-opus-4-6` 产生带 `signature` 的 `thinking` 历史（或存在位于最后一条纯 `user` 之后的无签名真实 `assistant` 工具步与合并了文本的 `tool_result` 续行消息），随后在开启 `effort: "high"` 的 `anthropic/claude-sonnet-4-6` 上继续采样，上游返回 `input_tokens: 100, cache_read_input_tokens: 900, cache_creation_input_tokens: 50, output_tokens: 40`
- **THEN** 出站请求自动剥离异源签名、不将含 `tool_result` 的混合 `user` 误判为新纯用户轮、并在尾部存在无签名 `assistant` 步时省略 `thinking` 字段而不触发 HTTP 400，正常附带不超过 4 个 `cache_control` 断点，且落盘确认的 `Usage` 为 `input: 1050, cacheRead: 900, cacheWrite: 50, output: 40`

#### Scenario: Anthropic Messages 回放非法或旧版截断历史工具参数时不静默退化为空对象
- **WHEN** 历史助手消息包含非对象 JSON 参数 `"[1,2]"` 或旧版遗留截断的非合法 JSON 参数 `"{\"file_path\":\"/tmp/poc/poc.c\",\"content\":\"int main"`，并在下一轮经三协议出站编码
- **THEN** 三语言三协议统一分别编码/净化为 `{"_value": [1, 2]}` 与 `{"_raw": "{\"file_path\":\"/tmp/poc/poc.c\",\"content\":\"int main"}`（超过 `8192` UTF-8 字节时按安全码点边界截断），绝不静默输出误导性的 `{}`

#### Scenario: 中转网关返回带 null 可选字段、重复工具身份、无 [DONE] 闭合与 BOM/裸 CR 行尾的合法 SSE 流
- **WHEN** 上游 `chat-completions` 网关返回以跨分片 UTF-8 BOM 开头、采用 `\r\r` 与 `\r\n\n` 行尾、包含 `delta.tool_calls: null`、`delta.function_call: null`、连续多帧重复相同 `tool_calls[0].{id, function.name}` 且携带 `type: null`、尾帧省略 `choices` 仅带含 `null` 子字段的 `usage`（或 `x_groq.usage`）并在 `finish_reason: "tool_calls"` 后省略 `data: [DONE]` 正常闭合
- **THEN** 三语言适配器均完整成功解码，工具调用保留单一未拼接的 `id`/`name` 与完整 `arguments`，五维 `usage` 准确归一而不误报 `invalid-stream` 或 `invalid-usage`

#### Scenario: 非法流帧产生封闭无散文 details.reason 且冲突工具身份被拒绝
- **WHEN** 上游返回 `delta: "bad"`，另一次在同一 `tool_calls[0]` 槽位先后发送不同非空 `id`（`"call_1"` 与 `"call_2"`），另一次在 `toolChoice: "none"` 下返回工具调用
- **THEN** 三次调用在三语言均以不可重试 `ModelError("invalid-stream")`（`message === "invalid-stream"`）拒绝，其 `details` 分别为 `{ reason: "invalid-delta" }`、`{ reason: "conflicting-tool-identity" }` 与 `{ reason: "disallowed-tool-call" }`，且不泄露任何上游散文

#### Scenario: OpenAI Responses 与 Anthropic Messages 兼容未知块、空增量、失败终态与未闭合块
- **WHEN** `openai-responses` 上游返回 `"error": null`、`delta: null`、`response.output_text.done` 兜底文本与 `response.completed` 内 `status: "failed"`；`anthropic-messages` 上游返回 `"error": null`、未知 `content_block.type: "server_tool_use"` 及其 `content_block_delta`、带非空 `input` 后跟空 `partial_json: ""` 的 `tool_use`、省略 `content_block_stop` 直接 `message_stop` 并尾随 `data: [DONE]`
- **THEN** 三语言行为完全一致：`openai-responses` 不因 `"error": null`/`delta: null` 崩溃、准确回退文本并识别 `status: "failed"`；`anthropic-messages` 跳过未知块与 `data: [DONE]`、完整保留 `tool_use.input` 并在 `message_stop` 冲刷未闭合块，均零跨语言漂移

#### Scenario: 全三协议压缩后接 post_event 与 Layer 7 通知续跑保持合法角色序、防合成 ID 劫持且不发孤立推理项
- **WHEN** 会话完成全量压缩生成原生 `role: "event"` `compacted_context_anchor`，随后经 `post_event` 续跑（`role: "event"` `conversation_inbox_delivery`）并附带尾部 Layer 7 `role: "event"` `task_board_notice`，且后续正常发起真实工具调用；另在 `openai-responses` 出现仅含 `encrypted_content` 且零文本零工具调用的推理截断步（含 `summary` 与 `content` 双分支）
- **THEN** 三协议均以 `user` 开头、零假工具调用、无连续同角色冲突，Anthropic 在全压缩后保持 Extended Thinking 启用，真实 `role: "tool"` 回执完全免受合成表干扰，且 `openai-responses` 双分支均不发射孤立无后继的 `encrypted_content` 推理项
