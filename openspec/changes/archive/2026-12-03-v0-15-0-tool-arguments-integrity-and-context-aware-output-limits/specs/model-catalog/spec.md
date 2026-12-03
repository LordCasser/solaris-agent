## MODIFIED Requirements

### Requirement: 内置多模型线协议支持与归一化
Provider 声明的 `type` 字段 SHALL 支持 `"chat-completions"`（缺省）、`"openai-responses"` 与 `"anthropic-messages"` 三种内置流式协议，其他值 SHALL 在装配期以 `unsupported-provider` 拒绝：
- 当使用 `baseUrl` 声明地址时，三种协议分别拼接相对路径 `chat/completions`、`responses` 与 `messages`；当使用 `endpoint.url` 时直接作为精确 POST 目标；
- `outputLimitField` 在 `"chat-completions"` 下允许 `"max_tokens" | "max_completion_tokens"`，在 `"openai-responses"` 与 `"anthropic-messages"` 下分别固定对应 `max_output_tokens` 与 `max_tokens`，显式传入不兼容字段名 SHALL 在装配期以 `invalid-output-limit-field` 拒绝；
- `"chat-completions"` 适配器在处理含多模态 `image` 块的 `role: "tool"` 回执时，MUST 在该 `role: "tool"` 字符串内容中原位降级追加结构化图片占位说明（含 `mediaType`、`bytes` 与 `artifactRef`/`sha256`），**严禁在工具回执后伪造或插入额外的 `role: "user"` 消息承载工具图片**；`"openai-responses"` 与 `"anthropic-messages"` 在目标模型支持 `"image"` 模态时直接在工具回执结构内传图；
- `"openai-responses"` 适配器 MUST 采用无状态全量输入组装（`"store": false`，禁止依赖服务端有状态 `previous_response_id`），在 `sideband` 下保留完整 `tools` 数组并设 `tool_choice: "none"`（仅当 `tools` 非空时发送 `tool_choice`，且在 `tool_choice: "none"` 下含截断终态均拒绝意外 `function_call`），在非 `"none"` 推理档位下发送 `reasoning: { effort, summary: "auto" }` 与 `include: ["reasoning.encrypted_content"]`（`effort: "none"` 仅发送 `reasoning: { effort: "none" }`），按 `output_index` 无损编解码 `summary_text` 与 `reasoning_text` 两种推理通道（同源 `reasoning_text` 通道支持无 `encrypted_content` 场景回放且仅在 `encrypted_content` 与 `reasoningId` 并存时附带 `id`，官方 `summary_text` 路径仍仅在存在 `encrypted_content` 时回放且不输出 `content` 字段），在线层将尾部 Layer 7 通知与其余 `synthetic: true` 合成工具对投影为结构化 `role: "user"` 输入项（持久化日志不变、不发出未声明合成 `function_call` 或伪造 `reasoning`），并将 `response.usage` 归一化为五维计数；
- `"anthropic-messages"` 适配器 MUST 保证出站 `messages[0].role === "user"`，在 `tools` 末尾、静态主 `system` 前缀及最新闭合历史边界中最后一个可缓存块（向前跳过 `thinking`/`redacted_thinking`）自动管理不超过 4 个 `cache_control: { "type": "ephemeral" }` 断点，并将 `input_tokens + cache_read_input_tokens + cache_creation_input_tokens` 按总量语义归一化为 `Usage.input`；
- `"anthropic-messages"` 在将历史助手消息中的 `toolCalls[].arguments` 编码为 `tool_use.input`（Anthropic 协议要求必为 JSON 对象）时，三语言 MUST 统一遵守防御性非破坏解码规则，**严禁将非空非法/遗留截断 JSON 静默退化为空对象 `{}`**：仅空串或纯空白映射为 `{}`；按严格有限 RFC 8259 JSON（拒绝 `NaN`/`Infinity`/`1e999`）解析为合法 JSON 对象时原样透传；解析为合法非对象 JSON 时包装为 `{"_value": parsed}`；非空非法 JSON（含既有旧版 v6 会话盘面上已落盘的截断字符串与非有限数值）统一包装为 `{"_raw": boundedUtf8Prefix(raw, 8192)}`（在 UTF-8 码点边界安全截断并清理孤立 UTF-16 代理对）；
- `"anthropic-messages"` 在映射推理强度 `effort`（支持 `"minimal" | "low" | "medium" | "high" | "xhigh" | "max"`，默认预算分别为 `1024 / 2048 / 4096 / 8192 / 16384 / 32768`）至 `thinking.budget_tokens` 时，统一按 `upper = max_tokens >= 2048 ? max_tokens - 1024 : max_tokens - 1`、`clamp(desired, 1024, upper)` 钳位（`max_tokens < 1025` 时省略 `thinking`）；**若出站消息序列中最后一条真实 `user` 消息（含非 `tool_result` 块）之后的任意 `assistant` 消息未以合法签名的 `thinking` 或 `redacted_thinking` 块开头（例如存在 `synthetic: true` 合成工具对、压缩锚点或跨模型切换剥离签名后的无签名助手步），本次出站请求 MUST 自动降级省略 `thinking` 字段以避免上游 HTTP 400，待后续新真实 `user` 轮次再恢复启用**；
- 历史 `assistant` 推理块携带的不透明签名、加密状态或通道元数据（`signature`、`redactedData`、`encryptedContent`、`reasoningId`、`reasoningFormat`、`reasoningSummary`）MUST 严格绑定生成该回复时的精确 `providerId/modelId`：仅当历史消息非合成且显式记录了非空 `model` 并与当前请求的目标 `providerId/modelId` 完全一致时才在出站载荷中回传上述源绑定字段；缺失 `model` 字段、合成消息或跨模型/跨网关热切时 MUST 一律视为异源并自动剥离。

#### Scenario: 无状态 OpenAI Responses 多轮工具与缓存统计
- **WHEN** Provider 配置 `type: "openai-responses"` 并执行多步工具循环及 `sideband` 采样
- **THEN** 请求不携带 `previous_response_id`，`sideband` 保持锁定 `tools` 与 `tool_choice: "none"`，`response.completed` 的 `cached_tokens` 与 `reasoning_tokens` 准确计入会话 `usage`

#### Scenario: Anthropic Messages 同协议跨模型热切或含合成工具步时自动安全降级 thinking 并归一化总输入
- **WHEN** 对话先在 `anthropic/claude-opus-4-6` 产生带 `signature` 的 `thinking` 历史或经 `post_event` 注入无签名的 `synthetic: true` 助手步，随后在开启 `effort: "high"` 的 `anthropic/claude-sonnet-4-6` 上继续采样，上游返回 `input_tokens: 100, cache_read_input_tokens: 900, cache_creation_input_tokens: 50, output_tokens: 40`
- **THEN** 出站请求自动剥离异源签名并在尾部存在无签名 `assistant` 步时省略 `thinking` 字段而不触发 HTTP 400，正常附带不超过 4 个 `cache_control` 断点，且落盘确认的 `Usage` 为 `input: 1050, cacheRead: 900, cacheWrite: 50, output: 40`

#### Scenario: Anthropic Messages 回放非法或旧版截断历史工具参数时不静默退化为空对象
- **WHEN** 历史助手消息包含非对象 JSON 参数 `"[1,2]"` 或旧版遗留截断的非合法 JSON 参数 `"{\"file_path\":\"/tmp/poc/poc.c\",\"content\":\"int main"`，并在下一轮经 `anthropic-messages` 出站编码
- **THEN** 三语言统一分别编码为 `input: {"_value": [1, 2]}` 与 `input: {"_raw": "{\"file_path\":\"/tmp/poc/poc.c\",\"content\":\"int main"}`（超过 `8192` UTF-8 字节时按安全码点边界截断），绝不静默输出误导性的 `{}`
