## ADDED Requirements

### Requirement: 内置多模型线协议支持与归一化
Provider 声明的 `type` 字段 SHALL 支持 `"chat-completions"`（缺省）、`"openai-responses"` 与 `"anthropic-messages"` 三种内置流式协议，其他值 SHALL 在装配期以 `unsupported-provider` 拒绝：
- 当使用 `baseUrl` 声明地址时，三种协议分别拼接相对路径 `chat/completions`、`responses` 与 `messages`；当使用 `endpoint.url` 时直接作为精确 POST 目标；
- `outputLimitField` 在 `"chat-completions"` 下允许 `"max_tokens" | "max_completion_tokens"`，在 `"openai-responses"` 与 `"anthropic-messages"` 下分别固定对应 `max_output_tokens` 与 `max_tokens`，显式传入不兼容字段名 SHALL 在装配期以 `invalid-output-limit-field` 拒绝；
- `"chat-completions"` 适配器在处理含多模态 `image` 块的 `role: "tool"` 回执时，MUST 在该 `role: "tool"` 字符串内容中原位降级追加结构化图片占位说明（含 `mediaType`、`bytes` 与 `artifactRef`/`sha256`），**严禁在工具回执后伪造或插入额外的 `role: "user"` 消息承载工具图片**；`"openai-responses"` 与 `"anthropic-messages"` 在目标模型支持 `"image"` 模态时直接在工具回执结构内传图；
- `"openai-responses"` 适配器 MUST 采用无状态全量输入组装（`"store": false`，禁止依赖服务端有状态 `previous_response_id`），在 `sideband` 下保留完整 `tools` 数组并设 `tool_choice: "none"`，并将 `response.usage` 归一化为五维计数；
- `"anthropic-messages"` 适配器 MUST 保证出站 `messages[0].role === "user"`，在 `tools` 末尾、静态主 `system` 前缀及最新闭合历史边界中最后一个可缓存块（向前跳过 `thinking`/`redacted_thinking`）自动管理不超过 4 个 `cache_control: { "type": "ephemeral" }` 断点，并将 `input_tokens + cache_read_input_tokens + cache_creation_input_tokens` 按总量语义归一化为 `Usage.input`；
- `"anthropic-messages"` 在映射推理强度 `effort`（支持 `"minimal" | "low" | "medium" | "high" | "xhigh" | "max"`，默认预算分别为 `1024 / 2048 / 4096 / 8192 / 16384 / 32768`）至 `thinking.budget_tokens` 时，统一按 `upper = max_tokens >= 2048 ? max_tokens - 1024 : max_tokens - 1`、`clamp(desired, 1024, upper)` 钳位（`max_tokens < 1025` 时省略 `thinking`）；**若出站消息序列中最后一条真实 `user` 消息（含非 `tool_result` 块）之后的任意 `assistant` 消息未以合法签名的 `thinking` 或 `redacted_thinking` 块开头（例如存在 `synthetic: true` 合成工具对、压缩锚点或跨模型切换剥离签名后的无签名助手步），本次出站请求 MUST 自动降级省略 `thinking` 字段以避免上游 HTTP 400，待后续新真实 `user` 轮次再恢复启用**；
- 历史 `assistant` 推理块携带的不透明签名或加密状态（`signature`、`redactedData`、`encryptedContent`）MUST 严格绑定生成该回复时的精确 `providerId/modelId`：仅当历史消息显式记录了非空 `model` 且与当前请求的目标 `providerId/modelId` 完全一致时才在出站载荷中回传不透明签名；缺失 `model` 字段或跨模型/跨网关热切时 MUST 一律视为异源并自动剥离不透明签名。

#### Scenario: 无状态 OpenAI Responses 多轮工具与缓存统计
- **WHEN** Provider 配置 `type: "openai-responses"` 并执行多步工具循环及 `sideband` 采样
- **THEN** 请求不携带 `previous_response_id`，`sideband` 保持锁定 `tools` 与 `tool_choice: "none"`，`response.completed` 的 `cached_tokens` 与 `reasoning_tokens` 准确计入会话 `usage`

#### Scenario: Anthropic Messages 同协议跨模型热切或含合成工具步时自动安全降级 thinking 并归一化总输入
- **WHEN** 对话先在 `anthropic/claude-opus-4-6` 产生带 `signature` 的 `thinking` 历史或经 `post_event` 注入无签名的 `synthetic: true` 助手步，随后在开启 `effort: "high"` 的 `anthropic/claude-sonnet-4-6` 上继续采样，上游返回 `input_tokens: 100, cache_read_input_tokens: 900, cache_creation_input_tokens: 50, output_tokens: 40`
- **THEN** 出站请求自动剥离异源签名并在尾部存在无签名 `assistant` 步时省略 `thinking` 字段而不触发 HTTP 400，正常附带不超过 4 个 `cache_control` 断点，且落盘确认的 `Usage` 为 `input: 1050, cacheRead: 900, cacheWrite: 50, output: 40`

### Requirement: 模型模态能力声明与跨模型切换边界
目录模型条目 `ProviderModel` SHALL 支持可选 `inputModalities`（非空不重复数组，允许元素为 `"text"` 与 `"image"`，必含 `"text"`，省略时缺省为 `["text"]`）及可选 `thinkingBudgets`（推理档位正整数 Token 预算映射）：
- 当宿主通过 `Directive` 当次提交包含 `image` 内容块的消息，而合并后的目标模型未声明 `"image"` 输入模态时，联合预检器 SHALL 立即以 `modality-not-supported`（400）拒绝提交，保持在途流与持久日志零副作用；
- 当对话历史中已存在早期提交或工具回执产生的 `image` 块，后续宿主切换至仅支持 `"text"` 的模型（或使用纯文本 `compaction.model`）且当次未提交新图片时，运行时 SHALL 允许执行并在出站协议组装阶段将历史图片无损降级为文本占位说明，保留底层持久日志与附件原样不变。

#### Scenario: 向纯文本模型直接提交图片在预检阶段被拒绝
- **WHEN** 当前绑定模型仅支持 `["text"]` 模态，宿主调用 `directive` 提交包含 `image/png` 的消息
- **THEN** 调用立即以 `modality-not-supported` 拒绝，对话消息数与日志序号保持不变

#### Scenario: 含图历史对话热切至纯文本模型时自动降级占位而不阻断推理
- **WHEN** 对话在视觉模型下保存了一张截图，随后通过 `steer` 切换至纯文本模型继续追问文字结论
- **THEN** 切换成功，发往纯文本模型的历史消息将图片替换为结构化省略说明，而持久日志中的原图引用完好保留
