# model-catalog Specification

## Purpose
定义唯一 provider/model 目录身份、wire 映射、内置协议适配与冻结请求。

共同 Schema：`model-catalog@0.4.0`。当前增量见 [v0.5.0 多协议与多模态接入](../../changes/archive/2026-11-30-v0-5-0-multimodal-protocols-and-watch/proposal.md)。

## Requirements

### Requirement: 精确 provider/model 身份

服务 SHALL 使用 `providerId/modelId` 作为模型目录的唯一选择身份。providerId 和 modelId 均非空，providerId 不得含 `/`，第一个 `/` 后的全部原值为 modelId。查找 SHALL 精确匹配，保留大小写和后续 `/`，不得按显示名、裸模型名、默认 provider、大小写折叠或 URI 解码回退。重复 provider 或完整目录 key SHALL 在装配时拒绝。

#### Scenario: 不同 provider 有同名模型
- **WHEN** provider-a/analysis 与 provider-b/analysis 同时注册
- **THEN** 两者独立选择、路由和统计，analysis 不能作为无歧义替代名

#### Scenario: 模型名包含路径
- **WHEN** 注册 gateway/org/model-v1 并以该完整 key 选择
- **THEN** providerId 为 gateway，modelId 为 org/model-v1，不能丢弃后续斜线或改成另一个模型

#### Scenario: 大小写、别名或目录冲突
- **WHEN** 请求的完整 key 与已登记值不匹配，或部署重复注册同一完整 key
- **THEN** 明确拒绝，不选默认模型、不覆盖已有条目、不在运行时寻找近似项

### Requirement: Provider 承担唯一接入配置

provider SHALL 承担已注册接入的协议、地址、BYOK 凭证引用和模型能力配置，取代当前 endpoint 的同等配置职责。服务 MUST NOT 为本增量维护并行的 endpoint/provider 两份可变目录。协议与认证继续分离，provider 名称不决定 wire 协议或默认凭证，不接受业务正文改变接入配置。

#### Scenario: 代理 provider 使用通用协议
- **WHEN** 部署注册自命名 provider 并显式配置受支持协议与地址
- **THEN** 按该配置派发，不根据名称猜厂商、添加路径或启用认证回退

### Requirement: baseUrl 声明期基本有效性

> 来源:收缩(2026-11-03 用户裁定:内部服务配置面无攻击面,字符级取值集不作共同合同)。

服务 SHALL 在声明期拒绝非字符串、不可解析或协议非 http/https 的 baseUrl,以 `invalid-provider-url` 结构化拒绝,不把地址解析失败漏到运行期成为裸异常。字符级取值细节(空白、零宽、转义、authority 形态等)由各语言实现自行决定,不属于共同契约,也不作为跨语言验收项。

#### Scenario: 不可解析的地址在装配期被拒
- **WHEN** provider 声明的 baseUrl 无法解析为 http(s) 地址
- **THEN** 装配以 `invalid-provider-url` 拒绝,不创建数据目录、不发起网络行为

### Requirement: Chat Completions 网关配置

宿主 Provider 声明 MAY 包含 `endpoint: {url?, query?, headers?}`。`baseUrl` 与 `endpoint.url` 必须恰好出现一个。`baseUrl` 按既有规则附加 `chat/completions`，`endpoint.url` 直接作为 POST 目标，其路径不附加后缀。两种 URL 都适用上述 URL 校验，均不接受用户信息、内联 query 或片段。地址选择缺失、冲突或地址非法 SHALL 返回 `invalid-provider-url`。

`endpoint.query` 与 `endpoint.headers` 为可选字符串键值对象。query 键非空，键值按 UTF-8 编码为查询参数，不用文本拼接。header 名须为 HTTP field name，使用 ASCII 大小写无关的唯一键。header 值须为非空可打印 ASCII 且无首尾空格。`authorization`、`x-api-key`、所选 `auth.header`、`content-type`、`accept`、`host`、`content-length`、`transfer-encoding`、`connection`、`proxy-connection`、`proxy-authorization`、`keep-alive`、`te`、`trailer`、`upgrade`、`expect` 由认证、协议或 HTTP 传输拥有，不能出现在 `endpoint.headers`。非法形状、重复 header 或冲突 SHALL 在装配时返回 `invalid-endpoint`。静态 query 与 headers 只放非秘密部署数据。

`auth.header` MAY 在 `scheme: "x-api-key"` 下指定合法的自定义 header 名，复用该 Provider 的 `credentialRef`，将每次解析出的原值写入此头。它不得使用上述协议或 HTTP 传输保留的名字、`authorization`、`cookie` 或 `set-cookie`。`x-api-key` 可显式指定，效果等同省略。其他认证组合或非法名称 SHALL 返回 `invalid-auth`。组装后的凭证仅供本次发送，应用输入不能覆盖以上选项。单次发送、取消及重定向规则沿用已有协议行为。

#### Scenario: 精确 URL、查询与租户头
- **WHEN** 宿主选择 `endpoint.url`，在 `endpoint.query` 声明 `api-version`，在 `endpoint.headers` 声明普通网关头，且使用 `auth.header: "api-key"`
- **THEN** 假网关收到一个 POST，路径等于精确目标，query 解码为声明键值，鉴权只使用配置的 `api-key`，模型及采样限制仍由目录和原请求决定。

#### Scenario: 不合法或冲突的网关声明
- **WHEN** 地址声明冲突，普通 header 与认证字段仅大小写不同，或 header 值含换行
- **THEN** 装配以该字段的结构化错误拒绝，未创建会话且无网络行为。

### Requirement: 自定义网关绑定的恢复

使用精确地址、有效 query、额外静态 header 或自定义认证头的通道绑定 SHALL 固定对应 Provider 的有效地址、query、header、认证方案与凭证引用、协议类型和输出上限字段。范围包括主模型、命名配置及委派目标使用的网关。有效网关配置发生变化时，现有通道绑定按 session-service 阻止恢复派发，历史查询和既有通用取消仍可用。相同引用返回的新密钥值不属于配置变化。空对象和显式默认认证头不改变绑定。

#### Scenario: 重启后改变自定义网关
- **WHEN** 存在使用自定义网关的未完成工作，重启时改变该网关的原地址、静态 header、query 或凭证引用
- **THEN** 打开与历史读取不产生模型调用；显式恢复拒绝派发，沿现有 `implementation-incompatible` 路径处理。

#### Scenario: 同一认证引用轮换值
- **WHEN** 对应网关配置保持原样，同一 `credentialRef` 解析出新密钥值
- **THEN** 可恢复的工作沿原接入配置派发，使用新凭证值，并继续检查停止和期限。

### Requirement: 目录身份与 wire model 分离

目录项 SHALL 可声明 wireModelId，省略时使用目录 modelId。实际传输 SHALL 使用锁定 wireModelId；模型选择、配置绑定和统计 SHALL 使用选中的完整 provider/model key。响应中的模型名或别名 MUST NOT 覆盖该身份。

#### Scenario: 两个目录项发送相同 wire model
- **WHEN** a/analysis 和 b/analysis 都发送 same-wire-model，响应也返回该 wire 名
- **THEN** 调用仍分别属于 a/analysis 和 b/analysis，不建立 same-wire-model 统计组，也不合并两者配置绑定

#### Scenario: 同一 Provider 内两个目录项共用 wire 名
- **WHEN** 已选中的目录项与同一 Provider 内的另一目录项有相同 wireModelId 和不同流上限
- **THEN** 使用选中目录项的窗口和 `streamByteLimit`，声明次序不影响结果

### Requirement: 请求出生时固定模型身份
每个模型请求（覆盖主循环推理、`conversation.sideband` 旁路采样、上下文压缩及召回辅助合成）SHALL 在派发前固定所选 `provider/model` 目录键及协议配置快照。凭证引用、网关地址与流式字节上限均来自同一次目录解析，模型返回体中的 wire model 名称不反向覆盖目录身份；断线重试与恢复 MUST 沿用原请求出生时固定的模型身份（同一凭证引用允许密钥轮换），若目录项已被移除无法安全解析则以 `implementation-incompatible` 阻止盲目续行。

#### Scenario: 重试在途请求保持原冻结模型身份且支持凭证轮换
- **WHEN** 请求冻结绑定 `openai/gpt-5` 后因网络中断触发重试，期间宿主轮换了该 Provider 的 API 密钥
- **THEN** 重试请求保持原模型身份与冻结载荷，并使用轮换后的最新有效凭证完成发送

### Requirement: 内置多模型线协议支持与归一化
Provider 声明的 `type` 字段 SHALL 支持 `"chat-completions"`（缺省）、`"openai-responses"` 与 `"anthropic-messages"` 三种内置流式协议，其他值 SHALL 在装配期以 `unsupported-provider` 拒绝：
- 当使用 `baseUrl` 声明地址时，三种协议分别拼接相对路径 `chat/completions`、`responses` 与 `messages`；当使用 `endpoint.url` 时直接作为精确 POST 目标；
- `outputLimitField` 在 `"chat-completions"` 下允许 `"max_tokens" | "max_completion_tokens"`，在 `"openai-responses"` 与 `"anthropic-messages"` 下分别固定对应 `max_output_tokens` 与 `max_tokens`，显式传入不兼容字段名 SHALL 在装配期以 `invalid-output-limit-field` 拒绝；
- `"chat-completions"` 适配器在处理含多模态 `image` 块的 `role: "tool"` 回执时，MUST 在该 `role: "tool"` 字符串内容中原位降级追加结构化图片占位说明（含 `mediaType`、`bytes` 与 `artifactRef`/`sha256`），**严禁在工具回执后伪造或插入额外的 `role: "user"` 消息承载工具图片**；`"openai-responses"` 与 `"anthropic-messages"` 在目标模型支持 `"image"` 模态时直接在工具回执结构内传图；
- `"openai-responses"` 适配器 MUST 采用无状态全量输入组装（`"store": false`，禁止依赖服务端有状态 `previous_response_id`），在 `sideband` 下保留完整 `tools` 数组并设 `tool_choice: "none"`（仅当 `tools` 非空时发送 `tool_choice`，且在 `tool_choice: "none"` 下含截断终态均拒绝意外 `function_call`），在非 `"none"` 推理档位下发送 `reasoning: { effort, summary: "auto" }` 与 `include: ["reasoning.encrypted_content"]`（`effort: "none"` 仅发送 `reasoning: { effort: "none" }`），按 `output_index` 无损编解码 `summary_text` 与 `reasoning_text` 两种推理通道（同源 `reasoning_text` 通道支持无 `encrypted_content` 场景回放且仅在 `encrypted_content` 与 `reasoningId` 并存时附带 `id`，官方 `summary_text` 路径仍仅在存在 `encrypted_content` 时回放且不输出 `content` 字段），在线层将尾部 Layer 7 通知与其余 `synthetic: true` 合成工具对投影为结构化 `role: "user"` 输入项（持久化日志不变、不发出未声明合成 `function_call` 或伪造 `reasoning`），并将 `response.usage` 归一化为五维计数；
- `"anthropic-messages"` 适配器 MUST 保证出站 `messages[0].role === "user"`，在 `tools` 末尾、静态主 `system` 前缀及最新闭合历史边界中最后一个可缓存块（向前跳过 `thinking`/`redacted_thinking`）自动管理不超过 4 个 `cache_control: { "type": "ephemeral" }` 断点，并将 `input_tokens + cache_read_input_tokens + cache_creation_input_tokens` 按总量语义归一化为 `Usage.input`；
- `"anthropic-messages"` 在映射推理强度 `effort`（支持 `"minimal" | "low" | "medium" | "high" | "xhigh" | "max"`，默认预算分别为 `1024 / 2048 / 4096 / 8192 / 16384 / 32768`）至 `thinking.budget_tokens` 时，统一按 `upper = max_tokens >= 2048 ? max_tokens - 1024 : max_tokens - 1`、`clamp(desired, 1024, upper)` 钳位（`max_tokens < 1025` 时省略 `thinking`）；**若出站消息序列中最后一条真实 `user` 消息（含非 `tool_result` 块）之后的任意 `assistant` 消息未以合法签名的 `thinking` 或 `redacted_thinking` 块开头（例如存在 `synthetic: true` 合成工具对、压缩锚点或跨模型切换剥离签名后的无签名助手步），本次出站请求 MUST 自动降级省略 `thinking` 字段以避免上游 HTTP 400，待后续新真实 `user` 轮次再恢复启用**；
- 历史 `assistant` 推理块携带的不透明签名、加密状态或通道元数据（`signature`、`redactedData`、`encryptedContent`、`reasoningId`、`reasoningFormat`、`reasoningSummary`）MUST 严格绑定生成该回复时的精确 `providerId/modelId`：仅当历史消息非合成且显式记录了非空 `model` 并与当前请求的目标 `providerId/modelId` 完全一致时才在出站载荷中回传上述源绑定字段；缺失 `model` 字段、合成消息或跨模型/跨网关热切时 MUST 一律视为异源并自动剥离。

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
