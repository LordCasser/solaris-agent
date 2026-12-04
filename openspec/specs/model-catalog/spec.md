# model-catalog Specification

## Purpose
定义唯一 provider/model 目录身份、wire 映射、内置协议适配与冻结请求。

共同 Schema：`model-catalog@0.10.0`。当前增量见 [v0.18.0 子对话模型/推理强度全生命周期控制、跨协议热切上下文加固、1M 长上下文压缩闭环与 updateSurface 活跃分支收窄](../../changes/archive/2026-12-04-v0-18-0-model-lifecycle-cross-protocol-and-compaction/proposal.md)。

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

单逻辑 Provider（唯一 `providerId`）MAY 在保持顶层 `auth` 与 `baseUrl` XOR `endpoint.url` 作为默认接入配置的前提下，于 `models[]` 中为任意单个模型声明可选覆写字段，以原生承载多协议网关/路由器而无需拆分合成 Provider ID：
- **允许的模型级可选覆写键（严格 camelCase，三语言严禁显式 `null`/`None`）**：`type?`、`auth?`、`baseUrl?`、`endpoint?: { url?, query?, headers? }`、`outputLimitField?`；
- **确定性幂等解析（`resolveEffectiveProvider(provider, entry)`）**：
  1. 保持逻辑 `provider.id` 不变（同逻辑 Provider 内跨协议切换仍严格按 `<providerId>/<modelId>` 判定异源并剥离源绑定推理元数据），并在返回的 `models[]` 副本中剥离各模型条目的上述 5 项接入覆写键（保留全部 8 项能力/身份键），确保 `validateProvider(eff)` 恒合法且自定义 `Protocol` 装饰器对 `req.provider` 的运行时改写委托给 `DefaultProtocol` 时绝不被静默覆盖；
  2. `type` 取 `entry.type ?? provider.type ?? 'chat-completions'`（非法报 `400 unsupported-provider`）；
  3. `outputLimitField`：显式声明 `entry.outputLimitField` 时按有效 `type` 校验（不兼容报 `400 invalid-output-limit-field`）；省略且有效 `type` 与 Provider 默认 `type` 一致时继承 `provider.outputLimitField`；省略且 `entry.type` 与 Provider 默认 `type` 不同时 MUST 重置为有效 `type` 对应的默认上限字段，SHALL NOT 跨协议继承不兼容的 `provider.outputLimitField`；
  4. `auth` 采用整对象替换（`entry.auth ?? provider.auth`，非法报 `400 invalid-auth`）；
  5. 地址与网关选项：模型级严禁同时声明 `baseUrl` 与 `endpoint.url`（`400 invalid-provider-url`）；模型级 `baseUrl` 清除继承的 `endpoint.url` 并保留继承或覆写的 `endpoint.query`/`endpoint.headers`，模型级 `endpoint.url` 清除继承的 `baseUrl`，`endpoint: {}` 合法且完全继承 Provider 地址与网关选项；`endpoint.query` 与 `endpoint.headers` 按子字段替换继承（模型显式传 `{}` 可清空继承默认值，省略则继承 Provider 默认值）；
  6. 跨层认证头冲突校验：校验模型级 `endpoint.headers` 时仅拒绝 14 个保留头、`'x-api-key'` 与同对象大小写重名，并统一在解析出每条模型的有效 `auth` 与有效 `endpoint.headers` 后执行冲突检查——若有效认证方案为 `x-api-key` 且其自定义 `auth.header` 与有效 `endpoint.headers` 中任一键 ASCII 小写重名，MUST 在装配期以 `400 invalid-endpoint` 拒绝；若模型通过覆写 `auth` 或清空 `endpoint.headers` 消除了冲突，则允许通过；
- **绑定指纹零漂移、规范 `updateSurface` 比较与全链路生效**：`model_binding_hash` 计算时 MUST 将上述 5 项覆写键从 `descriptor.entry` 中剥离，并基于 `resolveEffectiveProvider(provider, entry)` 填充顶层有效 `type`/`address`/`query`/`headers`/`outputLimitField`/`auth`（既有单协议 Provider 按位完全一致，零 `409`）；三语言 `updateSurface` 规范 Provider 描述符统一归一化顶层及模型级覆写中的 `endpoint.headers` 键名与 `auth.header` 大小写（仅大小写变动返 `changed: false`）；全五类采样入口（`turn`/`sideband`/`probe`/`compaction`/`recall`）均 MUST 按有效 `auth.credentialRef` 解析密钥，并在派发至内置 `DefaultProtocol` 或自定义 `Protocol` 装饰器前物化有效 Provider 路由配置及剥离覆写键的能力条目（同 Provider 内共享 `wireModelId` 的跨协议模型经目录项直派时无歧义）。

#### Scenario: 代理 provider 使用通用协议
- **WHEN** 部署注册自命名 provider 并显式配置受支持协议与地址
- **THEN** 按该配置派发，不根据名称猜厂商、添加路径或启用认证回退

#### Scenario: 单逻辑多协议网关内混合三种协议、认证与地址且跨对话派生与全用途均使用规范目录键
- **WHEN** 宿主注册单一逻辑 Provider `router`（默认 `chat-completions` + `bearer`），其 `models[]` 中 `router/gpt-resp` 覆写 `type: 'openai-responses'` + 独立 `credentialRef`、`router/claude-msg` 覆写 `type: 'anthropic-messages'` + `auth: { scheme: 'x-api-key', credentialRef: 'anth' }` + `endpoint: { url, headers }`、`router/chat-base` 继承默认配置；主对话运行中通过 `steer` 在 `router/gpt-resp` 与 `router/claude-msg` 间切换、通过 `conversation_spawn` 派生默认绑定 `router/claude-msg` 的子画像（支持按模型参数派生的语言同时验证 `conversation_spawn({ model: 'router/claude-msg' })`），随后执行 `sideband`/`probe`/`compaction`/`recall`
- **THEN** 全部调用均按规范键 `router/<slug>` 校验放行（零 `400 model-not-allowed`、零合成 `--<protocol>` ID），各模型按各自有效协议线格式、目标 URL、认证头与 `credentialRef` 送达上游，自定义 `Protocol` 装饰器对 `req.provider` 的运行时改写完整生效不被回滚，且同 Provider 内跨模型切换自动剥离异源推理元数据

#### Scenario: 跨协议覆写自动重置不兼容 outputLimitField 并严格校验跨层认证头冲突
- **WHEN** Provider 声明 `type: 'chat-completions', outputLimitField: 'max_completion_tokens'` 且带 `endpoint.headers: { 'x-gw-auth': 'v' }`；模型 A 仅覆写 `type: 'anthropic-messages'`（未显式写 `outputLimitField`），模型 B 覆写 `auth: { scheme: 'x-api-key', header: 'X-GW-Auth', credentialRef: 'k' }` 但未清空 `endpoint.headers`
- **THEN** 模型 A 合法装配并在出站时使用 `anthropic-messages` 默认 `max_tokens`（不泄露 `max_completion_tokens`），模型 B 在装配期因跨层认证头冲突被 `400 invalid-endpoint` 拒绝

#### Scenario: 既有单协议 Provider 的 model_binding_hash 按位不变且多协议覆盖隔离影响面
- **WHEN** 对未声明模型级覆写的单协议 Provider 计算 `model_binding_hash`，另对多协议 Provider 仅修改模型 B 的覆写配置或仅调整模型覆写头键名大小写后通过 `updateSurface` 热更新
- **THEN** 单协议 Provider 的哈希与 `0.13.0` 基线按位完全一致（既有 v6 会话零 `409`）；仅调整覆写头大小写时三语言统一返回 `changed: false`，仅修改模型 B 实质配置时 `updateSurface` 返回 `changed: true` 且已绑定模型 A 的会话保持兼容不漂移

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
每个模型请求（覆盖主循环推理、`conversation.sideband` 旁路采样、上下文压缩及召回辅助合成）SHALL 在派发前固定所选 `provider/model` 目录键及协议配置快照。凭证引用、网关地址与流式字节上限均来自同一次目录解析，模型返回体中的 wire model 名称不反向覆盖目录身份；断线重试与恢复 MUST 沿用原请求出生时固定的模型身份（每次重发前重新调用 `resolveCredential(ref)` 以支持密钥轮换），若目录项已被移除无法安全解析则以 `implementation-incompatible` 阻止盲目续行。

三内置流式协议适配器（`chat-completions`、`openai-responses`、`anthropic-messages`）及 L2 尝试驱动层在失败归类时 MUST 遵守以下结构化诊断与退避提示契约：
- **零散文 `context-overflow` 分类扩展**：除既有精确错误码（`context_length_exceeded`、`context_overflow`、`model_context_window_exceeded`）外，仅当精确分类未命中具体非溢出类别（如 `rate-limit`/`model-auth`/`transport`）且错误 `type`/`code` 为缺省或通用请求错误（`invalid_request_error`/`request_too_large`/`bad_request`/`api_error`）时，在 HTTP `400` 或 `413`、2xx 非 SSE 错误信封与 SSE 错误帧上，适配器 MUST 在内存中对已解析的 `error.message` 执行大小写不敏感 ASCII 子串匹配封闭溢出短语表：高置信短语（`"context length exceeded"`、`"maximum context length"`、`"prompt is too long"`、`"exceeds the context window"`、`"exceeds context limit"`、`"exceed context limit"`、`"context window exceeded"`、`"input is too long"`、`"request exceeds the maximum size"`、`"request size exceeds"`，以及同时含前导空格 `" tokens >"` 与 `"maximum"` 或 `"limit"`）与带排斥守卫的通用短语（`"too many tokens"`、`"token limit exceeded"`、`"request too large"`，仅当消息不含 `"per minute"`、`"tpm"`、`"rpm"`、`"daily"`、`"quota"`、`"max_tokens"`、`"max_output_tokens"`、`"max_completion_tokens"` 时匹配），命中后归类为不可重试 `context-overflow`；该匹配严格仅限内存分类，**严禁将上游错误散文写入 `ModelError.details`、日志或公开事件**；
- **HTTP `Retry-After` 解析**：当上游返回真实 HTTP `429`（`rate-limit`）、HTTP `503`（`transport`）或 HTTP `529`（`transport`；若响应体被改判为 `context-overflow` 则不附带 `retryAfterMs` 与 `details.transport`）且携带 `Retry-After` 响应头时，适配器 MUST 在读取响应体前按三语言一致规则解析首条有效值——去除 ASCII 空白后匹配非负整数秒数（大整数饱和钳位至 `300,000 ms`）或严格 RFC 7231 IMF-fixdate（`Day, DD Mon YYYY HH:MM:SS GMT`，含严格日历校验与仅 GMT，过去时间按有效值 `0` 处理），钳位至 `<= 300,000 ms` 写入 `ModelError.retryAfterMs`（Rust `Error.retry_after_ms`）；缺省或非法头按无值处理（`retryAfterMs = 0` 且不写 `details.retryAfterMs`）；
- **统一错误信封提取（仅 BYOK、不含 Gemini 数组体或 Google gRPC 词表）**：非 2xx、2xx 非 SSE（严格字节 0 `{` 且上限 64 KiB）与 SSE 流内错误帧统一支持 `{"error": {...}}`、`{"error": [{...}]}`、`{"errors": [{...}]}`（Cloudflare/聚合网关风格）及扁平 `{"type": "error", ...}`（读取 `code` / `error_type` / `type`，且绝不将外壳标记 `"type": "error"` 覆盖具体 `code`/`error_type` 或归入可重试桶）；2xx 非 SSE 非错误信封体（含非流式正常 JSON、`{"error": "str"}`、`{"code": "..."}` 及带前导空白响应体）MUST 继续以 `invalid-stream`（`{ status, code? }`）拒绝，不提供非流式回退；
- **无散文有界归因挂入 `ModelError.details`**：
  - `transport` 失败 MUST 在 `details.transport` 附带 `{ source, elapsedMs, bytes?, status? }`，其中 `source` 严格取自封闭 7 枚举（`send-exception | http-response-5xx | sse-error-token | sse-embedded-status | non-sse-error-token | non-sse-embedded-status | stream-read-exception`），`elapsedMs` 钳位至 `0..=86_400_000`，`bytes` 钳位至 `0..=67_108_864`，`status`（`500..=599`）仅允许出现在 `http-response-5xx`、`sse-embedded-status` 与 `non-sse-embedded-status`（覆盖全部 3 协议的客户端初始化/发送异常、非 2xx HTTP 5xx、流内/非 SSE 错误与无效 UTF-8 帧，严禁同一非 2xx 5xx 响应双报错误来源）；
  - `incomplete-stream` 失败（含半行截断、未见终态提前 EOF 及 L2 协议流未产出最终 `result` 时的空流回退）MUST 归类为可重试并在 `details` 附带 `{ elapsedMs, bytes? }`；
  - `stream-idle-timeout` 失败 MUST 归类为可重试并在 `details` 附带 `{ limit, elapsedMs }`；
  - `rate-limit` 失败仅在真实 HTTP `429` 响应时附带 `status: 429`（HTTP `200` 内嵌 `429` 不附带 `status`），仅在解析到合法 `Retry-After` 头（含显式 `0`）时附带 `retryAfterMs`；两者均无时省略 `details`；
  - `invalid-stream` 失败保持 `ModelError.message === "invalid-stream"` 且互斥附带无散文有界 `details`：2xx 非 SSE 失败附带 `{ status, code? }`；SSE 协议帧或 L2 结果校验失败附带 `{ reason }`，其中 `reason` 严格取自封闭 16 枚举（`malformed-json | non-object-frame | invalid-choices | invalid-delta | invalid-tool-call | conflicting-tool-identity | incomplete-tool-call | duplicate-tool-id | tool-call-limit | disallowed-tool-call | legacy-function-call | invalid-content-block | unexpected-post-terminal-output | empty-tool-stop | invalid-result-shape | missing-response-body`）；
  - **严禁将上游错误散文、响应体、URL、凭据或异常原文写入持久/公开 `details`**，且**默认 SHALL NOT 向进程裸 `stderr` 或 POSIX `fd 2` 输出诊断字节**（保护全屏 TUI 与宿主结构化日志管道）。

内置默认协议路由器 `DefaultProtocol`（TS `defaultProtocol` / `createDefaultProtocol({ proxy })`、Python `DefaultProtocol(proxy=...)`、Rust `DefaultProtocol::new()` / `DefaultProtocol::from_env_proxy()` / `DefaultProtocol::with_proxy(ProxyConfig)`）SHALL 原生支持可选代理配置且零新增第三方依赖：
- **默认直连不变**：缺省或未显式配置代理时，三语言统一保持直连（`none` / `no_proxy`），忽略进程环境变量与宿主系统代理；
- **三模式支持**：支持 `none`（默认直连）、`env`（三语言统一按每次请求解析 `http_proxy`/`HTTP_PROXY`、`https_proxy`/`HTTPS_PROXY`、`all_proxy`/`ALL_PROXY`、`no_proxy`/`NO_PROXY`——小写优先、空白视同未设、无 `://` 的 `host:port` 归一为 `http://`、无系统代理隐式回退、Python 保持 `trust_env=False` 避免隐式读取 `.netrc`；若选中的环境变量格式非法或为不受支持协议如 `socks5://` 则请求期 fail-closed 返回可重试 `transport`/`send-exception` 而严禁静默绕过）与显式 `custom`（单代理 `url` 或分协议 `http`/`https`，二者互斥，附可选 `noProxy` 绕过列表，三语言统一自研匹配器支持 `*`［含 IP 字面量］、域名后缀、精确主机/IP［含 `[::1]`］、可选 `:port` 与 IPv4/IPv6 CIDR）；
- **构造期 fail-fast 校验与凭据零泄露**：`custom` 模式仅接受合法 `http://` / `https://` 代理 URL（须有非空主机、合法 `%XX` 凭据转义、路径为空或 `/`、禁止 `?query`/`#fragment`/空白或控制字符），非法配置或非法 `noProxy` 项（越界 CIDR/端口、裸 `.`、非独立 `*` 通配）在构造期即以 `400 invalid-proxy` 拒绝（Rust 在 `Env` 与 `Custom` 模式统一使用 `.no_proxy().proxy(Proxy::custom(...))` 避免 `NoProxy::from_string`/`Matcher::from_system` 语义偏差）；经代理请求继续严禁自动跟随 3xx 重定向，HTTPS `CONNECT` 握手严禁携带上游 `Authorization`/`x-api-key` 等业务头，Basic 代理认证按 UTF-8 编码并支持仅用户名 `user@`，在 `Debug`/`repr` 脱敏且严禁进入 `Error.message`、`Error.details`、日志或 `WatchStream`；自定义代理构造的 `DefaultProtocol` 实例 MUST 继续享受精确目录项路由（避免共享 `wireModelId` 时的歧义）。

#### Scenario: 重试在途请求保持原冻结模型身份且支持凭证轮换
- **WHEN** 请求冻结绑定 `openai/gpt-5` 后因网络中断触发步内退避重试，期间宿主轮换了该 Provider 的 API 密钥
- **THEN** 重试请求保持原模型身份与冻结载荷，使用轮换后的最新有效凭证完成发送，且失败的 `attempt:1` 保留受控 `details.transport` 而不在 `stderr` 输出任何字节

#### Scenario: 上游 HTTP 400/413 或通用 invalid_request_error 携带常见上下文溢出短语时归类为 context-overflow 且零散文泄露
- **WHEN** 上游返回 HTTP `400` 携带 `{"error":{"type":"invalid_request_error","message":"prompt is too long: 1048576 tokens > 1000000 maximum (secret-token)"}}` 或 HTTP `413` 携带 `"Request too large"`
- **THEN** 三语言协议适配器均归类为不可重试 `ModelError("context-overflow")`，且持久 `attempt.error.details` 与公开错误中零散文与零 `secret-token` 泄露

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
- **共享出站线层投影（固定管线序：Layer 7 尾通知剥离 → `buildProtocolToolIdMap` → 逐消息投影/净化/同源门控/空助手跳过/合并 → 尾折回 Layer 7 通知，三协议共用）**：
  - 持久化 `journal.jsonl` 与中性 `ModelPayload.messages` 继续保留 `synthetic: true` 成对工具记录与原始历史 `tool_call_id` 不变；三内置协议在 L2 出站编码前 MUST 共用统一投影规则：先从尾部循环剥离连续成对的 Layer 7 瞬态通知（`LAYER7_NOTICE_NAMES`：`task_board_notice`、`tool_changes_notice`，严格要求非空且精确匹配的 `callId`），并在完成持久消息编码（含 Anthropic BP3 定位与 Extended Thinking 判定）后按原序折叠追加至尾部 `user` 消息；
  - 全部其余 `synthetic: true` 助手/工具对在三内置协议出站线层 MUST 统一投影为 `user` 消息内容（`compacted_context_anchor` 原样透传其锚点正文与有效多模态图片；其余含 `route_handoff` 封装为 `<runtime_event name="...">...</runtime_event>` 并保留有效多模态图片），严禁发出未声明的合成 `tool_calls`/`tool_use`/`function_call` 或伪造合成 `reasoning_content: ""`；合成调用匹配表 MUST 在消费配对合成回执时立即移除对应 `callId`，且在遇到真实非合成 `assistant` 工具调用时主动清除同名 `id`，严禁残留合成 ID 劫持后续真实 `role: "tool"` 回执；
  - **纯出站确定性 `tool_call_id` 协议合规映射（`buildProtocolToolIdMap`）**：在剥离尾部 Layer 7 通知之后、逐消息投影之前，复用相同的 `syntheticCalls` 跟踪仅扫描历史**真实非合成** `assistant.toolCalls[].id` 与非合成 `role: "tool".callId`（严禁因合成工具 ID 触发慢路径破坏 KV Cache），检查是否满足目标协议约束（`anthropic-messages`：`1..=64` 字符且全字节属于 `[A-Za-z0-9_-]`；`chat-completions`：`1..=40` 字符；`openai-responses`：`1..=64` 字符）：
    - **零开销快路径**：若全部真实工具 ID 已合规，**100% 原样透传零重命名**（保 Prefix KV Cache）；
    - **确定性慢路径**：仅对不合规 ID 在本次出站请求内按 `"tc_" + sha256_hex(id)[0..24]`（碰撞时顺序追加 `_1`/`_2` 避让所有既有与已分配真实 ID）成对替换对应的 `tool_use`/`tool_result`、`tool_calls`/`tool` 或 `function_call`/`function_call_output`，绝不改写底层 `journal.jsonl`；
  - **统一历史工具 `arguments` 线层非破坏净化（`sanitizeWireToolArguments`）**：三内置协议在回放历史助手消息的 `toolCalls[].arguments` 时 MUST 遵守完全一致的防御性非破坏规则（严禁将非空非法/遗留截断 JSON 静默退化为 `{}`）：空串或纯空白归一为 `"{}"`；按严格有限 RFC 8259 JSON（拒绝 `NaN`/`Infinity`/`1e999`）解析为合法 JSON 对象时**原样透传原字符串**（`anthropic-messages` 编码为对应 JSON 对象）；解析为合法非对象 JSON 时包装为 `{"_value": parsed}`；非空非法/截断/非有限 JSON 统一包装为 `{"_raw": boundedUtf8Prefix(sanitizeUtf8(raw), 8192)}`；
  - 三内置协议（及静态 `estimateInputTokens`）统一将有效内联多模态图片定义为 `type === "image"` 且同时具备非空 `mediaType` 与非空 `data`，空文本块 `{"type": "text", "text": ""}` 不得抑制非空消息正文的文本回退；`ModelPayload` 顶层同时透传可选 `activeModelKey` 与 `activeModelBindingHash`（直接调用适配器缺省 `activeModelKey` 时回退 `${provider.id}/${entry.id}`），使三内置协议与基于 `chat-completions` 线层消息计算的 `estimateInputTokens` 共享同一同源判定，绝不在预算估算期误剥离同源 `reasoning_content`；
- **共享增量 HTML SSE 9.2.6 分帧与宽容五维用量归一化（三协议共用）**：
  - 三协议 MUST 共用单一增量 SSE 分帧实现：在字节偏移 0 安全剥离（含跨分片）UTF-8 BOM、严格增量 UTF-8 解码（非法字节或 EOF 残缺多字节报可重试 `transport` / `stream-read-exception`）、实施总流与单帧 `1 MiB` 双上限（空事件状态下的注释行不累计耗尽帧上限）、支持全部 `\r\n`/`\n`/`\r` 行尾（含跨分片 `\r`+`\n`）、支持裸 `data` 行与空 `data:` 心跳跳过、忽略未知 SSE 字段与注释；EOF 时若无未闭合半行则冲刷待发整行事件，若存在非注释半行截断则统一报可重试 `incomplete-stream`；
  - 三协议用量归一化 MUST 共用宽容安全非负整数原语：子字段缺省或显式 `null` 视作未知（绝不触发 `invalid-usage` 或降级已有已确认字段），接受 `0..=2^53-1` 有限整数（含整值浮点 `12.0`），拒绝非法类型/负数/小数/非有限值（报 `invalid-usage`），忽略非对象 `*_details` 与未知附加字段；`chat-completions` 同时兼容 `x_groq.usage` 回退与 `prompt_cache_hit_tokens` / `cache_read_input_tokens` / `cache_write_tokens` / `cache_creation_tokens` / `cache_creation_input_tokens` 缓存别名，`anthropic-messages` 同时识别 `output_tokens_details.thinking_tokens` 为 `reasoning`；
  - 三协议均 MUST 遵守核心边界：统一强制 `toolChoice === "none"` 拒收任何工具调用（`disallowed-tool-call`，先于 `length` 截断清空）、64 工具调用上限（`tool-call-limit`，仅计工具调用不误限其他内容块）、重复工具 ID 拒收（`duplicate-tool-id`）、非空 `id`/`name` 校验（`incomplete-tool-call`）、空参数归一 `"{}"`、`stop === "tools"` 非空工具校验（`empty-tool-stop`）、幂等工具 `id`/`name` 合并（重复相同值无操作、冲突非空值报 `conflicting-tool-identity` 绝不拼接污染）及终态后防重复输出/重复 `result`（`unexpected-post-terminal-output`）；
- `"chat-completions"` 适配器在合并投影后的相邻 `role: "user"` 消息时 MUST 保持真实用户消息中的 `[text, image, text]` 交错顺序且严禁发出空数组 `content: []`，并按统一 `pushChatAssistant` 规则合并相邻无 `tool_calls` 的 `role: "assistant"` 文本消息（缺失/`null` `content` 归一为 `""`，**严格通过同源模型门控 `isSameOriginModel`：仅同源非合成助手消息才发射 `reasoning_content`，跨模型/同键换网关异源或合成助手一律剥离 `reasoning_content`，且任意既无 `toolCalls` 又无待发 `reasoning_content` 且 `content === ""` 的空助手步直接跳过不发出空 `{"role":"assistant","content":""}`**，同源非空 `content` 与非空 `reasoning_content` 按 `"\n\n"` 合并保留而不产生连续 `assistant`）；在处理真实非合成含多模态 `image` 块的 `role: "tool"` 回执时，MUST 在该 `role: "tool"` 字符串内容中原位降级追加结构化图片占位说明（含 `mediaType`、`bytes` 与 `artifactRef`/`sha256`），**严禁在真实工具回执后伪造或插入额外的 `role: "user"` 消息承载工具图片**；`"openai-responses"` 与 `"anthropic-messages"` 在目标模型支持 `"image"` 模态时直接在工具回执结构内传图；在入站 SSE 解码时 `"chat-completions"` MUST 放行合法中转兼容形态：`delta.tool_calls: null`、`delta.function_call: null`、`tool_calls[i].{id,type,function}: null`、`tool_calls[i].type: ""`、`function.{name,arguments}: null`、`tool_calls[i]` 省略 `index`（确定性槽位分配）、缺省/`null` `choices` 与非 0 `choice.index`（忽略非主候选）、`choice.message` 在 `choice.delta` 缺省/`null` 时回退、数组式多段 `delta.content`（含 `thinking`/`text` 段）、`delta.reasoning` 别名、终态后空增量/幂等 `finish_reason` 尾帧、`finish_reason: ""`（视为未终结）与 `"end_turn"|"stop_sequence"|"tool_use"|"max_tokens"` 别名映射、`"refusal"` 统一映射 `model-error`（`{ upstream: { type: "refusal" } }`）、以及见过合法 `finish_reason` 后省略 `[DONE]` 的整行 EOF 闭合（未见 `finish_reason` 提前 EOF 仍报 `incomplete-stream`，`"content_filter"` 等保持 `unsupported-finish-reason`）；
- `"openai-responses"` 适配器 MUST 采用无状态全量输入组装（`"store": false`，禁止依赖服务端有状态 `previous_response_id`），在 `sideband` 下当 `toolsMode === "inherit"`（默认）保留完整 `tools` 数组并设 `tool_choice: "none"`（仅当 `tools` 非空时发送 `tool_choice`），当 `toolsMode === "disabled"` 时省略 `tools` 与 `tool_choice`（且在 `tool_choice: "none"` 下含截断终态均拒绝意外 `function_call`），在非 `"none"` 推理档位下发送 `reasoning: { effort, summary: "auto" }` 与 `include: ["reasoning.encrypted_content"]`（`effort: "none"` 仅发送 `reasoning: { effort: "none" }`），按 `output_index` 无损编解码 `summary_text` 与 `reasoning_text` 两种推理通道（同源 `reasoning_text` 通道支持无 `encrypted_content` 场景回放且仅在 `encrypted_content` 与 `reasoningId` 并存时附带 `id`，官方 `summary_text` 路径仍仅在存在 `encrypted_content` 时回放且不输出 `content` 字段；**两条推理通道在携带 `encrypted_content` 时均 MUST 仅当存在后续 `message` 文本或 `function_call` 输出项时才发射 `reasoning` 项，严禁发出孤立无后继的 `encrypted_content` 推理项**），合并相邻 `role: "user"` 项并将 `response.usage` 归一化为五维计数（含 `cacheWrite`）；在入站 SSE 解码时 MUST 统一跳过 `data: [DONE]`、忽略 `"error": null` / `delta: null` / `item: null`、独立追踪 `itemId` 与 `callId`（终态按 `callId || itemId` 收口，避免不同 ID 字段误触发冲突）、按 `(outputIndex, contentIndex)` 与 `outputIndex` 精确去重防双发、仅在 `function_call_arguments.delta` 非空时切换增量参数缓冲、支持 `response.completed` 内 `status: "failed"` 统一失败归类与稀疏 `response.failed`、支持 `response.output_text.done` / `response.content_part.done` / `response.content_part.added` 非空文本与 `response.function_call_arguments.done` / `response.output_item.added` 初始 `arguments` 回退、支持 `response.reasoning_summary_part.added` 延迟 `"\n\n"` 段落分隔（同步计入语义字节并发射 `delta`，不留尾部悬挂换行），以及 `response.incomplete` 缺省 `incomplete_details` 时统一归一为 `stop: "length"`；
- `"anthropic-messages"` 适配器 MUST 保证出站 `messages[0].role === "user"`，在 `tools` 末尾、静态主 `system` 前缀及最新闭合历史边界中最后一个可缓存块（向前跳过 `thinking`/`redacted_thinking`）自动管理不超过 4 个 `cache_control: { "type": "ephemeral" }` 断点，并将 `input_tokens + cache_read_input_tokens + cache_creation_input_tokens` 按总量语义归一化为 `Usage.input`；相邻 `assistant` 合并时 MUST 剥离后续被合并消息中的 `thinking`/`redacted_thinking` 块并标记该合并助手为未签名，杜绝消息中段出现 `thinking` 块；在入站 SSE 解码时 MUST 统一跳过 `data: [DONE]` 与 `ping`、忽略 `"error": null`、登记并安全忽略未知 `content_block.type` 及后续对应 `content_block_delta` 与未知 `delta.type`、仅在 `input_json_delta.partial_json` 非空时切换增量参数缓冲（保留 `content_block_start.tool_use.input` 非空对象）、在 `message_stop` 按块序号升序冲刷全部未闭合内容块（含 `tool_use` 与 `thinking.signature` 并清理空文本块）、保留 `stop_reason: "model_context_window_exceeded"` 映射为 `context-overflow`、将 `stop_reason: "refusal"` 统一映射 `model-error`（`{ upstream: { type: "refusal" } }`）、缺省 `stop_reason` 按工具调用存在性默认收口，且 `stop === "length"` 统一丢弃未闭合 `toolCalls`；
- `"anthropic-messages"` 在映射推理强度 `effort`（支持 `"minimal" | "low" | "medium" | "high" | "xhigh" | "max"`，默认预算分别为 `1024 / 2048 / 4096 / 8192 / 16384 / 32768`）至 `thinking.budget_tokens` 时，统一按 `upper = max_tokens >= 2048 ? max_tokens - 1024 : max_tokens - 1`、`clamp(desired, 1024, upper)` 钳位（`max_tokens < 1025` 时省略 `thinking`）；**若出站消息序列中最后一条纯 `user` 消息（内容非空且不含任何 `tool_result` 块）之后的任意 `assistant` 消息未以合法签名的 `thinking` 或 `redacted_thinking` 块开头（例如跨模型切换剥离签名后的无签名助手步、合并剥离 `thinking` 的助手步，或历史无签名助手步；因 `synthetic: true` 压缩锚点与运行时事件已在线层投影为 `user` 消息，单纯压缩后不再误关 Extended Thinking），本次出站请求 MUST 自动降级省略 `thinking` 字段以避免上游 HTTP 400，待后续新纯 `user` 轮次再恢复启用**；
- **全三协议同源路由门控（`model` + `modelBindingHash`）**：真实非合成 `assistant` 消息落盘时 MUST 同时持久化可选 `modelBindingHash`（反映实际 `wireModelId`/协议/端点路由指纹）；全三协议对历史 `assistant` 推理块携带的不透明签名、加密状态、通道元数据或 `reasoning_content`（`signature`、`redactedData`、`encryptedContent`、`reasoningId`、`reasoningFormat`、`reasoningSummary`、`reasoning_content`）MUST 统一通过 `isSameOriginModel(msg, activeModelKey, activeModelBindingHash)` 门控：仅当历史消息非合成、具有非空 `msg.model === activeModelKey`，且当双端均具非空 `modelBindingHash` 时二者相等（任一方缺失向下兼容退化为 `msg.model === activeModelKey`）才视为同源并允许回传；缺失 `model`、合成消息、跨模型切换或同键换底层路由/网关热切时 MUST 一律视为异源并自动剥离。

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
- **WHEN** 会话完成全量压缩生成 `compacted_context_anchor`（`synthetic: true`），随后经 `post_event` 续跑并附带尾部 Layer 7 `task_board_notice`，且后续出现与旧合成调用同 `id` 的真实工具调用；另在 `openai-responses` 出现仅含 `encrypted_content` 且零文本零工具调用的推理截断步（含 `summary` 与 `content` 双分支）
- **THEN** 三协议均以 `user` 开头、无未声明合成 `tool_calls`/`tool_use`/`function_call`、无连续同角色冲突，Anthropic 在全压缩后保持 Extended Thinking 启用，后续同名真实 `role: "tool"` 回执不被历史合成表劫持，且 `openai-responses` 双分支均不发射孤立无后继的 `encrypted_content` 推理项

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
