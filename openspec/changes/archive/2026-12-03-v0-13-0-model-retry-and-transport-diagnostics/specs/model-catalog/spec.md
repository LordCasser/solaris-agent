# model-catalog Delta Specification

共同 Schema：`model-catalog@0.5.0`（原 `0.4.0`）。

## MODIFIED Requirements

### Requirement: 请求出生时固定模型身份
每个模型请求（覆盖主循环推理、`conversation.sideband` 旁路采样、上下文压缩及召回辅助合成）SHALL 在派发前固定所选 `provider/model` 目录键及协议配置快照。凭证引用、网关地址与流式字节上限均来自同一次目录解析，模型返回体中的 wire model 名称不反向覆盖目录身份；断线重试与恢复 MUST 沿用原请求出生时固定的模型身份（每次重发前重新调用 `resolveCredential(ref)` 以支持密钥轮换），若目录项已被移除无法安全解析则以 `implementation-incompatible` 阻止盲目续行。

三内置流式协议适配器（`chat-completions`、`openai-responses`、`anthropic-messages`）及 L2 尝试驱动层在失败归类时 MUST 遵守以下结构化诊断与退避提示契约：
- **HTTP `Retry-After` 解析**：当上游返回真实 HTTP `429`（`rate-limit`）或 HTTP `503`（`transport`；若响应体被改判为 `context-overflow` 则不附带 `retryAfterMs` 与 `details.transport`）且携带 `Retry-After` 响应头时，适配器 MUST 在读取响应体前按三语言一致规则解析首条有效值——去除 ASCII 空白后匹配非负整数秒数（大整数饱和钳位至 `300,000 ms`）或严格 RFC 7231 IMF-fixdate（`Day, DD Mon YYYY HH:MM:SS GMT`，含严格日历校验与仅 GMT，过去时间按有效值 `0` 处理），钳位至 `<= 300,000 ms` 写入 `ModelError.retryAfterMs`（Rust `Error.retry_after_ms`）；缺省或非法头按无值处理（`retryAfterMs = 0` 且不写 `details.retryAfterMs`）；
- **无散文有界归因挂入 `ModelError.details`**：
  - `transport` 失败 MUST 在 `details.transport` 附带 `{ source, elapsedMs, bytes?, status? }`，其中 `source` 严格取自封闭 7 枚举（`send-exception | http-response-5xx | sse-error-token | sse-embedded-status | non-sse-error-token | non-sse-embedded-status | stream-read-exception`），`elapsedMs` 钳位至 `0..=86_400_000`，`bytes` 钳位至 `0..=67_108_864`，`status`（`500..=599`）仅允许出现在 `http-response-5xx`、`sse-embedded-status` 与 `non-sse-embedded-status`（覆盖全部 3 协议的客户端初始化/发送异常、非 2xx HTTP 5xx、流内/非 SSE 错误与无效 UTF-8 帧，严禁同一非 2xx 5xx 响应双报错误来源）；
  - `incomplete-stream` 失败（含 L2 协议流未产出最终 `result` 时的空流回退）MUST 归类为可重试并在 `details` 附带 `{ elapsedMs, bytes? }`；
  - `stream-idle-timeout` 失败 MUST 归类为可重试并在 `details` 附带 `{ limit, elapsedMs }`；
  - `rate-limit` 失败仅在真实 HTTP `429` 响应时附带 `status: 429`（HTTP `200` 内嵌 `429` 不附带 `status`），仅在解析到合法 `Retry-After` 头（含显式 `0`）时附带 `retryAfterMs`；两者均无时省略 `details`；
  - 2xx 非 SSE `invalid-stream` 失败在三语言统一于 `details` 附带 `{ status, code? }`；
  - **严禁将上游错误散文、响应体、URL、凭据或异常原文写入持久/公开 `details`**，且**默认 SHALL NOT 向进程裸 `stderr` 或 POSIX `fd 2` 输出诊断字节**（保护全屏 TUI 与宿主结构化日志管道）。

内置默认协议路由器 `DefaultProtocol`（TS `defaultProtocol` / `createDefaultProtocol({ proxy })`、Python `DefaultProtocol(proxy=...)`、Rust `DefaultProtocol::new()` / `DefaultProtocol::from_env_proxy()` / `DefaultProtocol::with_proxy(ProxyConfig)`）SHALL 原生支持可选代理配置且零新增第三方依赖：
- **默认直连不变**：缺省或未显式配置代理时，三语言统一保持直连（`none` / `no_proxy`），忽略进程环境变量与宿主系统代理；
- **三模式支持**：支持 `none`（默认直连）、`env`（三语言统一按每次请求解析 `http_proxy`/`HTTP_PROXY`、`https_proxy`/`HTTPS_PROXY`、`all_proxy`/`ALL_PROXY`、`no_proxy`/`NO_PROXY`——小写优先、空白视同未设、无 `://` 的 `host:port` 归一为 `http://`、无系统代理隐式回退、Python 保持 `trust_env=False` 避免隐式读取 `.netrc`；若选中的环境变量格式非法或为不受支持协议如 `socks5://` 则请求期 fail-closed 返回可重试 `transport`/`send-exception` 而严禁静默绕过）与显式 `custom`（单代理 `url` 或分协议 `http`/`https`，二者互斥，附可选 `noProxy` 绕过列表，三语言统一自研匹配器支持 `*`［含 IP 字面量］、域名后缀、精确主机/IP［含 `[::1]`］、可选 `:port` 与 IPv4/IPv6 CIDR）；
- **构造期 fail-fast 校验与凭据零泄露**：`custom` 模式仅接受合法 `http://` / `https://` 代理 URL（须有非空主机、合法 `%XX` 凭据转义、路径为空或 `/`、禁止 `?query`/`#fragment`/空白或控制字符），非法配置或非法 `noProxy` 项（越界 CIDR/端口、裸 `.`、非独立 `*` 通配）在构造期即以 `400 invalid-proxy` 拒绝（Rust 在 `Env` 与 `Custom` 模式统一使用 `.no_proxy().proxy(Proxy::custom(...))` 避免 `NoProxy::from_string`/`Matcher::from_system` 语义偏差）；经代理请求继续严禁自动跟随 3xx 重定向，HTTPS `CONNECT` 握手严禁携带上游 `Authorization`/`x-api-key` 等业务头，Basic 代理认证按 UTF-8 编码并支持仅用户名 `user@`，在 `Debug`/`repr` 脱敏且严禁进入 `Error.message`、`Error.details`、日志或 `WatchStream`；自定义代理构造的 `DefaultProtocol` 实例 MUST 继续享受精确目录项路由（避免共享 `wireModelId` 时的歧义）。

#### Scenario: 重试在途请求保持原冻结模型身份且支持凭证轮换
- **WHEN** 请求冻结绑定 `openai/gpt-5` 后因网络中断触发步内退避重试，期间宿主轮换了该 Provider 的 API 密钥
- **THEN** 重试请求保持原模型身份与冻结载荷，使用轮换后的最新有效凭证完成发送，且失败的 `attempt:1` 保留受控 `details.transport` 而不在 `stderr` 输出任何字节

#### Scenario: HTTP 429 与 503 解析 Retry-After 并产生无散文受控 details
- **WHEN** 上游返回 HTTP `429` 带 `Retry-After: 2` 与含敏感正文的错误体，另一次返回 HTTP `503` 带 `Retry-After: 3` 与敏感错误体，另一次返回不带 `Retry-After` 的 HTTP `429`
- **THEN** 三次失败分别归类为 `rate-limit`（`retryAfterMs = 2000`, `details = { status: 429, retryAfterMs: 2000 }`）、`transport`（`retryAfterMs = 3000`, `details.transport = { source: 'http-response-5xx', status: 503, elapsedMs }`）与 `rate-limit`（`retryAfterMs = 0`, `details = { status: 429 }` 且不含 `retryAfterMs`），均不泄露响应正文且默认零 `stderr` 写入

#### Scenario: DefaultProtocol 默认直连并按需通过显式或环境代理完成流式采样且不泄露代理凭据
- **WHEN** 宿主分别使用默认 `DefaultProtocol`（在存在 `HTTP_PROXY` 环境下）、`env` 代理模式以及带 Basic 认证与 `noProxy` 的显式 `custom` 代理模式访问模型流式端点（含代理连接失败与命中 `noProxy` 直连绕过）
- **THEN** 默认实例始终直连忽略环境代理；`env` 与 `custom` 实例将非绕过请求经代理（含 `Proxy-Authorization`）送达上游并保持不跟随 3xx、命中 `noProxy` 规则时直连绕过；非法代理配置构造期报 `400 invalid-proxy`，代理连接失败落 `transport`（`send-exception`）且任何错误、日志、`Debug`/`repr` 或 `WatchStream` 均不泄露代理凭据
