# 设计

## 接纳与调用归属

宿主验证发件人后在原生 followUp 入口显式传入 `submitter`。SDK 使用原 session 主体做既有授权，向 submit 授权额外提供经独立复制的提交者。新输入的形状错误返回 `invalid-submitter`，相同 ID 的带身份重试仍先过 read 门，再比较原绑定。身份只在私有输入记录出现，签发凭证自始至终不落盘。

工具的信任根是产生该 ToolCall 的冻结主请求。使用该请求固定的 History、当前 turn 和原输入引用判定唯一外部输入。可以把判定出的原输入引用保存在冻结记录内部，由 compaction 替换请求保留，模型出站投影剔除。已排队但未纳入 turn 的输入不参与，曾纳入两条输入的请求也不挑最后一条。普通工具的当前 execute 授权与 ToolContext 各自获取提交者快照。系统工具、委派和旧卷仍消费既有执行归属。

## MCP 的宿主配置

在某个已声明 stdio 来源中按实际远端工具名配置 `submitterAttestations`（各语言惯用命名），策略含固定 `audience`、同步 `sign`、同步 `projectResult`。使用与工具定义相同的宿主装配边界冻结策略；MCP 的 `tools/list` 不能选定目标受众或签发器。默认 factory 及旧 MCP 的工具名、arguments、证据和重连行为保持原样。Rust 保留原 `define_mcp_tools` 签名，另提供显式 opt-in factory。

签发输入共用形状 `{audience, tool, sessionId, requestId, callRef, submitter, arguments}`。`tool` 为实收的 MCP 名称，`arguments` 是本次发送的 prepared 对象。签发器得到独立快照，可能拒绝签发。其返回值是宿主确定协议的短时非空字符串。SDK 自身不选择签名算法或持有密钥。宿主签名与远端验签都要绑定受众、主体、有效期、逻辑调用 ID 和实收参数，可使用 RFC 8785 等双方一致的编码。只发送 `params._meta["dev.solaris-agent/submitter-attestation"]`。错误码用 `submitter-required` 与 `submitter-attestation-failed`，均不回显身份或签发异常。保持真正外部调用前的现有资格，签发是新的宿主回调，不得跨过停止或期限门。

推荐远端以服务绑定的调用 ID 做事务性去重，并拒绝同 ID 的不同身份或参数。SDK 仍将 MCP 工具视为 unsafe，结果未知时不重做。`projectResult` 接收已有语义下的成功文本，返回宿主白名单处理后的文本，之后才走证据落盘和模型回执。投影错误用原 `invalid-tool-result`，不携带原结果或异常正文。独立 MCP 服务或 TLS 代理仍属于本部署的信任边界，服务端可选择只回状态及不透明回执。

## 接入顺序

群聊适配持有群服务主体对应的 session。先认证平台投递，再用可信投递 ID 和账号标识发起普通 `followUp`。配置 MCP 来源时以远端原始工具名 `register` 选择备案工具。签发器按双方约定生成短期断言。接收服务按实收参数验签并检查业务权限，取断言里的 `submitter` 记登记人。结果投影可只保留状态和不透明回执。没有签发策略的工具沿用原调用，原生工具可以在自己的 execute 授权中要求提交者。若业务要求用户确认模型解析出的具体参数，确认交互由宿主或接收服务负责。

| SDK | 带身份的输入接纳 | MCP 来源配置 |
| --- | --- | --- |
| TypeScript | `session.submit(requestId, content, { submitter })` | `defineMcpTools({ command, submitterAttestations })` |
| Rust | `session.submit_with_submitter(request_id, content, branch_id, submitter)` | `define_mcp_tools_with_submitter_attestations(command, env, name_prefix, policies)` |
| Python | `await session.submit(request_id=..., content=..., submitter=...)` | `define_mcp_tools(command=..., submitter_attestations=...)` |

## 验证

按 Tier 3 验收。三语言分别验证冷开、首次归属、重入重试、跨身份冲突、A/B 排队和混合 steer。真实 MCP 请求边界覆盖无配置的原 wire、只向被选工具注入、错参和缺证明的远端拒绝、停止期间零出站及丢失已写回执后零重派发。通过 provider、查询、日志和证据断言身份不回流。配置面和验签 fixture 不引入强制 MCP 或密码学依赖。完整发布验收另做版本登记与源码外消费。
