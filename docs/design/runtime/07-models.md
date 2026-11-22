# 7. 模型接入

本章定义模型服务商（Provider）目录装配、模型唯一身份（`providerId/modelId`）、协议适配边界、BYOK 凭证解析、流式响应与推理块（`reasoning`）处理，以及请求重试与超时控制。关于五项 Token 计数与缓存覆盖率的详细规则见 [第 17 章](17-model-identity-and-usage.md)。

## 7.1 接入入口

运行时中的所有模型调用——包括 `generation` 单次生成、`workflow` 直接请求、对话主轮回答（`answer`）、跨对话快照问答（`ask`）以及阻塞上下文压缩（`summary`）——均通过统一的采样边界（Sampler）发起，遵循相同的三步执行链：

1. **上下文组装与请求冻结**：调用方根据会话锁定的配置选定完整 `providerId/modelId`，组装分层指令、有效历史与工具定义，完成 [第 8 章](08-context-budget.md) 的完整输入窗口预算校验，并在 JSONL 日志中持久化冻结请求记录（`requestRef`）。
2. **权限核验、凭证解析与单次发送**：Sampler 登记新的 `attempt`，调用宿主 `authorize` 核对当前主体对该 `model` 及请求汇总 `sources` 的 `execute` 权限，申请模型并发信号量，并通过宿主 `resolveCredential(credentialRef)` 动态解析当前 BYOK 密钥（密钥仅驻留于本次请求内存中，严禁写入日志或快照），随后调用底层协议流接口发送请求。
3. **流完整性校验与结果落盘**：协议流按序产出内容增量（`delta`）、累计用量（`usage`）与最终完整结果（`result`）。只有当流正常产出 `result` 且底层迭代器无异常结束时，调用方才持久化响应块（`blocks`）、工具调用与最终用量；若中途断流、超时或抛出协议错误，则按失败或有限重试规则收尾。

## 7.2 Provider、协议和模型

服务启动时在 `server.providers` 中注册模型接入配置。每个 Provider 代表一组明确的服务地址、协议类型、凭证引用与模型目录，运行时不根据服务商名称或域名猜测协议：

| 协议标识 | 相对路径 | 当前实现状态 |
|---|---|---|
| `chat-completions` | `chat/completions` | **已交付**：三语言内置支持 OpenAI 兼容 Chat Completions 流式协议 |
| `responses` | `responses` | 后续阶段目标设计（尚未内置） |
| `messages` | `messages` | 后续阶段目标设计（尚未内置） |

Provider 与模型目录的关键配置约束如下：

- **精确 `providerId/modelId` 身份**：所有配置与授权入口统一使用 `<providerId>/<modelId>` 选择模型（`providerId` 不含 `/`，第一个 `/` 之后为完整 `modelId`）。目录条目可单独指定发送给远端网关的 `wireModelId`（省略时默认等于 `modelId`），从而支持多个不同网关或不同配额策略的目录项映射到同一个远端模型名而保持各自独立的权限与统计账目。
- **Chat 网关地址与参数**。`baseUrl` 是 API 根路径，SDK 附加 `chat/completions`。网关使用自有路径时，宿主声明 `endpoint.url` 作为完整 POST 地址。`endpoint.query` 和 `endpoint.headers` 可提供 API 版本及非秘密网关参数。 [网关配置合同](../../../openspec/specs/model-catalog/spec.md)
- **凭证引用**。Provider 保存 `credentialRef`，宿主在每次发送前按需解析凭证。若网关通过 `api-key` 等自定义头认证，用 `auth.scheme: "x-api-key"` 和 `auth.header` 指定头名。明文密钥只用于本次请求。

宿主可将以下对象放入 `providers`，再把通道或命名配置的模型设为 `gateway/analysis`。示例使用一个独立凭证引用，由宿主解析器按当前主体返回值。

```json
{
  "id": "gateway",
  "endpoint": {
    "url": "https://gateway.example/internal/generate",
    "query": { "api-version": "v2" },
    "headers": { "X-Project": "research" }
  },
  "auth": { "scheme": "x-api-key", "credentialRef": "gateway-key", "header": "api-key" },
  "models": [{ "id": "analysis", "wireModelId": "vendor/model", "contextTokens": 65536, "maxOutputTokens": 8192 }]
}
```

会话从宿主装配的可选范围中按完整 key 解析目录绑定。选中另一个已绑定的 Provider 时，模型授权、凭证引用和 HTTP 派发跟随该选择。多个目录项可使用同一个 wire 名，流语义上限及 `streamByteLimit` 由选中条目决定。 [目录绑定与流限额](../../../openspec/changes/bind-model-execution/design.md)

## 7.3 请求转换和模型能力

每个模型目录项声明其窗口上限与支持的能力边界：

- **窗口与输出限额**：包含 `contextTokens`（模型总上下文窗口）与 `maxOutputTokens`（单次输出 Token 上限），同时支持配置流式传输字节上限 `streamByteLimit`（缺省为 `max(4 MiB, 语义上限 1 MiB × 8)`，防止 SSE 帧包装开销提前触发传输熔断）。
- **工具与推理能力**：目录项声明模型是否支持工具调用（`tools`）及推理内容输出。对于无工具的 `generation`、`workflow` 直接请求、`ask` 与阻塞压缩摘要，冻结请求不携带 `tools` 字段。
- **历史块与推理回传**：已提交的模型响应保存有序的内容块（`blocks`），每个块为 `{type: "text", text}` 或 `{type: "reasoning", text}`。在 Chat Completions 多轮续接时，协议层将历史助手消息中的 `reasoning` 块还原为 `reasoning_content` 字段，确保需要连续推理上下文的模型保持多步工具调用一致性；对外公开的普通答案文本（`output` / `text`）则只拼接 `text` 块，不混入推理过程。

## 7.4 认证和 session 恢复

自定义网关配置进入 channel 实现绑定。每条新请求另保存实际目录项和接入配置的私有指纹。恢复先处理已保存的停止和期限决定，再核对待续发请求的指纹。地址、目录条目或凭证引用漂移时返回 `implementation-incompatible`。相同引用可以在新 attempt 解析出轮换后的值。历史读取与通用取消沿现有授权检查处理。 [网关绑定合同](../../../openspec/specs/model-catalog/spec.md)

## 7.5 流事件、工具调用和截断

协议适配层将底层 SSE 流解析为三类内部事件：

| 内部事件 | 语义与处理边界 |
|---|---|
| `delta` | 单个 `text` 或 `reasoning` 增量片段；仅用于更新内存流式预览并向 `watch` 观察流转发，不写入恢复日志 |
| `usage` | 当前 `attempt` 的累计 Token 用量快照及已确认字段集合 `finalFields` |
| `result` | 流正常结束时的完整合并文本、有序 `blocks`、停止原因（`stop`）、解析前的原始 `toolCalls` 及最终 `usage` |

流式处理严格执行两项安全护栏：

1. **工具调用延后至完整结果派发**：流式传输过程中的分片工具参数可能不完整，甚至可能在同一流末尾被网关报错中止。运行时绝不在收到 `delta` 期间提前触发外部工具，必须等待 `result` 事件到达、底层流正常关闭且完整模型响应落盘后，才进入工具解析与执行门。
2. **`length` 截断零容忍**：当模型返回 `finish_reason: "length"`（输出达到 Token 上限被截断）时，即使已输出的半截 JSON 碰巧能被解析，运行时也一律将其判定为截断失败（`model-output-truncated`），不执行其中的任何工具调用，也不将其交付给业务 `readOutput`。

## 7.6 模型请求重试、超时和并发

每个冻结的模型请求（`requestRef`）在配置的 `maxAttempts` 上限内由 `Core` 统一控制重试，底层 HTTP/协议客户端禁止在单次 `attempt` 内部自行发起隐式重试（避免多层重试次数相乘）：

| 错误或中断情形 | 运行时处理策略 |
|---|---|
| 瞬态网络故障、连接重置或远端 `429`/`5xx` | 若当前 `attempt` 数未达 `maxAttempts` 且剩余截止时间充足，登记新 `attempt` 重发同一冻结请求 |
| 认证失败（`401`/`403`）、模型不存在或协议参数错误 | 属于确定性配置/凭证错误，立即终止当前请求并返回对应错误码，不重复重试 |
| 远端报告上下文长度超限（Context Overflow） | 若当前请求准备位置尚未执行过压缩且存在合法的已闭合历史前缀，触发一次阻塞上下文压缩并生成替换请求；否则直接以 `context-budget` 失败 |
| 用户取消或截止时间到期 | 立即中止底层流并按停止优先级收尾，严禁转入网络重试 |
| 进程崩溃后显式 `recover` | `generation` 与 `interactive` 主轮的未决请求在恢复第一阶段收敛为 `result-unknown`；`workflow` 直接请求与子调查在期限与权限有效时按原 `requestRef` 登记新 `attempt` 恢复 |

单次请求的超时由调用方剩余截止时间（`deadlineAt`）与请求级 `timeoutMs` 共同收紧；重试不会重置输入或 `Turn` 的总截止时间。模型并发许可仅包围单次流式网络调用及其本地流收尾，在等待工具执行或等待子对话期间立即释放。

## 7.7 验收边界

接入任一模型服务端点时，通过以下标准验证协议与运行时闭环：

| 验证维度 | 验收判据 |
|---|---|
| 流式输出与推理块 | `text` 与 `reasoning` 块按序还原；公开答案不含 `reasoning`，多轮续接正确回传 `reasoning_content` |
| 用量采集与未知字段 | 正确映射五项 Token 计数与 `finalFields`；供应商未报告的字段保持未知（`null`），不伪造为零 |
| 工具调用与截断拦截 | 多工具调用按 `callRef` 准确配对；`stop = length` 或流异常中断时不派发任何工具，也不将 `partial` 当作最终回答 |
| BYOK 凭证隔离与轮换 | 日志、快照与错误详情零密钥残留；不同 Provider 凭证互不串用，合规轮换密钥不影响会话恢复 |
| 取消、超时与有界重试 | 取消信号立即中断在途流且不触发重试；瞬态错误重试次数严格受 `maxAttempts` 与总 `deadlineAt` 约束 |
