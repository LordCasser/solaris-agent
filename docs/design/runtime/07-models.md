# 7. 模型接入、协议序列化与前缀缓存兼容

> **架构状态说明**：本章定义模型服务商（`Provider`）目录注册、模型唯一身份（`providerId/modelId`）、BYOK 动态凭证解析、推理强度（`effort`）与流式完整性校验、**旁路采样下的远端前缀缓存保护（`tool_choice: 'none'`）**，以及**合成工具记录在推理模型协议下的无损序列化规则**。五项 Token 计数与缓存覆盖率统计细则见 [第 17 章](17-model-identity-and-usage.md)。

## 7.1 统一模型采样入口（`Sampler`）

运行时内的全部模型调用——包括各 `Conversation` 的主轮推理采样与 `conversation.sideband` 派生的旁路采样（跨对话 `conversation_ask`、异步/阻塞区间压缩、进度探针等）——统一经由受控采样边界（`Sampler`）执行，遵循相同的三步协议：

1. **确定性组装与冻结落盘**：调用方按对话当前生效的 `activeBinding` 选定完整 `<providerId>/<modelId>`，完成 [第 15 章](15-context.md) 的八层上下文组装与 [第 8 章](08-context-budget.md) 的输入窗口预算核验，并在 `main.jsonl` 中持久化冻结请求记录 `request:<requestRef>`。
2. **信号量获取与动态凭证解析**：`Sampler` 登记新的 `attempt:<requestRef>:<n>`，申请服务级模型并发信号量，确认当前对话未被取消或抢占，并通过宿主 `resolveCredential(credentialRef)` 动态解析当前 BYOK 密钥（明文密钥仅驻留本次请求内存，严禁写入日志、快照或错误详情），随后发起流式 HTTP 请求。
3. **流完整性确认与响应提交**：底层协议适配器按序产出增量片段（`delta`）、累计用量（`usage`）与完整结项事件（`result`）。仅当流正常产出 `result` 且底层流无异常闭合时，调用方才持久化响应内容块（`blocks`）、工具调用与最终用量；若中途断流、被 `interrupt` 抢占或超时，按对应状态确定性收尾。

## 7.2 Provider 目录、网关配置与推理强度（`effort`）

服务启动时在 `server.providers` 中注册模型接入目录。每个 Provider 显式声明协议类型、端点地址、认证方式与模型能力元数据，不按域名猜测协议行为：

| 协议标识（`provider.type`） | 默认相对路径 | 允许的 `outputLimitField` | 核心协议语义与前缀缓存适配 |
|---|---|---|---|
| `chat-completions`（缺省） | `chat/completions` | `max_tokens` \| `max_completion_tokens` | OpenAI 兼容 Chat Completions 流式协议（含 `reasoning_content`、用户消息 `image_url` Data URI、工具回执图片原位文本占位降级［严禁伪造 `role: "user"`］与结构化 JSON Schema 输出） |
| `openai-responses` | `responses` | `max_output_tokens` | **无状态** OpenAI Responses 流式协议（固定写 `"store": false`，严禁依赖服务端 `previous_response_id` 状态以保证分支回滚确定性；支持 `reasoning.encrypted_content`、`input_image` 及工具回执原生视觉块） |
| `anthropic-messages` | `messages` | `max_tokens` | Anthropic Messages 流式协议（默认注入 `anthropic-version: 2023-06-01` 并保证 `messages[0].role === "user"`；将 `effort` 映射为 `thinking.budget_tokens`［当 `max_tokens >= 2048` 时统一预留 `1024` 输出余量，且当最后一条真实 `user` 消息后存在无签名 `assistant` 步时自动降级省略 `thinking` 防 HTTP 400］；自动维护最多 4 个 `cache_control: { type: "ephemeral" }` 断点；按总量语义归一 `Usage.input`） |

目录条目的核心能力声明如下：

- **唯一 `<providerId>/<modelId>` 身份与 `wireModelId` 映射**：模型绑定统一使用 `<providerId>/<modelId>` 寻址；目录项可独立指定发往远端网关的 `wireModelId`（省略时等于 `modelId`），支持将不同网关路由或不同配额池映射到同一底层模型而保持独立计量账目。
- **窗口限额与流字节保护**：声明 `contextTokens`（总上下文窗口 $W$）、`maxOutputTokens`（最大输出上限）以及 `streamByteLimit`（底层 SSE 原始字节上限，缺省 `max(4 MiB, 语义正文上限 1 MiB × 8)`）。
- **模态声明（`inputModalities`）与推理强度档位映射（`effort` / `thinkingBudgets`）**：模型目录项声明支持的输入模态 `inputModalities`（缺省 `['text']`，视觉模型声明 `['text', 'image']`）、是否支持推理（`supportsReasoning: boolean`）、支持的 `effort` 档位（`'low' | 'medium' | 'high' | 'max'`）及可选的 `thinkingBudgets` Token 映射。当通过 `Directive` 提交图片或热切换模型时，三段式预检器会联合校验目标模型对输入模态与目标 `effort` 的兼容性（当次向纯文本模型提交图片立即以 `400 modality-not-supported` 零副作用拒绝）。

## 7.3 推理块回传、前缀缓存保护与合成工具协议编码

多轮工具调用与旁路采样在协议序列化（`wireInput`）阶段必须严格遵守以下三项底层协议不变量，以兼顾远端 Prefix KV Cache 命中率与跨厂商推理网关兼容性：

### 1. 旁路采样保留锁定 `tools` 声明并强制 `tool_choice: 'none'`

在大模型推理服务端（如 DeepSeek、OpenAI、Anthropic、vLLM 等），请求体中的 `tools` JSON Schema 数组被编码在整個输入序列的最前端（位于全部历史 `messages` 之前）。

- **主轮推理请求**：稳定序列化对话锁定的工具列表（除非宿主通过 `Directive` 显式变更了 `activeBinding.tools`），绝不在普通轮次间打乱工具排列顺序。
- **`conversation.sideband` 旁路请求**：当旁路采样（如 `conversation_ask`、异步区间压缩或进度探针）沿用当前对话模型时，协议层**严禁将 `tools` 置空或删除字段**，而是**逐字节保留该对话锁定的 `tools` 数组，并显式设置 `tool_choice: 'none'`**（同时在接收流时硬性拒绝任何违规工具调用块）。这样可确保多达数万 Token 的固定前缀与闭合对话历史 **100% 命中远端已建立的 Prefix KV Cache**。

### 2. 推理块有序保存、源模型绑定签名隔离与多模态图片降级

已提交的模型响应完整保存源模型身份 `model: "<providerId>/<modelId>"` 与有序内容块数组 `blocks`（元素为 `text`、`reasoning` 或 `image`）：

- **源模型绑定不透明签名隔离（Origin-Model-Bound Reasoning Signatures）**：`anthropic-messages`（`signature` / `redacted_thinking`）与 `openai-responses`（`encrypted_content`）返回的加密推理签名均与生成它的精确底层模型强绑定。出站序列化时，**仅当历史 `assistant` 记录的源 `model` 与本次请求目标 `<providerId>/<modelId>` 完全一致时**才原样回放不透明签名字段；一旦中途跨模型或跨协议热切换，自动剥离不兼容的不透明签名（对无明文的 `redacted_thinking` 安全跳过该块），杜绝远端网关因异构签名校验失败返回 HTTP `400 Invalid signature`。
- **多模态图片内容寻址落盘与纯文本模型无损降级**：用户消息与工具 `toModelParts` 回执中的 `image` 块在提交锁外严格校验 Base64 与文件头魔数（`image/png`、`image/jpeg`、`image/webp`、`image/gif`，单图上限 `20 MiB`，严禁外部 URL）；原始字节超过 `8192` 时原子落盘至 `<session>.artifacts/<sha256>.bin` 并在日志中保存 `artifactRef`。若后续轮次将对话热切换至不含 `'image'` 模态的纯文本模型，历史消息中的 `image` 块在出站组装时无损降级为 `[Image omitted: mediaType=..., bytes=..., artifactRef=...]` 文本占位说明，无需重写历史日志即可平滑续接对话。

### 3. 合成工具记录（`synthetic: true`）在推理模型下的协议兼容

部分强推理模型网关（典型如 `deepseek-reasoner`）实施严格的协议校验：**在当前活跃轮次最新一条 `role: 'user'` 消息之后出现的任何携带 `tool_calls` 的 `role: 'assistant'` 消息，请求载荷中必须包含 `reasoning_content` 字段，否则直接返回 HTTP `400` 错误**。

当运行时在 `BoundaryCommit` 将跨对话咨询留痕（`conversation_consulted`）或收件箱投递（`conversation_inbox_delivery`）作为 `synthetic: true` 的成对工具记录回插进上下文时，协议序列化层强制执行两项规则：

1. **同边界批量合并**：同一步前汇合边界产生的 $k$ 条合成工具交互，统一合并编码为**单条** `role: 'assistant'` 消息（含 $k$ 个 `tool_calls` 项，`content: ""`）紧跟 $k$ 条对应的 `role: 'tool'` 回执消息，避免连续出现多个冗余空助手块。
2. **`reasoning_content` 空串补齐**：若当前模型开启了推理模式且该合成 `assistant` 消息位于最新外部 `user` 消息之后，序列化器显式写出 `"reasoning_content": ""` 空字符串字段，确保所有推理模型网关 100% 合法通过且不引入虚假推理文本。

## 7.4 流式截断零容忍与有界重试规则

1. **工具派发严格延后至完整流闭合**：流式接收 `delta` 期间绝不提前解析或派发半截工具参数；仅当收到完整 `result` 且流正常结束落盘后，才将 `toolCalls` 送入 `BatchAdmit` 准入。
2. **`length` 截断熔断**：若模型因触及输出 Token 上限返回 `finish_reason: 'length'`，即使已输出的半截 JSON 字符串表面可解析，运行时一律判定为 `model-output-truncated` 错误，严禁执行半截响应中的任何工具调用或将其送入 `CompletionPolicy.validate`。
3. **单层有界重试**：网络瞬态故障（连接重置、远端 `429` 或 `5xx`）在 `maxAttempts` 与剩余时间允许时，由运行时在**同一冻结 `requestRef`** 下登记新 `attempt` 重发逐字节一致的请求体；底层 HTTP 客户端禁止私自嵌套隐式重试。收到用户 `interrupt`、`cancel` 或确定性网关配置/凭证错误（`400`/`401`/`403`）时立即终止，绝不转入重试。
