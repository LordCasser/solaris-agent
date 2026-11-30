# v0.5.0 技术设计：内置三协议、多模态图片块、统一 WatchStream、宿主 Inbox 事件投递与运行时加固

## 1. 模型目录、三协议线层归一化与跨模型推理签名隔离（`llm/` & `definitions/provider`）

### 1.1 目录声明与绑定指纹（`model-catalog@0.4.0`）

1. **`provider.type` 与端点拼接**：
   - 允许取值：`"chat-completions"`（缺省）、`"openai-responses"`、`"anthropic-messages"`；其余值以 `400 unsupported-provider` 拒绝。
   - 使用 `baseUrl` 时分别拼接相对路径 `chat/completions`、`responses`、`messages`；使用 `endpoint.url` 时原样作为 POST 目标地址。
   - `outputLimitField`：`"chat-completions"` 允许 `"max_tokens" | "max_completion_tokens"`（缺省 `"max_completion_tokens"`）；`"openai-responses"` 固定使用 `"max_output_tokens"`，`"anthropic-messages"` 固定使用 `"max_tokens"`，显式声明不兼容字段在装配期以 `400 invalid-output-limit-field` 拒绝。
2. **`ProviderModel` 新增能力元数据**：
   - `inputModalities?: ("text" | "image")[]`：缺省 `["text"]`，非空无重复且必含 `"text"`；
   - `thinkingBudgets?: Partial<Record<ReasoningEffort, number>>`：允许宿主为非 `"none"` 推理档位显式指定正安全整数预算（`>= 1024`）。
   - 为保持未声明新字段的既有 `"chat-completions"` 目录绑定指纹稳定性，`model_binding_hash` 仅在显式声明非默认 `inputModalities` 或 `thinkingBudgets` 时纳入对应规范化字段。

### 1.2 `openai-responses` 无状态协议适配

- **禁用 `previous_response_id`**：请求始终设 `"store": false`，将 `system` 消息提取为顶层 `"instructions"`，其余历史按确定性顺序编码为 `"input"` 数组（`message`、`reasoning`、`function_call`、`function_call_output`），保证本地 `rewind` 分支与 `CompactionView` 为唯一事实源。
- **推理签名来源绑定与旁路缓存保护**：`effort` 映射为 `"reasoning": { "effort": effort, "summary": "auto" }`；仅当历史 `reasoning` 块的来源 `providerId/modelId` 与当前请求目标模型一致且携带网关下发的 `encryptedContent` 时，才向 `"input"` 回传 `type: "reasoning"` 项，跨模型/跨网关或无加密载荷的推理块自动省略以防无状态校验报 400。`sideband` 请求完整保留 `"tools"` 并设 `"tool_choice": "none"`；`responseFormat` 映射为 `"text": { "format": { "type": "json_schema", "name", "schema", "strict": true } }`。
- **流解码与五维 `Usage`**：解析 `response.output_text.delta`、`response.reasoning_summary_text.delta`、`response.function_call_arguments.delta`、`response.output_item.done` 与 `response.completed` / `response.incomplete`；从 `response.usage` 映射 `input = input_tokens`、`output = output_tokens`、`cacheRead = input_tokens_details.cached_tokens`、`reasoning = output_tokens_details.reasoning_tokens` 并确认 `finalFields`；`incomplete_details.reason == "max_output_tokens"` 归一化为 `stop: "length"`。

### 1.3 `anthropic-messages` 协议适配与四断点前缀缓存

- **协议头、Thinking 预算与无签名助手步安全降级**：默认注入 `anthropic-version: 2023-06-01`（若 `endpoint.headers` 已显式指定同名头则沿用宿主值），并始终保证 `messages[0].role === "user"`。当 `effort` 非空且非 `"none"` 且 `max_tokens >= 1025` 时，按 `thinkingBudgets[effort]` 或默认档位（`minimal: 1024, low: 2048, medium: 4096, high: 8192, xhigh: 16384, max: 32768`）统一按 `upper = max_tokens >= 2048 ? max_tokens - 1024 : max_tokens - 1`、`clamp(desired, 1024, upper)` 计算 `budget_tokens`；**但若出站消息中最后一条真实 `user` 消息（含非 `tool_result` 内容块）之后存在任何未以合法签名 `thinking`/`redacted_thinking` 块开头的 `assistant` 消息（如 `synthetic: true` 合成工具对、压缩锚点或跨模型切换剥离签名后的助手步），本次出站请求自动省略 `thinking` 字段以避免上游 HTTP 400，待下一轮真实 `user` 输入后再自然恢复**。
- **来源模型绑定的签名透传与跨模型热切剥离**：落盘 `assistant` 消息记录生成该消息的精确 `model`（`<providerId>/<modelId>`）；`ContentBlock` 推理块支持可选 `signature?: string` 与 `redactedData?: string`。重放历史时**仅当该消息显式携带非空 `model` 且与当前请求目标 `<providerId>/<modelId>` 完全一致**且 `signature` / `redactedData` 非空时，才序列化为 Anthropic `thinking` / `redacted_thinking` 块；缺失 `model` 字段或跨模型/跨网关热切时一律视为异源并自动剥离不透明签名，彻底杜绝上游 HTTP 400 `Invalid signature`。
- **最多 4 个 `cache_control` 断点与 `sideband` 兼容**：
  1. 断点 1：锁定的 `tools` 数组最末项（`sideband` 同样保留完整 `tools` 并设 `tool_choice: { "type": "none" }`）；
  2. 断点 2：主静态 `system` 文本块（当 `responseFormat` 存在时作为独立的第 2 个未缓存 `system` 块追加在后，绝不破坏主 `system[0]` 缓存命中）；
  3. 断点 3：最后一条闭合历史消息的末尾非 `thinking` 内容块，实现多轮滚动前缀命中。
- **总量语义 `Usage` 归一化**：合并 `message_start` 与 `message_delta` 的计数字段，在 `message_stop` 确认 `finalFields`，严格执行 `input = input_tokens + (cache_read_input_tokens ?? 0) + (cache_creation_input_tokens ?? 0)`，`cacheRead = cache_read_input_tokens`，`cacheWrite = cache_creation_input_tokens`，`output = output_tokens`。

## 2. 多模态图片块与 `> 8 KiB` 内容寻址存储

1. **校验与落盘顺序**：
   - 仅接受 `image/png`、`image/jpeg`、`image/webp`、`image/gif` 四种 MIME 的内联 Base64 数据（拒绝 `http(s)://` 外链 URL）；解码校验文件头魔数、提取可选像素宽高 `(width, height)` 并核验原始字节数 `1 <= bytes <= 20 MiB`，非法数据以 `400 invalid-image` 拒绝。
   - `bytes <= 8192` 内联保存规范化 Base64；`bytes > 8192` 先写入临时文件、`fsync`、关闭句柄并原子重命名为 `<session>.artifacts/<sha256>.bin`，随后才在 `main.jsonl` 消息记录中写入 `{ type: "image", mediaType, bytes, artifactRef: "<sha256>", width?, height? }`。
2. **输入、工具回执与线层映射（严禁伪造 `role: "user"`）**：
   - `Directive` 的 `message` 行为支持 `content: string | ContentPart[]`（图片输入严格限定唯一规范形态 `{ type: "image", mediaType, data }`，拒绝 `data:` URI、`media_type` 别名与 `0x0` 尺寸）；领域工具支持可选 `to_model_parts` 产出图文混合回执（其文本块同样受 `MAX_MODEL_TOOL_RECEIPT_CHARS` 有界截断约束）。
   - `anthropic-messages` 与 `openai-responses` 在用户消息与工具结果中均原生编码图片块；`chat-completions` 对用户消息使用 `image_url` 数组，对含图 `role: "tool"` 回执则在该 `role: "tool"` 字符串内容中原位追加结构化占位说明（含 `mediaType`、`bytes` 与 `artifactRef`/`sha256`），**严禁在工具回执后伪造 `role: "user"` 视觉消息**以维护角色纯洁性与防注入边界。
3. **视觉 Token 估值与模型切换边界**：
   - `estimateInputTokens` 对图片块按瓦片公式（已知宽高 `clamp(ceil(w/512)*ceil(h/512)*170 + 85, 255, 2560)`，未知宽高 `1600` tokens）计入预算，不按 Base64 文本字节膨胀估算。
   - 当次 `Directive` 含图片而目标生效模型不支持 `"image"` 模态时，`Joint Preflight` 以 `400 modality-not-supported` 同步拒绝；对话历史已含图片而后续切换至纯文本模型（或使用纯文本 `compaction.model`）时允许执行，出站组装自动替换为 `[Image omitted: <mediaType>, <bytes> bytes, ref=<prefix>; active model does not support image input]`。

## 3. 统一有界 `WatchStream`、宿主 `Inbox` 事件投递 `post_event` 与对话隔离 `metadata`

1. **`WatchStream` 观察器队列与事件族**：
   - 每个订阅者拥有独立有界队列（上限 128 条或累计载荷 1 MiB）及 `lastDeliveredSeq` 游标；订阅建立时首帧推入 `snapshot`；关闭会话时立即清空缓冲并正常结流（Rust 返回 `None`，TS/Python 结束异步迭代）；消费过慢超出上限时清空缓冲并以 `503 slow-observer`（`details: { constraint: "observation", lastCommitSeq }`）显式报错结流。
   - 统一事件集：`snapshot`、`delta`、`turn_started`、`turn_completed`、`turn_failed`、`turn_cancelled`、`conversation_state`、`tool`、`tool_progress`（全领域工具均注入 `report_progress`，按 512 字符截断）、`interaction`、`compaction_started`、`compaction_settled`。
2. **宿主权威 `Conversation.metadata` 与 `ToolContext.conversationMetadata`**：
   - 仅宿主 API（`CreateConversationOptions`、`CreateSessionOptions`）可写入可选 JSON 对象 `metadata`（上限 `16 KiB`），落盘于 `conv:<id>` 并在每次工具调用的 `ToolContext` 上只读暴露；内置 LLM 工具 `conversation_spawn` 严禁暴露 `metadata` 参数（防范 Confused Deputy 伪造目录/沙盒标识），派生出的子对话自动只读继承父对话绑定的宿主 `metadata`。
3. **宿主异步事件投递 `post_event`（归属 `async-execution-engine`，复用持久化 `Inbox` + `BoundaryCommit` 漏斗）**：
   - `Session::post_event` / `ConversationHandle::post_event` 接收 `{ source, content, data?, artifactRefs?, coalesceKey?, requestId?, wake?: "always" | "if_active" | "never" }`：
     - 目标对话已 `closed` 时立即返回 `409 target-closed`；`artifactRefs` 严格校验 `<sha256>` / `p1.<sha256>` 格式与同会话活动分支可达性（不可达返 `404 artifact-not-found`）；
     - `requestId` 提供同指纹幂等重放与异指纹 `409 request-id-conflict`；
     - 若提供非空 `coalesceKey` 且目标 `Inbox` 中已存在同 `coalesceKey` 的 `queued` 未交付记录，原地覆写合并内容、`data`、`updatedAt`、递增 `coalesceCount`，并按 `"always" > "if_active" > "never"` 单调合并 `wake` 级别；
     - 在 `BoundaryCommit` 第 ① 步统一消费并物化为 `synthetic: true` 成对记录（`conversation_inbox_delivery`），严禁伪造 `role: "user"`；
     - `wake` 三态：`"always"`（缺省）在 `Idle` 时自动开启新轮次、在 `Coalescing` / `CompletionGate` / `observe(wait=true)` 时 `0ms` 唤醒进入 `BoundaryCommit`；`"if_active"` 不唤醒 `Idle` 对话但对活跃聚拢/门控边界即时生效；`"never"` 仅静默入箱（绝不唤醒 `Idle`、活跃边界或 `observe(wait=true)`）；且对 `Paused` 或正在等待人类 `ask_user` 的对话仅持久入箱，绝不强行解冻 `Paused` 或取消 `ask_user`。
4. **自省、压缩紧凑输出预算与 `VolumeLock` `CLOEXEC`**：
   - Rust/Python `context()` 与 `context_budget()` 实时核算并返回完整窗口预算快照；`Directive` `SINGLETON_SLOTS` 补齐 `"allowAskUser"`；
   - `compact({ focus?, model? })` 将非空 `focus` 包装为 `<compaction_focus>` 附于压缩提示词末尾并支持抢占在途无焦点后台软水位压缩；`purpose == "compaction"` 在未显式指定输出上限时默认夹取 `min(4096, model.maxOutputTokens)`，并在 `compacted_context_anchor` 回执中附带 `"scope": "replaced_history_only"` 说明；
   - 数据卷锁 `.solaris-agent.lock` 保证 `CLOEXEC` 不泄漏给工具子进程，`server.close()` 先排空所有会话的调度器、后台任务与压缩器再释放卷锁。
