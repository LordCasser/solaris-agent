## REMOVED Requirements

### Requirement: 单次无工具处理
**Reason**: 硬编码的 `generation` 专属通道已退役，单次无工具推理统一收敛为 `Conversation` + 声明式 `Profile`。
**Migration**: 使用 `tools: []` 且 `retention: 'ephemeral'`（或 `'persistent'`）与 `completionPolicy.mode: 'open'` 的 `Profile` 运行对话。

### Requirement: 服务侧 BYOK 模型配置
**Reason**: 模型凭证注入与自定义网关绑定已统一至服务级 `Providers` / `Models` 目录，不再作为 `generation` 专属通道条款重复维护。
**Migration**: 通过 `model-catalog` 统一的 Provider 凭证与动态请求头回调为任意 `Profile` 绑定 BYOK 模型。

### Requirement: 预算与完整输出校验
**Reason**: 单次生成的输出完整性与 JSON Schema 校验已统一至 `Profile.completionPolicy`（`mode: 'strict'` + `outputSchema` + `validate`）及 `conversation.sideband`。
**Migration**: 需要结构化输出门控时配置 `completionPolicy: { mode: 'strict', outputSchema, validate }` 或调用带 `outputSchema` 的 `sideband`。

### Requirement: 有界模型恢复
**Reason**: 模型传输重试与显式 `recover` 已作为 `Session` 通用能力覆盖全部 `Conversation`，不再限定于 `generation` 通道。
**Migration**: 直接依赖 `Session` 统一的流式重试策略与 `session.recover()` 边界收敛语义。

### Requirement: 校验后结果交付
**Reason**: 候选校验通过后方可作为有效轮次输出交付的保证已内聚至 `CompletionPolicy` 完成门控。
**Migration**: 读取 `Conversation` 轮次完成回执中的已验证 `structuredOutput` 或最终助手消息。

### Requirement: Chat Completions typed reasoning 内容
**Reason**: 推理内容（`reasoning_content` / typed blocks）的流式解码与持久分离适用于全部 `Conversation`，属于底层模型协议适配层通用能力。
**Migration**: 通过统一的 `Conversation` 活动流与已提交消息读取接口消费 `reasoning` 内容块。
