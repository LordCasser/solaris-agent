# TypeScript provider/model 身份实现

## Decisions

单一 providers Map 装配 Provider，ModelRef 为精确字符串；channel.modelParts 按第一条斜线解析且不归一化。Request.model 固定目录 key，StoredPayload.model 为 wireModelId；snapshot 保存原 Provider，恢复比较完整内容。完整/增量 validator 验证目录 key、wire 映射与旧请求不可变。

共同语义见[根 delta](../../../../../openspec/changes/archive/2026-10-27-use-provider-model-identity/specs)。原生落点和验证见[模型与用量文档](../../../../docs/model-identity-and-usage.md)及[development](../../../../docs/development.md)。

## Validation

受控运行、类型检查及源码外实际打包消费分开记录；不把本地协议 fixture 当成真实 provider 联调。
