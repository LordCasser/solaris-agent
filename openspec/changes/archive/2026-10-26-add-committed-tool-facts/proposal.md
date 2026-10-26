# 调查的已提交工具事实

## Why

Sentinel 需要判断方法材料是否加载、分析工具是否实际成功，以及结构化候选属于哪次调用。变更前，workflow 调查只返回文本；公开消息也不能替代包含验证参数和结果状态的工具事实。应用不应读取私有日志或在工具闭包中复制执行账本。

依据 [workflow PRD](../../../../docs/prd/workflow.md) W-01 至 W-04，以及 Sentinel 的消费需求；前置为已归档的 `add-tool-workflows`、`prepare-consumable-core-sdk`。这是共同能力补齐，三种语言已完成实现、对抗验证与源码外包消费。

## What Changes

- 为可信父 workflow 提供按所属调查读取已提交工具事实的公开能力，包含稳定调用身份、已验证参数、结构化结果状态和受限证据。
- 本机定义的 ToolCall 与 MCP 工具共用执行、参数校验、权限、预算、证据、配对及恢复合同。本机工具沿用宿主注册的处理函数，不要求启动 MCP 服务或安装 MCP 依赖。
- 从现有持久记录投影事实；补足可区分明确失败、未执行、取消及外部结果未知的结构化原因，不以解析模型消息或错误文本重建状态。
- 大参数和结果通过有界投影及获准引用读取；读取不触发执行或恢复。

## Capabilities

### New Capabilities

无。

### Modified Capabilities

- `tool-conversations`：本机与 MCP 工具的统一事实、结构化结果状态。
- `workflow-channel`：父流程读取所属调查的已提交事实。

## Impact

扩展三语言公开 SDK 及必要持久字段，不开放内部日志树，也不扩大 HTTP 正文。根共同合同仍为初次正式发布前的 `0.1.0`；共同 spec、语言实现约束和 README 映射随验收同步。持久字段调整按原实现身份和显式恢复规则处理，不增加旧内部格式兼容层。

业务门控、方法 SKILL、Atlas 成功条件、业务数据库和通知仍属于宿主。[workflow end 工具](../2026-10-26-add-workflow-end-tool/proposal.md)依赖本 change 的调用身份及证据语义。
