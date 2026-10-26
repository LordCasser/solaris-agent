# Workflow 调查必须通过 end 工具提交结果

## Why

workflow 的模型调查需要把结构化候选直接交给父程序。变更前，工具成功后仍要额外采样文本，父流程也无法从调查结果关联提交来源。用户进一步要求本机 ToolCall 与 MCP 均受支持，并且 workflow 调查必须具有 end 工具，system prompt 自动声明完成时必须调用。

依据 [workflow PRD](../../../../docs/prd/workflow.md) W-01 至 W-04，前置为已归档的 `add-tool-workflows`、`prepare-consumable-core-sdk` 及 [add-committed-tool-facts](../2026-10-26-add-committed-tool-facts/proposal.md)。三种语言已完成实现、对抗验证与源码外包消费。

## What Changes

- 每个 workflow 调查定义提供结束候选的参数 schema；SDK 为当前调查装配唯一的本机 `end` ToolCall 定义，不依赖 MCP。
- SDK 在工具定义和 system prompt 中自动声明 `end`，明确必须调用它提交结果；普通模型文本不再表示调查成功。
- 成功 `end` 保存原结构化候选、配对回执及调查终态，交给父 workflow 校验，不再额外采样模型。
- `end` 只结束当前调查；父 workflow 保留阶段推进及最终业务完成权。loop 的单轮调查继承相同合同。
- 规定独占批次、错误、停止竞争和恢复，避免多候选或已接纳调用被静默遗漏。

## Capabilities

### New Capabilities

无。

### Modified Capabilities

- `workflow-channel`：必备 end 工具、自动提示、结构化调查结果及恢复。

## Impact

这会改变 workflow 调查以纯文本成功结束的既有行为；宿主需为调查定义结果 schema，并从 end 候选及工具事实读取结果。Sentinel 可将三个阶段的提交参数 schema 分别绑定到各自调查的 end；无需把确认文本当作报告。具体 API 由语言层定义。

保留 generation、interactive 以及 workflow 无工具直接请求的既有完成方式；这些操作不属于调查 ToolCall 循环。纯程序 workflow 也不虚构模型调用。end 不直接写业务库、发通知或调用父流程完成方法。

仍属首次正式发布前的 `0.1.0`，不升包或 schema 版本、不维护旧调查内部格式兼容层；按原实现身份核对和显式恢复合同处理旧会话。共同 spec、语言实现约束和 README 映射已同步。
