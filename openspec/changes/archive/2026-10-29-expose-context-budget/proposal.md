# 暴露单次模型请求的上下文预算估值

## Why

对应 SDK 需求清单第 7 项：仅有实际 prompt/completion usage，调用方无法得知当前模型窗口、输出预留和剩余输入空间，因而不能显示真实请求预算；应用只能写死默认窗口。

前置：现有 provider/model identity、单次请求冻结和 context-budget 估算合同。本 change 可独立于 activity、rebind、reasoning 及 metadata/deletion 推进。最小范围是为具体冻结请求只读暴露窗口/估值/预留/余量，不改估算策略、不把累计 usage 当成上下文窗口。

## What Changes

- 按该 request 实际 provider/model 与 frozen payload 暴露 context window、输入估值、输出预留、headroom 和剩余输入 tokens。
- 明确估值是预算估算，不是 provider usage 或精确 tokenizer 计数。
- 只读、不发模型请求、不累加历史 usage；无可用模型窗口信息时如实表示未知。

## Capabilities

### Modified Capabilities

- `tool-conversations`：请求检查点可查询其实际上下文预算投影。
- `session-service`：只读查询按 requestRef 定位并遵循现有授权。

## Impact

扩展 SDK 只读视图，不新增持久统计账本或 schema。首次正式发布前保持 0.1.0。部署配置中声明的模型窗口仍是来源，不声称 endpoint 实时发现能力。
