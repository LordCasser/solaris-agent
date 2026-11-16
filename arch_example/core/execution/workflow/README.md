# Workflow

## 职责

- workflow 是宿主程序控制的一次性流程。
- session 保存外部 submission 和检查点。
- 本目录定义如何恢复 `advance`、读取已保存调用及采用下一检查点。
- core sampler、conversation 和 tool 执行模型请求及调查。
- 业务状态只有经 `save` 或 `finish` 与当前执行资格同批提交后才成为流程进度或结果。

## 文件

- [`definition.py`](../../../definitions/workflow_channel.py) · [文件设计](../../../definitions/workflow_channel.md)　声明 `initial`、`advance`、可选 `progress` 及输入/输出处理器。
- [`checkpoint.py`](checkpoint.py) · [文件设计](checkpoint.md)　定义 checkpoint 的保存与 finish 边界。
- [`advance.py`](advance.py) · [文件设计](advance.md)　从已提交 checkpoint 运行宿主流程，解析稳定 key 的既有 request/investigate 结果，并调用应用推进回调。
- [`workflow_context.py`](workflow_context.py) · [文件设计](workflow_context.md)　一次 `advance` invocation 的受限上下文及资格。
- [`request.py`](request.py) · [文件设计](request.md)　通过稳定 key 创建或读取一次无工具直接模型请求。
- [`investigate.py`](investigate.py) · [文件设计](investigate.md)　通过稳定 key 创建或读取独立 conversation 调查，并取得经过本机 `end` 配对的候选。

## 读取与合同

- 父 workflow 按调查引用读取已提交事实时，使用 `tool_facts` 和 `tool_value` 能力，不直接遍历内部日志。
- 合同详见 [workflow-channel](../../../../openspec/specs/workflow-channel/spec.md)、[tool-conversations](../../../../openspec/specs/tool-conversations/spec.md)、[conversation-delegation](../../../../openspec/specs/conversation-delegation/spec.md) 与 [session-service](../../../../openspec/specs/session-service/spec.md)。
- 语言原生上下文接口参见 [TypeScript](../../../../typescript/docs/architecture.md)、[Python](../../../../python/docs/architecture.md)、[Rust](../../../../rust/docs/architecture.md)。

## 关键竞争验证

- 让 `end` 与普通工具同批到达，要求任何外部工具派发前整批识别冲突并为每个已接纳调用保存未执行回执；不能先执行一半再失败。
- 另在候选 `finish` 授权等待期间提交停止，最终状态必须服从先提交的停止，不能由迟到候选覆盖。
- 合同和实现导航：[workflow-channel](../../../../openspec/specs/workflow-channel/spec.md) 的 end 独占/恢复条款、[tool-conversations](../../../../openspec/specs/tool-conversations/spec.md) 的配对与停止、[TypeScript workflow tests](../../../../typescript/test/workflow.test.ts)、[Python workflow audit](../../../../python/tests/test_workflow_audit.py)、[Rust workflow audit](../../../../rust/tests/audit_workflow.rs)。

[上一级模块](../README.md) · [完整文件索引](../../../DIRECTORY.md)

> **公开合同类型注记**:本目录的 WorkflowContext 是使用方 advance 回调面对的公开句柄,虽实现于本目录(推进语义之家),经包根导出;与 Session/Submission 同属句柄家族。
