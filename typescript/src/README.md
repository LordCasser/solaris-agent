# `src/` — TypeScript SDK 源码根

本目录是 `solaris-agent` TypeScript 包的源码根目录。对外公开的唯一入口为 [index.ts](index.ts)（编译后对应 `dist/src/index.js` 与 `dist/src/index.d.ts`）；内部模块之间通过显式相对路径直接导入，不设中间 Barrel 文件。

## 架构位置与分层依赖

源码按单向依赖组织，自上而下依次为：

1. **声明与错误层**：[definitions/](definitions/README.md)（通道、模型、工具与配置声明）与 [errors/](errors/README.md)（结构化错误契约）。
2. **宿主装配与会话边界层**：[server/](server/README.md)（跨会话服务宿主与卷锁管理）→ [session/](session/README.md)（单会话状态机、三态授权、取消与恢复协调）。
3. **核心执行组合层**：[core/](core/README.md)（组织 [execution/](core/execution/README.md)、[conversation/](core/conversation/README.md)、[context/](core/context/README.md)、[model/](core/model/README.md)、[tool/](core/tool/README.md)、[surface/](core/surface/README.md) 与 [prompts/](core/prompts/README.md)）。
4. **存储、记录语义与协议层**：[records/](records/README.md)（持久记录结构与重放校验）、[storage/](storage/README.md)（JSONL `Journal`、响应去重与 `VolumeLock`）、[llm/](llm/README.md)（Chat Completions 协议适配）。
5. **共享基础函数层**：[util/](util/README.md)（JSON 深拷贝与规范化、UUID、可注入时钟）。

## 文件与子模块说明

- [index.ts](index.ts)：包根唯一导出入口：
  - **值导出**：`createAgentServer`、`defineGenerationChannel`、`defineInteractiveChannel`、`defineLoopChannel`、`defineWorkflowChannel`、`defineTool`、`defineMcpTools`、`McpToolSource`、`ServiceError`、`ModelError`。
  - **类型导出**：`AgentServerHandle`、`SessionHandle`、`SubmissionHandle`、`CompactRequest`、`CompactReceipt`、`WorkflowContext`、`SubmitMode`、`SubmitOptions`、`Submitter`、`McpSubmitterAttestation`、`McpSubmitterClaims`、`UsageQuery`、`UsageView`、`ActivityQuery`、`ActivityView`。`recheckMcpDispatch` 只留在 `core/tool/mcp.ts`，不进入包入口。
  - 内部实现类（如 `AgentServer`、`Session`、`Submission`、`WorkflowInvocation`）及其私有属性（`journal`、内部登记表等）不在公开句柄类型上暴露；包根在顶层不静态导入可选 peer `@modelcontextprotocol/sdk`。

| 子目录 | 职责概要 |
|---|---|
| [definitions/](definitions/README.md) | 通道、模型服务商、工具、委派与会话配置选项的声明工厂及静态校验 |
| [errors/](errors/README.md) | `ServiceError` 与 `ModelError` 错误类及稳定错误码边界 |
| [server/](server/README.md) | `createAgentServer` 装配、实现指纹计算、会话句柄注册表与数据卷锁生命周期 |
| [session/](session/README.md) | 单会话接纳、三态授权、停止优先级、显式恢复、时间线 `rewind`、显式 `rebind`、观察流与只读视图入口 |
| [core/](core/README.md) | 模型上下文、对话轮次、工具批次、受监督委派与表面视图的组合层 |
| [records/](records/README.md) | 已提交 JSONL 记录的语义结构、重放校验与派生索引算法 |
| [storage/](storage/README.md) | `node:sqlite` 卷锁、JSONL `Journal` 追加与尾修、响应正文去重与按需派生发布索引 |
| [llm/](llm/README.md) | 单次 Chat Completions 流式请求发送、SSE 解码、双上限控制与错误分类 |
| [util/](util/README.md) | JSON 可持久化判定与深拷贝、规范化序列化、UUID 与可注入时钟 |
