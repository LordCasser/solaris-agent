# `solaris_agent/` — Python SDK 包根

本目录是 `solaris-agent` Python SDK 的包根目录，通过 [`__init__.py`](__init__.py) 聚合导出公开 API，并按职责分层组织内部子包。

## 架构位置与分层依赖

包内子模块遵循严格的单向依赖关系：

1. **声明与错误层**：[definitions/](definitions/README.md)（通道、模型、工具与配置声明）与 [errors/](errors/README.md)（结构化错误契约）。
2. **宿主装配与会话边界层**：[server/](server/README.md)（跨会话服务宿主与卷锁管理）→ [session/](session/README.md)（单会话状态机、三态授权、取消、恢复、分叉与查询入口）。
3. **核心执行组合层**：[core/](core/README.md)（组织 [execution/](core/execution/README.md)、[conversation/](core/conversation/README.md)、[context/](core/context/README.md)、[model/](core/model/README.md)、[tool/](core/tool/README.md)、[surface/](core/surface/README.md) 与 [prompts/](core/prompts/README.md)）。
4. **存储、记录语义与协议层**：[records/](records/README.md)（持久记录结构与重放校验）、[storage/](storage/README.md)（JSONL `Journal`、响应去重与 `VolumeLock`）、[llm/](llm/README.md)（Chat Completions 协议适配）。
5. **共享基础函数层**：[util/](util/README.md)（JSON 深拷贝、UUID、可注入时钟与错误码状态表）。

## 文件与子包说明

- [`__init__.py`](__init__.py)：包根唯一导出入口，`__all__` 固定导出 10 个公开名字：`create_agent_server`、`define_generation_channel`、`define_interactive_channel`、`define_loop_channel`、`define_workflow_channel`、`define_tool`、`define_mcp_tools`、`WorkflowContext`、`ServiceError`、`ModelError`。

| 子包目录 | 职责概要 |
|---|---|
| [definitions/](definitions/README.md) | 四类通道、模型服务商、本机/MCP 工具、委派拓扑与会话配置选项的声明工厂及静态校验 |
| [errors/](errors/README.md) | `ServiceError` 与 `ModelError` 异常类及稳定错误码边界 |
| [server/](server/README.md) | `create_agent_server` 装配、实现指纹计算、会话句柄注册表、MCP 刷新与数据卷锁生命周期 |
| [session/](session/README.md) | 单会话接纳、三态授权、停止优先级、显式恢复、时间线 `rewind`、显式 `rebind`、观察流与只读视图入口 |
| [core/](core/README.md) | 模型上下文、对话轮次、工具批次、受监督委派与表面视图的组合层 |
| [records/](records/README.md) | 已提交 JSONL 记录的语义结构、重放校验与派生索引算法 |
| [storage/](storage/README.md) | 操作系统卷锁、JSONL `Journal` 追加与尾修、响应正文去重与 `<stem>.index/` 派生发布索引 |
| [llm/](llm/README.md) | 单次 Chat Completions 流式请求发送、SSE 解码、双字节上限控制与错误分类 |
| [util/](util/README.md) | JSON 深拷贝、UUID、可注入时钟 `SystemClock` 与公开错误码状态表 `ERROR_STATUS` |
