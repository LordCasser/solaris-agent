# `mcp/` — 可选 Go stdio MCP 客户端子模块 (`package solarismcp`)

本目录是 Solaris Go SDK 的独立可选 Go 子模块（`github.com/LordCasser/solaris-agent/go/mcp/v2`），用于在宿主需要接入外部 stdio Model Context Protocol (MCP) 工具服务器时按需引入官方 [`github.com/modelcontextprotocol/go-sdk`](https://github.com/modelcontextprotocol/go-sdk)（`v1.4.0`）。

## 架构位置与职责边界

- **严格零内部依赖**：本子模块仅导入公开根包 [`github.com/LordCasser/solaris-agent/go/v2`](../README.md)（`package solarisagent`）、官方 `github.com/modelcontextprotocol/go-sdk/mcp` 与 Go 标准库，严禁导入 `go/internal/...`（由 [`internal/dag_test.go`](../internal/dag_test.go) 自动化守卫）。
- **核心隔离**：核心模块 `go/go.mod` 不包含任何 MCP SDK 依赖；未配置 `Connection` 且未注入 `Connector` 的 `MCPToolSource` 在 `CreateAgentServer` 中返回 `400 unsupported-capability { capability: "mcp" }`。
- **有界关闭与防孤儿进程**：`MCPConnection.Close` 强制执行有界优雅退出（默认 `250ms`）并在超时或上下文取消时立即强杀子进程，防止残留孤儿进程。

## 当前具备的功能

- `StdioServerConfig`、`ConnectStdio` 与实现 `solarisagent.MCPClient` 的 `MCPConnection`（自动分页发现全部远端工具、调用远端工具与幂等有界关闭）。
- 实现 `solarisagent.MCPConnector` 的 `StdioConnector`，可直接注入 `solarisagent.MCPToolSourceOptions.Connector` 并交由 `AgentServer` 统一管理连接与关闭生命周期。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [stdio.go](stdio.go) | `StdioServerConfig`、`StdioConnector`、`ConnectStdio`、`MCPConnection`（实现 `solarisagent.MCPClient`/`MCPConnector`）与默认 250ms 有界强杀关闭 |
| [stdio_test.go](stdio_test.go) | 基于 `os.Args[0]` 自包含真实 stdio MCP 子进程测试：工具列表/调用/错误透传、抗 `SIGTERM` 子进程有界强杀，以及与 `solarisagent.CreateAgentServer` 的端到端集成验证 |
