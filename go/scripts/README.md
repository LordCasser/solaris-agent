# `scripts/` — Go 模块源码外独立消费校验脚本

本目录存放 Solaris Agent 原生 Go SDK（`github.com/LordCasser/solaris-agent/go/v2`）与可选 MCP 子模块（`github.com/LordCasser/solaris-agent/go/mcp/v2`）的**源码目录外**独立消费验收脚本，用于在完全隔离的临时 Go 模块中验证公开 API 可用性、核心依赖隔离、Go 编译器 `internal/` 强封装与零遗留别名约束。

## 架构位置与职责边界

- 仅作本地与 CI 打包/消费验证工具使用，不构成 Go SDK 公开 API。
- 脚本仅依赖 Python 3 标准库，在仓库目录外通过 `tempfile.TemporaryDirectory(prefix="solaris-go-consumer-")` 创建临时工作区，并以 `GOWORK=off`、`GOTOOLCHAIN=local` 运行全部 Go 命令，确保不泄漏 `go/go.work` 或源码树上下文。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [check-package.py](check-package.py) | 源码外 Go 模块消费自检脚本，依次执行：(1) 核心模块正向端到端运行（`CreateAgentServer`、`CreateSession`、`Conversations().Foreground().Submit`、`WhenIdle`、`Watch`、`InspectSession`、`Close`、冷 `OpenSession` 与 `DeleteSession`，含 `SessionSchemaVersion == 8`、`RecallConfig` 与 5 项 Recall 常量断言）；(2) `go list -m all` 核心依赖隔离断言（不含 `github.com/modelcontextprotocol/go-sdk`）；(3) 提取并编译检查 `go/README.md` 与 `go/README.zh-CN.md` 中全部 ```` ```go ```` Quickstart 代码块（`go vet` + `go build`）；(4) 7 项编译期负向封装与零遗留检查（拒绝导入 `go/v2/internal/storage`、拒绝 `ConversationHandle.Close` / `ConversationRegistry.Close` 与未定义符号 `PostEvent` / `OverrideInherit` / `MaxActiveChildren` / `ModelErrorPurposeRecall`）；(5) 开启 `--mcp` 时在第二套独立临时模块验证 `go/mcp/v2`（`solarismcp.StdioConnector` + `DefineMCPTools` + `CreateAgentServer` 真实 stdio MCP 往返及 `go-sdk` 依赖解析） |

## 运行方式

```bash
# 仅验证核心 Go SDK 模块（含依赖隔离与 6 项编译期负向校验）
python3 go/scripts/check-package.py

# 同时验证核心模块与可选 go/mcp 子模块
python3 go/scripts/check-package.py --mcp
```
