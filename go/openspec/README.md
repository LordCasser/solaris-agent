# Go 原生运行时 OpenSpec

本目录定义 Solaris Agent Go SDK（`github.com/LordCasser/solaris-agent/go/v2`，Go `>= 1.24`）的原生实现约束，链接根 [openspec/](../../openspec/README.md) 中的 12 份共同合同与治理合同，不复制共同行为条款。

- [specs/native-runtime/spec.md](specs/native-runtime/spec.md)：Go SDK 公开包边界、`go/internal/` 严格 6 层无环 DAG、并发锁序、跨平台存储锁、三协议流式传输与可选 `go/mcp` 子模块规范。

校验命令：

```sh
cd go && openspec validate --all --strict --no-interactive
```
