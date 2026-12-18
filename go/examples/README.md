# `examples/` — Solaris Go SDK 参考交付层示例

本目录存放 Solaris Agent 原生 Go SDK（`github.com/LordCasser/solaris-agent/go/v2`）的非契约参考示例，展示业务宿主如何仅通过公开根包 `package solarisagent` 与 Go 标准库对外装配 HTTP/SSE 服务。

## 架构位置与职责边界

- Solaris Go SDK 核心只交付进程内 SDK；HTTP 路由、鉴权、SSE 编码与端口监听属于应用交付层，不在公开 SDK 契约之内。
- 本目录下所有示例仅导入 Go 标准库与根门面 `github.com/LordCasser/solaris-agent/go/v2`，严格零 `go/internal/...` 导入（受 [../internal/dag_test.go](../internal/dag_test.go) 静态守卫），也不引入任何第三方 HTTP 框架。

## 子目录索引

- [http_server/](http_server/README.md)：基于 Go 1.24 `net/http.ServeMux` 的最小标准库 HTTP/SSE 参考服务端与端到端测试。
