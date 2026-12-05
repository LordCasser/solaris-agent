# `examples/http_server/` — 最小标准库 HTTP/SSE 参考服务端

本目录提供基于 Go 1.24 纯标准库 `net/http` 与公开根包 `package solarisagent` 构建的最小 HTTP/SSE 参考交付层，**不构成 Solaris Go SDK 公开契约**，供业务宿主参考并按需替换为自有路由、鉴权与可观测性组件。

## 架构位置与职责边界

- 位于 `go/examples/` 参考交付层，零 `go/internal/...` 导入（由 [../../internal/dag_test.go](../../internal/dag_test.go) 校验），零外部 HTTP 框架依赖。
- 通过 `NewHandler(srv *solarisagent.AgentServer) http.Handler` 将 `AgentServer` 公开 API 映射为标准 JSON / SSE 接口，将 `*solarisagent.ServiceError` 精确映射为对应 HTTP 状态码与结构化错误体 `{ code, message, details }`。
- `main()` 监听 `SIGINT` / `SIGTERM`，经由 `http.Server.BaseContext` 取消活跃 SSE 订阅并依次执行 `http.Server.Shutdown` 与 `AgentServer.Close` 实现优雅停机。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [main.go](main.go) | `package main` 参考服务端实现，提供 `NewHandler`（Go 1.24 `http.ServeMux` 方法+路径路由、SSE 推送与结构化错误映射）及最小 CLI/优雅停机入口 |
| [main_test.go](main_test.go) | 基于 `httptest.NewServer` 的 `-race` 集成测试，覆盖会话创建、摘要列举、SSE 实时观察、消息提交、锁外检查、在途取消、删除与结构化 `404` 错误映射 |

## 路由与 SDK 映射

| 方法与路径 | 状态码 | 说明 | 对应 SDK 调用 |
| --- | --- | --- | --- |
| `POST /sessions` | `201` | 创建持久化会话并返回 `SessionView` | `AgentServer.CreateSession`、`Session.View` |
| `GET /sessions` | `200` | 返回所有持久化会话的容错摘要 `{"sessions": [...]}` | `AgentServer.ListSessionSummaries` |
| `GET /sessions/{id}` | `200` | 无锁只读检查会话并返回 `InspectorSessionView` | `AgentServer.InspectSession`、`SessionInspector.View` |
| `POST /sessions/{id}/submit` | `202` | 提交 `followUp` 文本指令并返回 `DirectiveResult` | `AgentServer.OpenSession`、`Session.Submit` |
| `GET /sessions/{id}/watch` | `200` | `text/event-stream` SSE 实时观察流（支持 `?conversationId=`） | `AgentServer.OpenSession`、`Session.Watch`、`WatchStream.Events` |
| `POST /sessions/{id}/cancel` | `202` | 取消对话在途工作（保留 `persistent` 对话） | `AgentServer.OpenSession`、`Session.CancelConversation` |
| `DELETE /sessions/{id}` | `204` | 删除静止会话的持久数据 | `AgentServer.DeleteSession` |

## 本地运行与测试

```bash
# 运行测试与静态检查
cd go && GOWORK=off GOTOOLCHAIN=local go test -race -count=1 -v ./examples/http_server
cd go && GOWORK=off GOTOOLCHAIN=local go vet ./examples/...

# 启动参考服务
cd go && SOLARIS_LLM_KEY=sk-... GOWORK=off GOTOOLCHAIN=local \
  go run ./examples/http_server -addr 127.0.0.1:8080 -data-dir ./.solaris-data
```
