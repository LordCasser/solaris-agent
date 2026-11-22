# `examples/` — Python HTTP/SSE 参考交付层

Solaris Agent 核心包只提供进程内原生 API（装配通道、管理会话、提交输入、观察事件、取消与恢复）。对外暴露的 HTTP 路由、SSE 编码、身份认证与端口监听由宿主服务自行包装。

本目录下的 [http_server.py](http_server.py) 是使用 Python 标准库与 `asyncio` 编写的**参考交付层**，用于演示如何将 `solaris_agent` 公开 API 映射为标准 HTTP/SSE 服务，并供跨语言契约脚本 `scripts/check-http-contract.py` 对拍验证。它不随 wheel 分发，也不属于 SDK 公开导出面，接入方可直接复制并按自身业务网关或 ASGI 框架（如 FastAPI、Starlette）修改。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [http_server.py](http_server.py) | 基于 Python 标准库与 `asyncio` 将 `create_agent_server` 公开接口包装为 HTTP/SSE 服务，包含 Bearer Token 鉴权、启动时数据卷扫描显式恢复以及 `SIGINT`/`SIGTERM` 优雅关闭 |
| `README.md` | 参考交付层的启动方式、环境变量、路由映射与契约验证说明 |

## 启动方式

运行参考服务需在虚拟环境中安装 `aiohttp`（供 SDK 默认的 `ChatCompletions` 传输使用）：

```sh
python/.venv/bin/python python/examples/http_server.py
```

支持通过以下环境变量配置运行参数：

| 环境变量 | 是否必填 | 默认值 | 含义 |
|---|---|---|---|
| `SOLARIS_API_TOKEN` | 是 | — | 调用方 Bearer Token |
| `SOLARIS_LLM_KEY` | 是 | — | 由 `resolve_credential` 提供给 SDK 的模型服务商密钥 |
| `SOLARIS_ENDPOINT` | 是 | — | Chat Completions 服务根地址（如 `https://api.example.com/v1`） |
| `SOLARIS_MODEL` | 是 | — | 模型标识，装配为 `primary/<model>` |
| `SOLARIS_CONTEXT_TOKENS` | 是 | — | 模型上下文窗口大小 |
| `SOLARIS_MAX_OUTPUT_TOKENS` | 是 | — | 单次采样最大输出 Token 数 |
| `SOLARIS_DATA_DIR` | 否 | `data` | 会话数据卷目录 |
| `HOST` | 否 | `127.0.0.1` | 监听地址 |
| `PORT` | 否 | `3000` | 监听端口 |

使用独立数据目录并设置 `SOLARIS_INTERACTIVE=1` 可将 `text` 装配为 interactive，实测手动压缩及同轮原位打断；`POST .../inputs` 接收 `mode="interrupt"`、`branchId` 与 `turnId`，输入查询返回原轮归属与投递状态。默认装配 generation。

## 路由与 SDK 原生接口映射

参考服务装配了一个名为 `text` 的 `generation` 通道。所有响应均携带 `Cache-Control: no-store`：

| HTTP 方法 | 路径 | 响应状态与行为 | 对应 SDK 原生调用 |
|---|---|---|---|
| `GET` | `/channels/:channel/sessions` | `200`：返回 `{items, nextCursor}` | `AgentServer.list_sessions(channel, principal)` |
| `PUT` | `/channels/:channel/sessions/:id` | 首次创建返回 `201` + `Location`；同 ID 幂等返回 `200` | `AgentServer.open_session` 探针后调用 `create_session` |
| `GET` | `/channels/:channel/sessions/:id` | `200`：返回会话视图（补齐 `active` 与 `cancelRequested`） | `AgentServer.open_session` + `Session.view()` |
| `DELETE` | `/channels/:channel/sessions/:id` | 静止删除返回 `204`；忙碌会话返回 `409 session-busy` | `AgentServer.delete_session(channel, session_id)` |
| `POST` | `/channels/:channel/sessions/:id/inputs` | 首次接纳返回 `202` + `Location`；同 `requestId` 重提返回 `200` | `Session.find_input` 判重后调用 `Session.submit` |
| `GET` | `.../inputs/:requestId` | `200`：返回输入视图（终态附 `output` 或仅含 `code` 的 `error`） | `Session.find_input(request_id)` |
| `GET` | `.../inputs/:requestId/events` | `200 text/event-stream`：首帧 `snapshot`，终态 `result` 后关流 | `Session.watch(request_id=...)` |
| `GET` | `.../usage[?requestId=&investigationRef=]` | `200`：返回五项 Token 与缓存统计视图 | `Session.usage(request_id=..., investigation_ref=...)` |
| `POST` | `.../cancellations` | `200`：持久化取消决定并等待有限收尾 | `Session.cancel()` |
| `GET` / `POST` | `.../safe-points`、`.../rewinds` | `generation` 不支持分叉，返回 `400 unsupported-capability` | `Session.safe_points()` / `Session.rewind(...)` |

## 启动恢复与契约验证

服务启动监听端口前，先枚举数据卷中的会话逐个 `open_session`，再调用一次 `await server.recover()` 收尾崩溃遗留的未决工作；收到 `SIGINT`/`SIGTERM` 时停止监听并调用 `await server.close()` 释放卷锁。

可通过仓库根目录的跨语言 HTTP 契约脚本验证本参考实现：

```sh
python/.venv/bin/python scripts/check-http-contract.py python
```
