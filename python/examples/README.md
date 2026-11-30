# `examples/` 示例交付层

演示如何将进程内 `solaris_agent` Python SDK 包装为最小 HTTP 服务，对外交付会话创建、正交 `Directive` 投递与持久化 HITL 交互决议。

## 文件说明

- `http_server.py`：基于 Python 标准库 `http.server` 与 `asyncio` 的最小参考 HTTP 交付层（使用统一 `define_profile`、`define_tool`、`create_agent_server`）。
