# 复用 Python 模型 HTTP 连接

## Why

默认 ChatCompletions 每个 attempt 新建并关闭 aiohttp ClientSession，丢失连接池与 keep-alive，资源生命周期与 AgentServer 脱节。

## What Changes

默认协议按实例复用懒创建 ClientSession，提供显式关闭；AgentServer 只拥有并关闭自己创建的默认协议，注入协议由宿主拥有。BYOK 和 headers 逐请求提供，不写入共享 session 默认配置。attempt、冻结 payload、授权、次数与 deadline 继续由 core 管理。

## Impact

仅改变 Python 内部资源管理，保持每次 stream 单次 POST。验证凭证隔离、HTTP 失败与取消释放响应、并发 close 和注入对象所有权。不迁移 ASGI，不添加官方 SDK 或新依赖。
