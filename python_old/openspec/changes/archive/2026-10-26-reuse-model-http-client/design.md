# 协议实例拥有 aiohttp Session

`ChatCompletions` 在首次 stream 派发时创建 ClientSession，后续 stream 复用连接池；实例只能在所属事件循环使用。headers 与 secret 始终作为单次 post 参数；关闭 cookie 存储，避免长寿命 session 引入原来不存在的跨请求认证状态。请求及响应使用 aiohttp 异步上下文，取消、协议错误或 HTTP 错误仍退出响应上下文。

使用 `TCPConnector(limit=0)`，避免共享池默认 100 个连接的上限在 core 可配置容量之外增加另一层等待。请求许可、等待名额和期限仍只由现有 core 管理，不新增配置。101 个并发请求由本地服务 gate 全部到达后再放行，验证不会卡在 100 个连接。

协议 close 是幂等异步操作；关闭开始后不能再次派发。AgentServer 用 `protocol is None` 确定所有权，先取消并清理所有 session 的执行任务和 Journal，再关闭默认协议；注入对象不被自动关闭。直接使用协议的宿主也先取消或关闭 stream 消费，再关闭客户端；ClientSession.close 释放池，不承担任意消费者任务的抢占。core 已有共享 close Task，协议关闭错误不能跳过数据卷释放或遮蔽先发生的清理失败。

不增加共享请求 headers、不使用 provider SDK 的隐含重试，也不在 transport 中新增 attempt。通过本地 aiohttp 服务按 transport 身份验证复用，分别模拟不同 Bearer/X-API-Key、Set-Cookie、错误响应、取消中流和活动请求期间关闭。
