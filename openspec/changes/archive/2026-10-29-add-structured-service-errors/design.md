# 设计

错误 `code` 保持机器识别身份，`message` 保持简短人类说明，`details` 承载本次失败可公开的有限定位事实。details 是错误结果的一部分，随原有错误持久事实和结果投影生成；不单独写账本，不从日志回填，也不要求每种错误都提供 details。

SDK 原生异常、HTTP 响应、SSE 终态和 session 历史读取复用同一错误投影。拒绝发生在接纳前时由 SDK/HTTP 错误通路返回；已接纳工作失败时由持久结果投影和 SSE result 返回。序列化不得让某一传输漏掉 details。

每个错误点只加入足以说明判定对象的信息，例如 conversationId、target、source 工具名或已声明的上限值；不返回工具参数/结果正文、credential、私有配置、文件路径或未授权资源存在性。details 的语义由错误所属 capability 定义，避免建立通用诊断查询服务。

实现分别遵循 [TypeScript runtime/API 文档](../../../../typescript/docs/README.md)、[Python 开发与验证文档](../../../../python/docs/README.md)和 [Rust API/开发文档](../../../../rust/docs/README.md)。
