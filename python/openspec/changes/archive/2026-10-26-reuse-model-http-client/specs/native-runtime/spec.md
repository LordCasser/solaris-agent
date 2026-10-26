## ADDED Requirements

### Requirement: 模型 HTTP 客户端有明确所有者

Python 默认 ChatCompletions SHALL 在实例内复用 aiohttp ClientSession，逐请求提供凭证与 headers，响应在成功、失败及取消时释放。派发容量 SHALL 由 core 现有许可管理，连接池不得添加另一层总并发限制。AgentServer SHALL 在本地执行清理后关闭自建协议，注入协议由宿主关闭。关闭开始后不得通过旧协议重开连接。

#### Scenario: 多请求使用不同凭证
- **WHEN** 同一协议先后或并发处理不同 BYOK 请求
- **THEN** 可复用传输连接，每次只发送自身凭证，不能继承前一请求认证 header 或 cookie

#### Scenario: core 关闭并发与注入协议
- **WHEN** 多个调用同时关闭 core
- **THEN** 等待同一清理结果，自建协议关闭一次；注入协议仍由宿主管理

#### Scenario: core 容量超过 aiohttp 默认连接数
- **WHEN** 当前有效调用数量超过 100 且均已取得 core 许可
- **THEN** 协议可派发全部请求，不在默认连接总上限处另行排队
