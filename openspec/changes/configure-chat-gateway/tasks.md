# Tasks

- [x] TypeScript 通过 [声明校验](../../../typescript/test/provider-baseurl.test.ts)、[假网关发送](../../../typescript/test/gateway-chat-wire.test.ts) 与既有重定向、取消、SSE 和流字节上限回归。
- [x] Python 通过 [声明校验](../../../python/tests/test_provider_gateway.py)、[假网关发送](../../../python/tests/test_gateway_chat_wire.py) 与既有协议失败和流上限回归。
- [x] Rust 通过 [声明校验](../../../rust/tests/provider_baseurl.rs)、[假网关发送](../../../rust/tests/gateway_chat_wire.rs) 与既有停止、期限及流错误回归。
- [x] TypeScript、[Python](../../../python/tests/test_gateway_binding.py) 和 [Rust](../../../rust/tests/gateway_binding.rs) 的公开冷开与恢复用例核验变更后零发送、原指纹兼容及同凭证引用轮换。 [TypeScript 恢复](../../../typescript/test/gateway-binding.test.ts)
- [x] 以 `npm pack`、`python -m build --wheel`、`cargo package --locked --allow-dirty --no-verify` 分别生成临时测试包。从源码目录外安装或解包构建，仅经公开入口连接同一个 loopback SSE 假网关。三语言各自验证精确 URL 与 `baseUrl` 两条路径、query 解码、认证头、wire model、采样上限及成功终态。使用受控回环 HTTP，未连接真实上游。

扩展回归在最终实现上运行。TypeScript 全量通过 2733 项，跳过 2 项需显式启用的 stdio 测试。Rust 默认特性全量通过 1514 项。Python 全量通过 1881 项及 1822 个子测试，另有一个既有 20 ms 期限用例在并行全量运行时缺少 usage；它和本增量相关 Python 用例单独复跑共 154 项通过。根及三语言 OpenSpec 严格校验、包与共同 schema 版本校验通过。
