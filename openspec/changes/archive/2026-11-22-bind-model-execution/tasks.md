# Tasks

- [x] TypeScript 通过公开 SDK 验证双 Provider 路由授权、冻结请求冷恢复、别名流上限及技能预算。Node.js 26 全量 2768 项通过，2 项跳过。 [路由恢复](../../../typescript/test/model-binding-recover.test.ts) · [流限额](../../../typescript/test/output-stream-limits.test.ts) · [预算](../../../typescript/test/skill-context-budget.test.ts)
- [x] Python 通过公开 SDK 验证同一合同，覆盖停止、拒绝和恢复。195 个测试文件共 1932 项及 1822 个子测试通过。 [路由](../../../python/tests/test_model_route.py) · [恢复](../../../python/tests/test_model_binding_recover.py) · [流限额](../../../python/tests/test_output_stream_limits.py) · [预算](../../../python/tests/test_skill_context_budget.py)
- [x] Rust 通过公开 SDK 验证同一合同，覆盖停止、拒绝和恢复。默认套件分段运行共 1534 项通过，压缩授权时序修复后复验原失败套件及相关预算和摘要恢复用例。 [路由](../../../rust/tests/gateway_binding.rs) · [恢复](../../../rust/tests/model_binding_recover.rs) · [流限额](../../../rust/tests/output_stream_limits.rs) · [预算](../../../rust/tests/skill_context_budget.rs) · [ask](../../../rust/tests/ask_material_snapshot.rs)
- [x] 在源码目录外消费安装的 npm tarball、wheel 和解包的 `.crate`，回环 HTTP/SSE 测试通过。

路由回环用不同凭证和两个路径区分实际派发对象。漂移验收保留已接纳输入，先打开并观察零请求，再显式恢复观察 `implementation-incompatible` 与零凭证解析；相同引用换值的恢复使用新值。流限额验收交换两个同 wire 条目的声明次序。预算验收让技能正文单独占满窗口，再用短技能确认冻结估值与实际协议输入一致。公开绑定、权限、预算的失败路径以受控数据验证。
