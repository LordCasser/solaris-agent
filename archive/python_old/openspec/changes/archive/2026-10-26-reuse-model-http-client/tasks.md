## 1. Python 实现

- [x] ChatCompletions 懒创建并复用 ClientSession，增加显式关闭和关闭后派发检查。
- [x] AgentServer 关闭自建协议，注入协议保留宿主所有权，维持共享 close 清理结果。
- [x] 更新实现规格、开发指南和架构说明。

## 2. Python 对抗性验证

- [x] 本地 keep-alive 服务证明复用连接，逐请求凭证不串用、cookie 不串用。
- [x] 101 请求 gate 验证连接池不引入默认 100 总连接限制，容量由 core 现有许可管理。
- [x] HTTP 错误、无效流和取消后释放响应，后续请求可完成且不重发。
- [x] 真实 core.close 先停止活动 HTTP 流后关闭默认池；并发 core close、session/protocol 清理失败及注入协议所有权。
- [x] 运行 targeted、Python 全量及 OpenSpec strict，记录命令和结果。

2026-10-26：`python/.venv/bin/python -m pytest -q python/tests/test_protocol.py python/tests/test_protocol_lifecycle.py python/tests/test_audit_definition.py python/tests/test_journal.py python/tests/test_process_durability.py` 为 26 passed，Python 全量 91 passed。语言目录 OpenSpec strict 4 项通过。本地 aiohttp 服务验证连接与请求次数，未连接真实 provider。ClientSession.close 本身不承诺结束任意消费任务；测试验证实际 core 的先停任务再关池顺序，没有新增响应注册表。
