## 1. 边界评估与最小提取

- [x] 基于 scoped Atlas 与源码确认 Journal、StoredSession、提交闭包、epoch/invocation、观察和许可的所有权，记录 Atlas 缓存与调用图限制。
- [x] 提取唯一持久记录类型、只读投影、冻结预算与完整性校验；验证没有 core 反向依赖、重复类型或校验表达。
- [x] 逐字比较移动表达式和保留运行分支，保持 SDK、HTTP、JSONL 与停止/恢复行为。

## 2. 对抗性回归与规格

- [x] 提取前后完整回归 182/182，覆盖损坏重放、冻结记录、取消/成功、close/resume、观察权限与工具证据配对。
- [x] `npm run check` 与真实 tarball 消费者 `npm run test:package` 1/1 通过。
- [x] 更新 native-runtime delta、当前实现规格、语言架构与验证证据；严格校验实现规格和本 change。
- [x] 独立源码对抗审查与三语言共同 HTTP/SSE、SIGKILL 验证通过；归档本 change，共同验收明细见根实现矩阵。
