## 1. 接纳与对话

- [x] 1.1 核对 P1 对话、工具和收尾验收完成，重新核对所依赖的规格与阶段边界；不把 W-05 或其他 P2 特性设为前置条件。
- [x] 1.2 实现 interactive 装配、唯一主 conversation、多 turn 和能力投影；核对实际后续模型请求使用原锁定配置和获准历史，拒绝未实现的输入模式或控制配置。
- [x] 1.3 实现 followUp 队列、按期限丢弃、成功后启动下一项、停止与队列撤销的同批提交；验证重启不重复纳入。
- [x] 1.4 接通指定 turn 的取消及已有 session 查询，验证迟到取消不影响下一 turn、当前权限仍生效。

## 2. 公开消息与观察

- [x] 2.1 实现按输入 watch、snapshot、delta 和 partial 清空，验证工具消息持久保存与临时正文交接。
- [x] 2.2 实现按 untilCommit 固定的 messages 分页、稳定消息 ID 与日志位置；不另存聊天数据库。
- [x] 2.3 用最小 API 客户端验证当前正文连接选择、进入 included 后重订阅、补历史和切换账号清理。

## 3. 故障验收

- [x] 3.1 控制终态、下一 turn、GET 回执、分页和 SSE 的先后顺序，验证不丢消息、不回退状态、不混入旧 partial。
- [x] 3.2 验证慢连接、断连、队列超时及失败后的 discarded；重启后检查成功/取消收尾后的实际上下文、历史来源失权时不删正文继续、无输入不续轮、未实现 W-05 时预算失败，复用真实 JSONL 故障测试。
- [x] 3.3 核对 I-01、I-02 及场景，回归受影响的生成/流程单次输入限制和公共权限、恢复路径；明确 UI 和真实业务接入尚未完成，实现验收后再归档。

实现与技术验收完成。Node.js 26.12.0 本地及 Node.js 24 Docker 均通过 127 项测试，非 root 镜像离线完成两轮对话及历史重开。P2 的证据见 [交互测试](../../../../typescript/test/interactive.test.ts)、[HTTP 测试](../../../../typescript/test/interactive-http.test.ts)、[最小客户端验证](../../../../typescript/test/interactive-client.test.ts)和 [SIGKILL 恢复测试](../../../../typescript/test/interactive-recovery.test.ts)。P0/P1 回归同时通过；没有将 fixture 视为真实业务或 UI/IAM 验收。
