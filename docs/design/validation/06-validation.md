# 6. 跨语言实现约束与对抗性验收矩阵

> **架构状态说明**：本章定义 Solaris Agent 分层运行时架构的三语言（TypeScript、Rust、Python）工程实现边界、增量对齐流程、**全子系统对抗性边界验收矩阵**以及崩溃故障注入测试规范。

## 6.1 核心工程实现准则

1. **原语正交与最小闭环**：SDK 核心聚焦实现 `SessionJournal`、`ConversationRegistry`、`InteractionChannel`、`ReActLoop`、`ToolScheduler`、`ContextManager` 与 `SidebandRunner` 七大紧耦合运行时原语；不塞入业务层身份鉴权系统、具体外部通知协议客户端、分布式作业编排器或特定业务领域的工作流 DSL。
2. **标准库与原生异步优先**：三语言分别采用原生成熟异步底座（Node.js >= 24、Rust `tokio`、Python `asyncio`）与官方 MCP 协议栈；一切外部指令输入、HITL 回填载荷、工具参数与模型结构化输出（`outputSchema`）均须经过运行时严格 Schema 校验。
3. **跨语言语义等价、内部结构因地制宜**：凡涉及共同行为与公开契约的演进，先更新根 `openspec/` 契约，再在三语言按各自语言习惯独立落地并通过统一契约对拍脚本验收。

## 6.2 全架构核心机制对抗性验收矩阵

三语言实现必须对以下跨模块并发、对话间合理性、HITL 超时防阻塞、恢复与边界竞争条件建立确定性自动化测试：

| 子系统领域 | 对抗性测试场景与竞争条件 | 必须满足的可观察不变量 |
|---|---|---|
| **正交指令事务（`Directive`）** | 传入不同顺序的 `BehaviorItem[]`、同一标量维度传入冲突项，或在流式生成中提交目标模型不支持该 `effort` / 超出 `birthTools` 的 `interrupt` | 无序槽归约产出逐字节一致配置；冲突项报 `400 conflicting-behaviors`；联合预检失败时保持在途生成流与日志 **0 副作用** |
| **对话注册表与拓扑合理性（`ConversationRegistry`）** | 子对话完成首轮回到 `Idle` 后再次派生新子对话；构造自环、等待图成环、深度越界、`birthTools` 串改的 `reparent`；或子对话尝试调用 `conversation_cancel` 取消父对话/兄弟对话 | 回到 `Idle` 即刻释放 `maxActiveChildren` 槽位；四重预检拦截非法 `reparent`，合法迁移后立即唤醒旧父对话等待；越级取消被拦截并返回 `invalid-hierarchy-cancel` |
| **统一 HITL 待回复队列与超时回退（`InteractionChannel`）** | 推送/多次调用 `listPending()` 后模拟宿主网络失败未调 `resolve`；重连 `subscribe(replayPending)`；`allowAskUser: false` vs `true`；`ask_user` 与 `tool_approval` 分别到达超时窗口未回复 | **非阅后即焚**：读取与推送不消费记录，未成功 `resolve` 落盘前消息持续保持 `pending` 并支持重连首帧重放；同载荷重复 `resolve` 幂等成功；`allowAskUser: false` 零工具与提示词注入；`ask_user` 超时返回用户未回复提示不崩本轮；`tool_approval` 超时自动拒绝并使工具调用失败 |
| **轮次交付门控（`CompletionPolicy`）** | `strict` 模式下模型输出纯文本，或调用 `submit_turn_output` 未通过宿主 `validate` 校验 | 纯文本自动触发纠正提示；`validate` 未通过时原位写入错误 `role: 'tool'` 回执，在同一对话内命中前缀缓存自愈修正 |
| **旁路采样（`conversation.sideband`）** | 前台处于 `Sampling` 流式吐字时并发发起多次 `conversation_ask` 与后台压缩；或采样中途遭遇 Schema 校验失败 / 对话关闭 | 旁路请求保留锁定 `tools` 并设 `tool_choice: 'none'`（零前缀缓存击穿）；异常不进入 `onComplete` 且零脏写；连续旁路实时叠加读取 `stagedBackfills` |
| **跨对话协同与全源唤醒** | 向处于 `Idle`、`Active`、`Paused`、`Closed` 的对话分别调用 `conversation_send`；主对话停在 `observe(wait=true)` 期间宿主发送外部 `steer` | `Idle` 自动入箱按需唤醒（彻底无静默丢信），`Closed` 明确报 `target-closed`；外部 `steer` `0ms` 唤醒挂起中的 `observe`；交互记录均回插为 `synthetic: true` 成对工具记录且推理模型补齐 `reasoning_content: ""` |
| **依赖等待图防死锁（`DependencyWaitGraph`）** | 构造自等待、子对话等待祖先、两个或三个兄弟对话循环互等 | 在 `BatchAdmit` 准入时即同步检测有向环并返回 `wait-deadlock` 工具错误，不产生永久挂死 |
| **上下文区间压缩（`ContextManager`）** | 压缩模型返回拆散工具配对或漏覆盖单元的区间；压缩 `sideband` 运行期间前台并发追加多轮新工具消息；慢返回的旧快照压缩晚于新压缩完成 | 闭合 `ContextUnit` 物理杜绝拆散配对；非完备划分被拒绝；`snapshotSeq` 单调校验丢弃过期视图；`BoundaryCommit` 无锁拼接 `CompactionView(<= snapshotSeq) + RawTail(> snapshotSeq)` |
| **五轨异步调度与异常抢占** | 并发槽 `1..N` 全被慢工具占满时调用 `ask_user`、`conversation_spawn` 或 `observe(wait=true)`；`CompletionGate` 等排空期间某后台工具报错或审批超时失败 | 内置控制与挂起工具走 0 槽位旁路直通（绝不误发 `queued` 占位回执）；后台报错或审批超时失败立即抢占退回 `BoundaryCommit` 驱动模型补救 |
| **分层配额与树状时间线** | `persistent` 对话连续执行数十轮并配合异步压缩运行；空闲时从 `SafePoint` 执行 `rewind` 切向新分支 | 每轮回到 `Idle` 重置单轮软配额，不发生累计次数误杀；新分支仅继承截点前已提交的对话注册表拓扑与 `CompactionView` |

## 6.3 进程级故障注入与打包消费验证

1. **真实子进程 `SIGKILL` 崩溃恢复验证**：在指令刚落盘、流式吐字中途、工具 `dispatchStarted` 刚写入、证据附件刚落盘、**`InteractionChannel` 待决单等待中（含停机跨越 `expiresAt` 与未跨越两种情形）**以及后台压缩视图刚提交等关键切面直接发送 `SIGKILL`，重启后验证日志半行安全截除、已过期交互单自动按默认超时策略生成回执、未过期交互单恢复队列 `listPending()` 可继续消费，以及非幂等已派发工具确定性收敛为 `result-unknown`。
2. **日志损坏与派生索引回退验证**：人为注入中间行损坏、跳号与派生读索引摘要失配，验证中间损坏报 `503 corrupt-session` 熔断，派生索引失配自动无损回退全量重放。
3. **源码树外分发包消费验证**：使用 `npm pack`、`uv build --wheel` 与 `cargo package` 构建真实分发包，在隔离临时目录安装运行测试套件，确保内置提示词模板与类型定义完整随包交付。
