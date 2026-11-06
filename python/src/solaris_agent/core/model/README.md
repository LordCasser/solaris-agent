# model:模型请求生命周期

**用途**:固定一次逻辑模型操作的归属、用途、模型、payload 与预算(request),记录真实调用尝试与用量(attempt),执行资格、许可、凭证、流消费与有限重试(sample)。

**架构位置与职责边界**:重试不换逻辑 request、不刷新原期限;协议只发送一次,禁止隐藏重发绕过 attempt 计量;凭证解析失败进入 blocked。职责详情见 [arch_example/core/model](../../../../../arch_example/core/model/README.md)。

**当前功能**:已实现最小子集——`build_request` 冻结 request 记录(目录 model 身份、wireModel、maxOutputTokens、两轴执行归属 `origin`(执行类)/`purpose`(采样角色)与 `owner`、messages、frozenAt,interactive 声明工具时另冻结 `tools` schema 列表)并返回唯一引用;`origin` 与 `purpose` 相互独立(同一次执行类下可以是主回答、压缩摘要或内部 ask),各自由调用方按本次采样给出,本层不做取值集校验也不从一轴推导另一轴;声明 `sampling.maxOutputTokens` 时取它与目录模型上限的较小值,采样声明不会抬高模型输出上限;冻结的工具 schema 即该请求的工具面,模型伪造未提供的工具调用不得执行。`exceeds_context` 是派发前的最小预算检查:目录模型声明 `contextTokens` 时,以 wire 输入(含工具 schema)序列化后 UTF-8 字节数除以 3 向上取整估算输入,加上请求的输出预留,达到或超过窗口即判定超限(调用方按 failed/`context-budget` 收尾);未声明窗口的模型不检查,余量与 usage 校正留待后续特性(会话轮次的阻塞压缩已在 `core/execution/compaction.py` 落地,它复用同一估算与判定)。`pending_attempt`/`succeeded_attempt`/`failed_attempt`/`stopped_unknown_attempt` 构造持久 attempt 记录:执行层在发送前先登记 `pending`(含 number/startedAt),终态记录以同一 journal id 覆盖并补全 startedAt、正文/stop 或 error code;成功 attempt 携带 `toolCalls` 原始事实(供重放核对;P0-C:参数序列化 >64KB 时替换为与 call 侧同 digest 的 `{"argumentsRef":…}` 标记串,全文唯一存放处是 artifact 文件),取消/关闭等不到结算时以 failed/`stop-unknown` 补全,进程崩溃则留下 `pending` 作为"已派发但无观测结果"的事实。`run_attempt` 用冻结 payload(含 tools)经注入协议发送恰好一次并取 result 事件:delta 事件不读,usage 事件折叠为**累计快照**——`usage` 按字段覆盖、省略字段保留,该事件的 `finalFields` 并入同一 attempt 的确认集合(同一名字只计一次,缺省或不带 `finalFields` 的事件不清除既有确认);折叠结果随 result 事件返回,`succeeded_attempt` 把它与 `usage` 写进同一记录(空集合不写字段,缺省即"本事件没有新增确认")。确认只来自协议事件:result 的正文/stop、字段齐全或 HTTP 成功都不推断最终值。**失败/取消/截断的 attempt 仍保留已观测计量**(usage-statistics `原 attempt 是唯一统计事实`):观测快照属于 attempt 而非 `_consume` 这一次迭代,所以流提前结束时已报告的字段仍在调用方手里——`run_attempt` 把终止它的异常带上该快照(错误对象类型与字段不变,快照在失败瞬间复制,被放弃的流无法再延长已产出的记录),`failed_attempt(code, started_at, cause)` 从 cause 取回并按与成功路径同一规则折叠:有观测才写 `usage` 键、`finalFields` 非空才写(失败不新增确认,也不撤回事件已确认的字段——spec「输出断流但输入已确认 → 保留其最终确认」)。一次跑了大半才被取消的调用因此仍计入 observed;`stopped_unknown_attempt` 原样透传 pending 记录里已有的 usage/finalFields。等待可由输入的绝对期限有界:传入 `deadline_at` 时用 `asyncio.wait_for` 等剩余秒数,到期抛 `TimeoutError` 并协作取消在途流;调用方取消(`asyncio.CancelledError`)同样不被吞掉,停止决定因此能立即结束 attempt。凭证解析、授权与期限起算/派发前检查在 session 执行层。跨字段约束不在本层判定(wire 层原样转录协议所报,累计折叠按上述规则)。A15-P 的已知缺口:`core/conversation/delegation/message.py`(ask 采样)与 `session.record_stop_unknown`(cancelled/stop-unknown)两条路径仍不传观测(master 仍丢弃失败 attempt 的计量),待各自 owner 释放后接线。

**S7 调用方资格端口**：`run_attempt(..., qualify=None)` 可接受调查、其 child、直接请求及摘要/ask 所捕获的原 invocation 检查。检查放在 `_consume` 内、原 `seconds_until` 时钟读取和 `wait_for` 调度之后，紧邻实际 `protocol.stream`；回调关闭后不得首次派发。模型层不保存 invocation 状态、不另建取消机制；pending attempt 仍先登记，未能派发或迟到的旧调用由 Session 依原身份有限收尾。主 turn、普通 child 与 generation 缺省调用不受该端口限制，usage/finalFields 的原折叠规则保持。

**文件**

- `__init__.py`:包入口,再导出 request/attempt 函数。
- `request.py`:冻结 request 记录构造与引用生成(采样上限取较小值、`origin`/`purpose`/`owner` 归属字段由执行层给出后原样写入)、派发前最小上下文预算判定。
- `attempt.py`:单次协议发送、实际 stream 前的调用方可选资格检查、期限有界等待、结果事件校验、usage 事件折叠(累计快照与确认并集)、失败观测随异常传递(`_carry`/`_observation`),以及 pending/成功/失败/stop-unknown attempt 记录构造(成功与失败记录均携带 `usage` 与非空 `finalFields`)。

**共同合同**:[根 openspec](../../../../../openspec/) · [usage-statistics](../../../../../openspec/specs/usage-statistics/spec.md) · [generation-channel](../../../../../openspec/specs/generation-channel/spec.md)(最小预算校验已实现;估算校正与可配置余量未实现,会话阻塞压缩由 execution 编排)
