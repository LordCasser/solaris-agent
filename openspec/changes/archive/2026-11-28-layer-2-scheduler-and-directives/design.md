# Layer 2 架构设计：双平面执行引擎、单一自动重叠五车道调度与正交指令事务

## 1. Gall 定律演进边界与单一调度档位收敛决策

Layer 2 严格建立在 Layer 1 的单 `Conversation` 执行边界之上，直接吸收并精简已在 TypeScript 多拓扑基准与真实大模型实测中验证的核心调度机制，消除多套工具批次循环及多档位拆分：
- **彻底取消多档位模式枚举**：实测表明向每个业务工具 Schema 注入 `queue_id` 与 `force_serial` 会增加 $+120\% \sim +220\%$ 的输入 Token 开销并引发宿主字段名冲突，而端到端延迟相比自动并发重叠毫无优势；同时自动重叠在纯串行、等时宽并发、局部快报错与全慢拓扑上均实现零额外轮次与零动态通知，天然涵盖同步批次语义（`maxConcurrentTools = 1` 即严格单槽串行）。因此最终架构收敛为**单一自动重叠调度模型**。
- **`background_task` 按需同源挂载**：普通业务工具并发依靠自动延迟结果投递与 `CompletionGate` 自动排空闭环，默认不挂载任务控制工具；仅当对话启用了长驻后台能力或装配了 `kind: 'service'` 常驻工具时才同源挂载 `background_task`（其中 `wait` 率先验证零槽位 `SuspendWait` 车道，为 Layer 3 的 `conversation_observe(wait=true)` 与 Layer 5 的 `ask_user` 铺平底座）。

## 2. 核心跨语言架构决策

### 2.1 11 相位 `ReActLoop` 与 `BoundaryCommit` 单一写入漏斗
- 控制平面（`ReActLoop`）与执行平面（`ToolScheduler`）异步解耦，后台工具在模型后续流式采样期间可全速并行执行，但其完成回执先进入待交付缓冲并更新 `call:<callRef>` 记录，绝不并发插入活跃消息数组。
- 唯有在每步采样前的 `BoundaryCommit` 相位，驱动器才按确定性固定顺序原子吸收：① 已认领的跨对话来信与外部 `Directive`（`activeBinding` 变更 + 新增 `user` 消息）；② 后台已终结工具的结构化结果交付块与 `<tasks view="active"|"settled"/>` 差量摘要。零状态变动时零动态注入，最大化保护 Prefix KV Cache。

### 2.2 五车道正交分类与 `SuspendWait` 接纳期租约不变量
每批模型工具调用保持业务工具 Schema 原样透传，在 `BatchAdmit` 相位一次性完成静态分类与持久登记：
1. **`ImmediateControl`**：如 `conversation_spawn`/`send`/`cancel`/`observe(wait=false)`、按需挂载的 `background_task(status/list/cancel/detach)`、`search_tools`、`search_skills`、`load_skill`，不占并发池槽位，原地快速结算。
2. **`SuspendWait`**：阻塞等待原语（本层为按需挂载的 `background_task(wait)`，后续层扩展至 `conversation_observe(wait=true)` 与 `ask_user`）。**核心不变量**：必须在 `BatchAdmit` 同步帧立即获取等待租约，绝不消耗 `ConcurrentPool` 的 `maxConcurrentTools` 槽位，且绝不对其签发 `status: 'queued'` 或 `'running'` 占位回执——在同批可运行工具启动后直接驱动对话进入零模型采样的 `SuspendedWait` 相位，直至等待条件满足、超时或收到外部 `steer(message)`/`interrupt`/`cancel` 唤醒后一次性写入真实终态 `role: 'tool'` 回执。
3. **`ConcurrentPool`**：普通领域业务工具，受 `maxConcurrentTools`（`1..N` 并发槽位）约束，自动迟绑定空闲槽并执行微任务级滚动补位；支持基于实测模型耗时的自适应微批聚拢窗口（`quietWin` / `maxWin` / `errorWin` / 多波滚动顺延），全慢在途时零定时器静默驻留。
4. **`ExclusiveSerial`**：列于 `serialTools` 的强副作用工具及 `read_artifact`、`recall_context`，等待前置已入队池任务排空后独占执行。
5. **`ExclusiveTerminal`**：轮次契约终结工具 `submit_turn_output`（必须单调用独占批次），进入 `CompletionGate` 待前置在途任务排空后执行契约校验。

### 2.3 唯一原序 `role: 'tool'` 配对与 `CompletionGate` 失败即时抢占
- 在进入下一轮模型采样前的 `PairReceipts` 相位，按模型原始声明顺序为当前批次每个 `tool_call_id` 写入唯一一次 `role: 'tool'` 回执：已完成项写入真实结果（或大载荷产物摘要），仍在后台排队/运行项写入极简 `{"status":"queued"}` / `{"status":"running"}` 占位回执。后续真实终态仅回写 `call:<callRef>` 并经后续 `BoundaryCommit` 投递，绝不产生第二条同 ID 的 `role: 'tool'` 消息。
- 在 `CompletionGate` 相位，只要仍有未收敛在途任务便进入零采样排空等待；等待期间一旦任意后台任务报错失败，**不再干等其余慢任务结束**，立即作废当前完成候选回退至 `BoundaryCommit -> Sampling` 让模型及时处置异常。

### 2.4 正交 `Directive = Control × BehaviorSet` 三段式原子事务
- 面向任意 `conversationId` 的统一指令入口将切入边界 `Control`（`followUp`、`steer`、`interrupt`、`cancel`）与无序正交行为集 `BehaviorSet`（`message`、`model`、`effort`、`maxOutputTokens`、`instructions`、`tools`、`skills`、`timeout`）解耦，并支持空行为集 `interrupt([])` 进入 `Paused` 受控驻留态。
- 每条指令携带幂等 `requestId`，依次执行：① 无序属性槽归约（冲突同槽键值立即 `400 conflicting-behaviors` 拒绝）；② 中断前目标态联合合理性预检（`B_next = merge(B_cur, delta)` 校验失败时在途流零副作用）；③ 切入边界单行 JSONL 原子提交。
