## ADDED Requirements

### Requirement: 单一自动重叠五车道 ToolScheduler 与按需后台控制的模块落点
TypeScript 实现 SHALL 移除多档位 `ToolSchedulingMode`（`'overlap' | 'control'`）及业务工具 `queue_id` / `force_serial` Schema 注入，在 `src/core/tool/` 与 `src/core/model/scheduleProjection.ts` 中统一落地 [async-execution-engine](../../../../../../openspec/changes/2026-11-28-layer-2-scheduler-and-directives/specs/async-execution-engine/spec.md) 的单一自动重叠五车道状态机：
1. 启用 `toolScheduling` 的通道 SHALL 保持业务工具与委派 `end` Schema 原样透传，统一采用 `base.md` 静态前缀、`<tasks view="active"|"settled"/>` 差量通知与 `{"status":"running"}` / `{"status":"queued"}` 占位回执，且仅在声明 `channel.background` 或可达工具声明 `tool.background`（含 `kind: 'service'`）时挂载 `SCHEDULE_CONTROL_TOOL`（`background_task`）；
2. 路由至 `SuspendWait`（`conversation_observe(wait=true)`、`background_task(wait)`）的调用 MUST 在批次准入同一事件循环同步帧取得 `beginWait()` 租约且不占用 `ConcurrentPool` 槽位，保证封口时不生成 `queued` 占位回执；
3. `CompletionGate` 在检测到排空期间存在未向模型披露的终态或后台失败记录时，立即退回下一轮 `BoundaryCommit` 重新采样。

#### Scenario: 普通异步通道零控制工具挂载而常驻 service 通道自动挂载 background_task
- **WHEN** 通道 A 声明 `toolScheduling: {}` 与普通工具，通道 B 声明 `toolScheduling: {}` 与 `background: { kind: 'service' }` 工具
- **THEN** 通道 A 出站请求不含 `background_task` 且业务工具无额外字段，通道 B 自动挂载 `background_task` 支持管理该常驻服务

### Requirement: 正交 Directive 三阶段事务与 Paused 驻留的模块落点
TypeScript 实现 SHALL 在 `src/session/directive.ts`、`src/session/interactive.ts` 与 `src/core/conversation/delegation/child.ts` 中承载面向 `'main'` 及任意子 `conversationId` 的正交 `Directive` 事务：
1. 阶段 1 在无 `await` 的同步帧完成 `requestId` 幂等检查与无序 `BehaviorItem[]` 属性槽归约（同槽冲突抛 `conflicting-behaviors`）；
2. 阶段 2 在中断任何在途流或写入 `Journal` 前完成权限校验与目标态 `preflightTargetBinding` 联合预检（校验模型目录、`reasoning` 模型与 `effort` 兼容性、`birthTools` 范围及输出限额）；
3. 阶段 3 按 `control` 边界执行单批 `Journal` 提交：`interrupt` 仅掐断目标对话在途采样/摘要流（空行为集置 `paused: true` 进入零采样 `Paused` 驻留），`steer` 在下一 `BoundaryCommit` 原子合并 `liveBinding` 与消息，`cancel` 级联关闭目标对话子树。

#### Scenario: 子对话定向 interrupt 掐流暂停不影响主对话与兄弟子对话
- **WHEN** 主对话派生两个并发子对话 `childA` 与 `childB`，宿主对正在流式采样的 `childA` 提交空行为集 `interrupt([])`
- **THEN** `childA` 采样流中止并进入 `paused` 状态（其已派发工具继续运行），而主对话与 `childB` 零中断照常完成

## MODIFIED Requirements

### Requirement: 主 steer 由 InteractiveSession 原提交者采用
主对话与任意委派子对话的 `steer` 指令均 SHALL 统一由对应对话驱动器在其下一个 `BoundaryCommit` 相位原子认领并合并更新 `liveBinding` 与分支历史，SHALL NOT 限定于主对话纯文本追加。

#### Scenario: 向活跃子对话提交带配置与消息的 steer 在下一步 BoundaryCommit 原子生效
- **WHEN** 子对话正在执行工具，宿主以子 `conversationId` 提交包含 `effort` 与 `message` 的 `steer` 指令
- **THEN** 子对话在当前工具批次封口后的 `BoundaryCommit` 单批落盘新 `liveBinding` 与用户消息并进入下一轮采样

### Requirement: 普通工具组由原 Promise 驱动收束
`ConcurrentPool` 中的所有异步宿主工具执行均 SHALL 直接由其原始 `Promise` 完成回调驱动 `TurnScheduler` 槽位补位与 `SchedulingTurn` 事件合并窗口（配合可清理的合并窗定时器），SHALL NOT 使用固定间隔轮询器扫描在途状态。

#### Scenario: 工具 Promise 全部在聚拢窗内完成时立即唤醒闭合原序回执
- **WHEN** 同批 3 个普通工具在数毫秒内全部 resolve 且无后台遗留项
- **THEN** 原始 `Promise` 完成链直接触发 `0ms` 即时唤醒闭合唯一原序 `role: 'tool'` 回执，零多余定时器等待

### Requirement: interactive 的候选队列容量接纳
活跃会话的 `followUp` 待处理输入队列容量检查 SHALL 在接纳预检同步帧内按已排队条数上限（`maxQueuedInputs`）强制执行，超出上限时立即同步拒绝并返回 `queue-full` 结构化错误。

#### Scenario: 待消费 followUp 达到队列上限时同步拒绝溢出提交
- **WHEN** 会话排队中的 `followUp` 已满 `maxQueuedInputs` 上限，宿主继续提交新 `followUp` 指令
- **THEN** 接纳预检在写入 `Journal` 前立即抛出 `queue-full` 错误

### Requirement: 取消目标的捕获与原提交复查
执行 `cancel` 或 `interrupt` 时，运行时 SHALL 在同步帧校验当前分支与目标活跃轮次身份，并在单一串行提交边界落盘停止标记、待决指令处置与未配对工具收口回执，确保不会跨分支或跨轮次误伤新任务。

#### Scenario: 对话轮次已自然结束后迟到的定向打断安全处理
- **WHEN** 目标对话轮次已结束，迟到的空行为集 `interrupt([])` 到达
- **THEN** 同步预检识别无活跃轮次并以幂等 `noop` 返回而不产生错误篡改

### Requirement: 组合打断的分支绑定与可读幂等
携带行为集的 `Directive` SHALL 绑定当前活跃 `branchId` 与幂等 `requestId`；重复提交已落盘的 `requestId` 在通过 `read` 校验后直接返回原 `DirectiveReceipt`，显式传入过期 `branchId` 则拒绝为 `stale-branch`。

#### Scenario: 分支切换后旧分支绑定的指令请求被安全拒绝
- **WHEN** 会话已通过 `rewind` 切换至新分支，携带旧 `branchId` 的 `directive` 请求到达
- **THEN** 同步预检检出 `branchId` 失配并以 `stale-branch` 拒绝执行，新分支不受干扰

### Requirement: 工具批并发上限的声明与 session 快照
通道声明的 `maxConcurrentTools` 与单一模型 `toolScheduling`（`serialTools`）SHALL 纳入通道实现指纹并在会话创建时持久快照并发上限，供运行期与崩溃恢复一致沿用。

#### Scenario: 会话重开恢复时按持久快照并发上限与通道指纹校验收口
- **WHEN** 配置 `maxConcurrentTools = 4` 与 `toolScheduling: { serialTools: ['bash'] }` 的会话中断后重新打开执行 `recover()`
- **THEN** 恢复逻辑校验证明实现指纹兼容并按快照收口全部未决调度批次记录
