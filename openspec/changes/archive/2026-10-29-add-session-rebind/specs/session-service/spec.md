# session-service Specification

## Purpose
区分 session 首次创建、只读打开和显式恢复，并提供安全接受新 channel 实现的空闲重绑定操作。

## ADDED Requirements

### Requirement: 创建、打开与恢复各自明确

`create` SHALL 按 channel 与 sessionId 幂等创建：首次创建须先持久化初始化再确认；相同 ID 已存在时返回原 session 且不覆盖其归属或初始化。`open` SHALL 只打开已存在 session；不存在时返回 `session-not-found`（HTTP 404），不得创建空 session。读取和打开 SHALL 不调度工作；只有宿主显式调用 recover 才可恢复检查并继续原工作。

#### Scenario: 首次创建后回执丢失
- **WHEN** session 初始化已持久化但 create 回执丢失，调用方用相同 channel 与 sessionId 重试
- **THEN** 服务返回原 session，不产生第二份初始化或覆盖当前配置

#### Scenario: 打开不存在的 ID
- **WHEN** 调用方 open 的 sessionId 从未创建或对应 Journal 已缺失
- **THEN** 服务返回 `session-not-found`/404，不新建文件、空 session 或初始化记录

#### Scenario: 打开有待恢复工作的 session
- **WHEN** 已存在 session 含有未完成的持久工作，调用方只执行 open 或 view
- **THEN** 服务返回可读取状态但不派发执行；宿主须显式调用 recover 才可继续既有恢复合同

### Requirement: Session 实现依赖和显式重绑定

实现兼容性 SHALL 按 session channel 对该 session 执行和恢复的实际实现依赖计算；无关 channel 或无关装配变化不得使其不兼容。检测到实际依赖变化时，服务 SHALL 保持 session 可查询并允许既有通用取消，不得自动用新实现恢复。HTTP SHALL 提供 `POST /channels/:channel/sessions/:sessionId/rebind`，使用当前 configure 权限，成功返回更新后的 session 视图并记录 binding 变更。请求 SHALL 为 `{expectedHead:{branchId,head},implementationHash}`，显式确认原分支头与当前部署目标标识；分支头或目标标识不匹配时返回 409，不能误接纳并发更新。`rebind` SHALL 仅在同一串行提交边界确认无在途调用、排队/待执行工作、待提交辅助工作、父级回调及活动 loop 调度后接受当前实现；rebind 只影响其后新接纳的输入，不更改任何既有 input、历史消息、冻结 request、结果或 workflow 检查点。首版 rebind SHALL 仅开放 interactive 的初始或 turn 已收尾边界；其他 kind 返回 unsupported-capability，workflow checkpoint（包括 continuation 使用的旧检查点）不隐式迁移。全局实现标识 SHALL 按 channel 提供，不能因另一 channel 的标识变化拒绝本 session。视图 SHALL 提供 implementation:{boundHash,availableHash,compatible}，与存储损坏错误分开。旧输入、请求模型、工具事实和材料读取 SHALL 从其原绑定解析；新绑定只影响后续输入，并重置其默认选择为当前宿主默认。

#### Scenario: 其他 channel 的实现发生变化
- **WHEN** 当前部署中某个 session 未依赖的 channel 或装配代码变化
- **THEN** 该 session 的兼容性不因此改变，仍按自己的实际依赖检查恢复

#### Scenario: 依赖实现变化后显式 rebind
- **WHEN** session 依赖的实现变化，且 session 完全空闲、无待执行工作、无活动 loop，调用方具有当前管理权限并显式 rebind
- **THEN** 服务记录当前实现绑定；已有历史和 request 不变，只有之后新接纳的输入采用新实现

#### Scenario: rebind 与待执行工作竞争
- **WHEN** rebind 检查时存在在途模型/工具调用、排队输入、待执行输入、父级回调、待提交辅助工作或活动 loop
- **THEN** 服务返回 409 `session-busy` 拒绝 rebind，不隐式取消、等待或迁移这些工作

#### Scenario: 历史冻结请求在 rebind 后读取
- **WHEN** 日志中存在 rebind 前冻结的 request 或历史记录
- **THEN** 其 payload、实现归属和恢复决策保持原值；新实现不得改写或重新解释该请求

#### Scenario: 未完成 workflow 的实现已不可用
- **WHEN** 未完成 workflow 依赖旧实现，且服务没有 workflow 迁移能力
- **THEN** 服务不以 rebind 将其从头重跑，保留可读取/通用取消能力并明确保持不可恢复状态

### Requirement: 绑定切换与输入冻结

rebind SHALL 保留初始记录、conversation 身份与历史，追加当前部署绑定的快照及标识。未来 input SHALL 固定接纳时绑定，原 input 继续引用原绑定；配置更新、恢复、错误及 usage 读取不得把新配置套用到旧调用。新绑定的工具范围须重新检查当前授权，原 child/输入上限不得扩大。rewind SHALL 继承截点的绑定；不可用实现不得因 rewind 自动换成新代码。

#### Scenario: 输入授权等待期间接受新绑定
- **WHEN** 输入按旧绑定等待授权，rebind 先提交，随后该输入继续接纳
- **THEN** 接纳重新核对新绑定与当前权限，再固定新配置；不能沿用旧模型或旧工具授权

#### Scenario: 新绑定移除历史工具
- **WHEN** 新部署移除旧输入用过的工具，用户在安全边界 rebind
- **THEN** 旧工具证据和来源仍按原快照及当前 read 权限读取，不要求重新执行旧工具；新输入只获得新绑定的工具

#### Scenario: 新绑定后读取旧输入与 rewind
- **WHEN** 用户查询旧输入、用量或回退到 rebind 前安全点
- **THEN** 读取沿原绑定，回退也继承原绑定，不重算或重复执行历史；需要新实现时再次显式接受
