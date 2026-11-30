## MODIFIED Requirements

### Requirement: 持久接纳与原 ID 去重
`Session` 创建与面向任意 `Conversation` 的输入/指令提交 SHALL 在 `SessionJournal` 持久落盘成功后才向调用方确认受理；同一 `Session` 内重复提交相同幂等标识（`requestId` / `operationId`）且参数一致时 SHALL 直接幂等返回首次接纳的持久记录而不重复入队或重复触发执行（编程接口返回结构化幂等结果，不硬编码绑定 HTTP 状态码）。

#### Scenario: 相同幂等 ID 重复提交输入不产生重复轮次
- **WHEN** 宿主以相同 `operationId` 向同一 `Conversation` 连续调用两次输入提交接口
- **THEN** 第二次调用直接返回首次接纳的记录引用，对话历史只包含一条输入记录

### Requirement: 停稳判定与等待入口
`Session` SHALL 提供 `whenIdle()`（及按指定 `conversationId` 过滤的停稳等待入口）：当已提交事实与运行态中不存在活跃采样、在途或排队工具调用、未消费跨对话信箱唤醒或未完成关闭流程时立即返回，否则零轮询等待上述活动全部收口后返回。已进入 `'paused'`（如配额水位暂停）或孤儿历史记录已保守收口的对话视为已停稳，不无限阻塞 `whenIdle()`。

#### Scenario: 等待包含并发子对话的整会话完全停稳
- **WHEN** 根对话与子对话并发运行工具时宿主调用 `session.whenIdle()`
- **THEN** 调用在根对话与全部活跃子对话均完成本轮回执闭合转入 `'idle'` 或 `'closed'` 后立即解析返回

### Requirement: 结构化服务错误
SDK 抛出的所有服务错误 SHALL 携带稳定的机器可读 `code`、清晰 `message` 与可选 JSON 对象 `details`（按需包含 `sessionId`、`conversationId`、`tool`、`callRef`、`limit`、`actual` 或 `lastCommitSeq`，绝不泄漏宿主内部对象引用）；相同失败经编程异常、活动流事件与持久历史查询呈现时 MUST 保持一致的错误码语义。

#### Scenario: 子对话越权取消兄弟对话时返回统一结构化错误码
- **WHEN** 对话 `A` 对非后代对话 `B` 调用取消并分别经工具回执与活动事件观测
- **THEN** 两处均稳定呈现 `not-descendant` 结构化约束诊断及对应 `conversationId`

### Requirement: 创建、打开与恢复各自明确
SDK SHALL 通过统一的 `Session` 入口区分 `createSession`、`openSession` 与显式 `recover` 操作，SHALL NOT 按 `generation`、`workflow`、`interactive` 或 `loop` 区分会话类型：
- `createSession` SHALL 原子初始化 `session:meta`、根 `Conversation`（`conversation:<rootId>`）并将 `foregroundConversationId` 指向根对话；同 `sessionId` 已存在时拒绝覆盖；
- `openSession` SHALL 加载已提交状态并返回只读与控制就绪的 `Session` 句柄，SHALL NOT 在后台隐式自动重跑中断前未完成的模型采样或外部工具调用；
- `recover` SHALL 显式扫描未收口的在途模型尝试与工具批次，按确定性保守恢复规则写入收口回执并将对话置于明确可查询或可继续推进的边界状态。

#### Scenario: 打开中断后的会话不隐式发起外部调用
- **WHEN** 会话在模型采样或工具执行中途崩溃退出，随后宿主调用 `openSession`
- **THEN** `openSession` 还原已持久提交的历史与未收口状态快照，且在宿主显式调用 `recover` 或发送新控制指令前不发起任何外部网络或工具调用

### Requirement: Session 实现依赖和显式重绑定
`Session` SHALL 记录其绑定配置的兼容性指纹（覆盖会话实际引用的模型目录项、`Profile` 与注册工具签名，不受无关全局配置影响）。当检测到实现指纹变化时，已打开的 `Session` 保持历史可读与通用取消可用，SHALL NOT 静默自动用漂移实现恢复在途步骤；宿主在全部 `Conversation` 处于静止边界（无在途采样、在途工具或未决回调）时调用显式 `rebind({ expectedCommitSeq, implementationHash })` 验证通过后原子更新绑定指纹，且新绑定仅作用于其后新接纳的轮次。

#### Scenario: 会话静止边界执行显式 rebind 后无缝接纳新轮次
- **WHEN** 宿主升级工具定义导致指纹变化，确认会话静止后调用 `rebind` 并传入匹配的 `expectedCommitSeq`
- **THEN** 绑定指纹原子更新，历史已提交记录保持不变，后续新输入按新绑定正常执行

### Requirement: 绑定切换与输入冻结
`Session` 与各 `Conversation` SHALL 支持在不重建会话的前提下显式重绑（`rebind`）或切换声明式 `Profile` 及模型配置。新的绑定切换 SHALL 仅对切换提交后新接纳的轮次或下一步采样生效；已经冻结落盘的模型请求快照 MUST 保持其出生时的模型身份、系统提示词与激活工具 Schema 不变，且子对话的业务工具集始终受其出生 `birthTools` 上限约束。

#### Scenario: 轮次边界切换 Profile 不篡改已冻结历史请求
- **WHEN** 宿主在对话空闲边界更新 `Profile` 的模型与工具选择后发起新一轮输入
- **THEN** 历史已提交模型请求快照维持原绑定元数据，新一轮采样采用更新后的有效绑定（子对话仍与 `birthTools` 求交）

### Requirement: Session 活动投影与范围观察
`Session` SHALL 提供同步活动快照查询与有界事件流订阅，支持按整会话或指定 `conversationId`（含前台焦点 `foregroundConversationId` 或任意后代对话）过滤观察生命周期跃迁、模型流式分片、工具批次进度与轮次收敛事件，且观察读取无需传入任何业务主体鉴权参数。

#### Scenario: 按指定 conversationId 订阅子对话实时活动
- **WHEN** 根对话派生子对话 `C1` 并并发执行，宿主以 `conversationId: 'C1'` 订阅活动流
- **THEN** 订阅流仅精确投递 `C1` 的采样、工具与状态事件，不混入其他兄弟对话的流分片

### Requirement: Input 进度的稳定读取路径
SDK SHALL 提供面向任意 `Conversation` 已接纳输入与轮次的只读进度视图查询（支持单项精确读取与按接纳顺序的固定上界游标分页），返回 `sessionId`、`conversationId`、`operationId`、`commitSeq`、`branchId`、投递/纳入状态（`queued | included | reclaimed`）、当前执行相位与最终输出或结构化错误摘要，无需调用任何业务主体读取重授权，也不随切换其他分支而篡改原输入历史记录。

#### Scenario: 分页查询对话已接纳输入列表保持物理接纳序稳定
- **WHEN** 对话先后接纳多条输入并在中途执行分支切换，宿主按游标分页读取输入列表
- **THEN** 分页游标按首次持久接纳顺序稳定返回各输入视图，不受后续新提交干扰

### Requirement: Session metadata 原子创建与读取
`Session` 创建与更新 `metadata`（含业务方自定义归属标签、租户标识或标题等透明键值）SHALL 通过 `SessionJournal` 原子持久化；读取与列举 `Session` 元数据直接返回已提交快照，SDK SHALL NOT 对 `metadata` 执行内置访问控制拦截。

#### Scenario: 宿主利用透明 metadata 存储业务归属并直接读取
- **WHEN** 宿主在 `createSession` 时传入 `{ tenantId: 't-1', ownerId: 'u-9' }` 并随后调用 `getSessionMeta` 或 `listSessions`
- **THEN** SDK 原样持久化并返回该 `metadata` 快照，供宿主层自行执行多租户过滤与鉴权

### Requirement: 仅删除静止 Session
`deleteSession` SHALL 仅在目标 `Session` 内 `ConversationRegistry` 中的全部 `Conversation` 均不处于 `'active'` 运行态且无未收口后台任务时允许物理清理数据卷文件与派生索引；若任一对话仍处于活跃执行态，SHALL 拒绝删除并返回结构化繁忙错误。

#### Scenario: 子对话仍在活跃运行时拒绝删除 Session
- **WHEN** 根对话等待中而子对话 `C1` 仍处于 `'active'` 状态，宿主调用 `deleteSession`
- **THEN** 调用被拒绝并返回繁忙错误，会话日志与派生索引保持完好

## REMOVED Requirements

### Requirement: 可信归属与当前授权
**Reason**: 业务主体身份（`Principal`）与三态授权回调（`authorize: allow/deny/unknown`、`auth_blocked`）属于宿主应用层安全职责，SDK 仅负责维护 `Conversation` 之间的结构与协作合法性。
**Migration**: 宿主在调用 `Session` API 前或业务工具 `execute` 内部结合自身业务状态执行身份认证与权限裁决，业务归属信息存入 `session.metadata`。

### Requirement: 输入接纳可绑定可信提交者
**Reason**: `submitter` 身份透传与 MCP 身份断言属于宿主业务上下文范畴，不再作为 SDK 内核原语维护。
**Migration**: 宿主通过会话上下文注入、工具闭包工厂或请求级业务元数据自行向领域工具与 MCP 客户端传递调用人身份。

### Requirement: 已提交模型响应的受控读取
**Reason**: 移除基于 `sources` 数据血缘与当前 `Principal` 的读取期实时撤权拦截，保持已提交对话历史的确定性读取语义。
**Migration**: 已打开 `Session` 的调用方可直接读取已提交模型响应；细粒度脱敏或行级权限由宿主服务层在向终端用户返回前过滤。

### Requirement: 会话范围的模型内容预览
**Reason**: 原预览接口专为受 `sources` 血缘授权裁剪的受限读取设计，移除 SDK 侧业务 IAM 后直接统一至标准历史与消息读取接口。
**Migration**: 直接使用统一的 `Conversation` 历史分页与消息读取接口获取响应正文与推理内容。

### Requirement: 请求预算查询授权
**Reason**: 上下文预算快照属于纯运行时观测指标，不再绑定业务主体读权校验。
**Migration**: 直接调用 `Conversation` 上下文预算快照接口读取当前窗口与各层 Token 占用。

### Requirement: 授权的 Session 列举
**Reason**: SDK 不再按 `Principal` 过滤本地数据卷中的会话列表。
**Migration**: 调用无鉴权参数的 `listSessions` 获取会话元数据摘要，并由宿主按 `metadata` 中的业务归属字段筛选。

### Requirement: 请求定位前的基础读取检查
**Reason**: 移除按请求定位前先行触发宿主三态 `authorize` 的前置门禁。
**Migration**: 请求定位仅校验 `sessionId`、`conversationId` 与请求引用本身的存在性与结构归属。

### Requirement: loop 取消覆盖未来触发
**Reason**: 硬编码的 `loop` 定时通道已从 SDK 核心移除，周期性触发完全交还宿主调度器（如 cron、队列或宿主定时器）编排。
**Migration**: 宿主停止自身定时触发器并对当前 `Session` / `Conversation` 调用标准取消指令。

### Requirement: loop 关闭保留调度
**Reason**: SDK 不再内置持久化定时触发器状态表。
**Migration**: 定时任务启停状态由宿主业务数据库或作业调度中心独立持久化，触发时打开持久 `Session` 投递新一轮输入。

### Requirement: loop 输入使用共同查询合同
**Reason**: 移除 `loop` 专属轮次输入包装后，周期任务直接复用统一的 `Conversation` 轮次记录模型。
**Migration**: 使用统一的 `Conversation` 历史与轮次状态读取接口查询每次触发的执行进度。
