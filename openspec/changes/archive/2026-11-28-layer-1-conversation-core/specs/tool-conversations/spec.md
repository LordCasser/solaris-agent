## MODIFIED Requirements

### Requirement: 有界调查与工具权限
任意启用工具的 `Conversation` SHALL 在其 `Profile` 声明的单轮软预算（`maxTurnSteps`、`maxTurnModelCalls`、`maxTurnToolCalls`、`turnDurationMs`）与激活工具集合（`activeBinding.tools` 加上按能力同源挂载的内置工具）内推进推理。模型伪造未在当前冻结请求中暴露的工具名时，运行时 SHALL 直接生成结构化错误回执，SHALL NOT 调用宿主执行体；业务级用户权限校验由宿主在业务工具执行体内自行完成，SDK 不注入三态 `authorize` 拦截。

#### Scenario: 模型伪造未授权激活的工具名被运行时直接拦截
- **WHEN** 当前 `Conversation` 仅激活业务工具 `search_docs`，模型尝试调用已全局注册但未授权给该对话的 `drop_table`
- **THEN** 运行时零宿主调用并直接写入未授权工具的 `isError: true` 回执

### Requirement: 有界正文与来源读取
工具返回的原始结果超过内联阈值（8 KiB）时，运行时 SHALL 将完整载荷落盘为内容寻址产物 `artifact:<sha256>`，向模型注入有界预览摘要及内置 `read_artifact` 续读指引；任何对此产物的分页续读均直接按归属对话树范围校验结构可达性，不再维护或复核业务 `sources` 血缘数组。

#### Scenario: 超大工具输出自动转存产物并通过 read_artifact 分页读取
- **WHEN** 业务工具返回 64 KiB 文本
- **THEN** `role: 'tool'` 回执仅内联 8 KiB 安全前缀与产物句柄，模型调用 `read_artifact` 可按 UTF-8 安全字节边界确定性续读后续分片

### Requirement: 工具事实读取的归属范围
宿主通过 `Session` 查询已提交工具调用事实（参数、结果摘要、耗时与错误状态）时，SDK SHALL 仅校验目标 `callRef` 属于当前 `Session`（以及可选过滤的 `conversationId` 或分支路径），直接返回确定性持久记录，无需业务主体二次授权。

#### Scenario: 按 conversationId 精确列出所属工具调用事实
- **WHEN** 会话内根对话与子对话各自执行了多次工具调用，宿主按子对话 `conversationId` 查询工具事实列表
- **THEN** 返回结果仅包含该子对话名下已提交的工具调用记录且顺序稳定

### Requirement: 全局注册与分层工具选择
SDK SHALL 提供全局业务领域工具与 MCP 工具源注册表（`registeredTools`），其中每个业务工具可额外声明可选 `usagePrompt`。`Profile.tools` 从全局注册表中选择允许的业务工具子集；子 `Conversation` 创建时，其有效业务工具上限 `birthTools` SHALL 冻结为父对话 `birthTools` 与子 `Profile.tools` 的交集。系统内置工具名（`submit_turn_output`、`read_artifact`、`search_tools`、`search_skills`、`load_skill`、`recall_context`、`conversation_*`、`background_task`、`ask_user`）为保留标识，宿主重复注册同名业务工具时 SHALL 在装配期拒绝。

#### Scenario: 注册与内置保留名冲突的业务工具被拒绝
- **WHEN** 宿主尝试注册名为 `submit_turn_output` 的自定义工具
- **THEN** 装配期立即抛出保留名称冲突错误

### Requirement: 配置选择与工具执行上下文
业务工具执行体接收的只读执行上下文 SHALL 包含 `sessionId`、`conversationId`、`parentConversationId`（根对话为 `null`）、`depth`、`profileKey`、`turnId`、`callId` 与取消信号 `AbortSignal`，使宿主无需依赖通道专属包装即可准确识别当前调用所处的对话拓扑位置。

#### Scenario: 根对话与子对话调用同一业务工具获得准确拓扑元数据
- **WHEN** 同一注册工具先后在根对话（`depth = 0`）与子对话（`depth = 1`）中被调用
- **THEN** 两次调用分别收到 `parentConversationId: null` 与父对话 ID，以及各自的 `profileKey` 与 `conversationId`

### Requirement: Interactive 工具事实按真实会话读取
统一收敛至 `ConversationRegistry` 后，任意 `persistent` 或 `ephemeral` 对话的工具事实读取 SHALL 直接对齐该 `Conversation` 当前选定分支（或显式指定分支点）上的真实已提交记录，SHALL NOT 区分通道类型或执行额外主体重授权。

#### Scenario: 跨多轮长驻对话按当前分支读取工具事实
- **WHEN** 长驻对话跨越 3 轮执行工具并在第 2 轮安全点执行分支回退后继续运行
- **THEN** 默认读取精确反映当前活跃分支路径上的工具事实，不包含已被回退旁路分支上的调用

### Requirement: 工具事实范围和真实身份
查询工具事实时，每条返回项 SHALL 携带真实归属的 `conversationId`、`turnId` 与 `callRef`（不再区分主对话与专属 `investigationRef` 互斥查询域）；支持按单个 `conversationId`、分支路径或整会话范围检索，拒绝跨会话或伪造游标的越界查询。

#### Scenario: 统一查询根对话与后代子对话的工具事实真实身份
- **WHEN** 宿主查询会话内子对话 `C1` 的工具事实
- **THEN** 返回记录均携带真实的 `conversationId: 'C1'` 与其自身 `turnId`，无需传入旧版调查引用标识

### Requirement: 事实句柄永久失效
当 `Session` 被关闭或物理删除后，此前持有的会话读取句柄 SHALL 立即失效并拒绝继续交付工具事实、内联结果或产物分页；即使后续以相同 `sessionId` 新建了全新会话，旧句柄也 SHALL NOT 串读新会话的数据。

#### Scenario: 删除并重建同名 Session 后旧句柄无法读取新会话产物
- **WHEN** 宿主删除静止会话 `S1` 并新建同名 `S1`，尝试通过删除前保存的旧句柄读取工具产物
- **THEN** 旧句柄立即拒绝访问，零数据串读

### Requirement: 续读材料绑定原生产者并保留来源
`read_artifact` 与跨对话交接的产物引用 SHALL 持久绑定原生产工具调用的 `callRef` 与归属对话树范围；只要调用方与原生产者处于同一 `Session` 对话树（或经显式交接句柄授权），即可确定性续读原字节内容，不再因外部 `sources` 撤权回调将产物句柄置为永久失效。

#### Scenario: 同会话子对话按交接引用稳定续读父对话产物
- **WHEN** 父对话将大文件解析产物句柄交接给子对话，子对话调用 `read_artifact`
- **THEN** 运行时校验二者同属当前会话对话树并按原 `artifact:<sha256>` 返回精确分页内容

### Requirement: 召回合成显式开启并限制为一次辅助采样
`Profile` SHALL 支持可选配置 `recall: { synthesis: boolean }`（缺省为纯证据检索）。开启后，仅当 `recall_context` 执行问题检索命中有效折叠材料且单轮/窗口预算充足时，运行时才发起最多一次绑定原对话模型身份的无工具辅助合成采样，并在回执中同时附带可核对原文摘录；精读坐标查询与零命中查询 MUST 保持零模型采样。

#### Scenario: 坐标精读模式即使开启 synthesis 仍保持零辅助采样
- **WHEN** `Profile` 开启 `recall.synthesis = true`，模型按精确单元区间调用 `recall_context`
- **THEN** 运行时直接返回原单元文本，新增辅助模型请求数为 `0`

### Requirement: 延迟发现名单属于宿主的 conversation 声明
宿主 SHALL 可在任意 `Profile` 声明中与 `tools` 同级指定可选 `deferredTools`（区分大小写的已注册业务工具名子集）。对话运行时先计算有效业务工具集（子对话与 `birthTools` 求交）：其中不在 `deferredTools` 内的工具直接激活挂载，位于交集内的延迟工具在未准入前不暴露完整 Schema 与 `usagePrompt`，仅当该可发现延迟集非空时同源挂载内置 `search_tools` 工具。

#### Scenario: Profile 无延迟工具交集时不挂载 search_tools
- **WHEN** `Profile` 未配置 `deferredTools`（或子对话 `birthTools` 与 `deferredTools` 交集为空）
- **THEN** 模型请求中不挂载 `search_tools` 工具及其提示词

### Requirement: 延迟工具搜索仅返回当前可读的有界目录项
当 `Conversation` 包含可发现的候选延迟业务工具时，内置 `search_tools` 搜索范围 MUST 严格限定在当前对话允许的延迟候选集合（子对话受 `birthTools` 约束）之内，返回匹配工具的名称与有界描述摘要，无需触发宿主业务读授权回调。

#### Scenario: 子对话调用 search_tools 不会发现父对话未授予的延迟工具
- **WHEN** 全局存在延迟工具 `D1`、`D2`，父对话 `birthTools` 仅含 `D1`，子对话调用 `search_tools`
- **THEN** 搜索结果最多包含 `D1`，绝不暴露 `D2`

### Requirement: 延迟工具的候选替换与请求冻结
在同一 `Conversation` 分支轮次内，每次成功的 `search_tools` 调用按命中结果与上下文预算余量准入匹配的延迟工具；获准激活的延迟工具在下一步 `BoundaryCommit` 冻结普通模型请求时 SHALL 装入完整参数 Schema 并同步注入其 Layer 4b `usagePrompt`，且仅作用于该对话后续请求，不影响父对话或兄弟对话的工具快照。

#### Scenario: 搜索准入延迟工具后下一轮采样同步获得完整 Schema 与 usagePrompt
- **WHEN** 模型调用 `search_tools` 命中延迟工具 `sql_query`（带 `usagePrompt`）
- **THEN** 下一轮模型请求同时挂载 `sql_query` 的完整参数 Schema 与 `usagePrompt`

### Requirement: 延迟工具原名派发与冻结身份恢复
延迟工具准入后，模型 MUST 以该业务工具的原始注册名直接发起调用（系统不提供通用代理转发工具），运行时校验该工具确实位于当前冻结请求的已准入集合内，按原定义执行参数校验、宿主调用、产物落盘与崩溃重放判定，且不携带 SDK 侧 `submitter` 身份断言字段。

#### Scenario: 未经搜索准入直接猜测调用延迟工具名被拦截
- **WHEN** 延迟工具 `hidden_audit` 尚未经 `search_tools` 准入，模型直接输出对 `hidden_audit` 的调用
- **THEN** 运行时判定其不在当前冻结准入集合中，零宿主执行并返回未授权工具错误回执

### Requirement: 按冻结请求预算披露技能目录并精确加载
对配置了可发现技能范围的 `Conversation` 主推理请求，SDK SHALL 按上下文预算自适应注入全量精简技能目录 + `load_skill`（小目录）或 `search_skills` + `load_skill`（大目录），无需逐条回调宿主业务读授权；`load_skill({ id })` 仅允许加载当前请求已披露或最近一次搜索命中的合法技能 ID，返回完整 `SKILL.md` 正文，超工具回执上限时返回有界 `skill-too-large` 错误。`sideband` 旁路无工具请求不额外注入新技能搜索要求。

#### Scenario: 模型调用 load_skill 精确加载目录内技能并拒绝未授权路径猜测
- **WHEN** 目录披露技能 `git-workflow`，模型分别调用 `load_skill({ id: 'git-workflow' })` 与 `load_skill({ id: '../secret' })`
- **THEN** 前者成功返回技能正文，后者立即返回参数或范围非法错误回执

### Requirement: 技能披露来源随实际消费传播
运行时 SHALL 按对话 `Profile` 允许的技能目录向系统提示词注入有界技能索引，并在模型调用 `load_skill` 时将技能正文作为标准工具结果纳入对话历史；技能加载记录自身的技能标识与版本摘要供审计追踪，SHALL NOT 向对话消息传染业务 `sources` 撤权标签。

#### Scenario: 加载技能后正常参与后续采样与历史读取
- **WHEN** 模型调用 `load_skill` 加载允许范围内的技能说明
- **THEN** 技能正文持久记录在对应工具回执中，后续历史查询与上下文组装均可确定性读取

### Requirement: 跨对话交接附件沿原生产者续读
当接收方 `Conversation` 消费了同会话对话树交接过来的 `p1.` `artifactRef` 并调用 `read_artifact({ artifactRef, offset, limit })` 时，运行时 SHALL 通过交接记录定位最初真实原生产者 `callRef`，直接按 8 KiB 安全 JSON 页与 UTF-8 码点边界读取不可变产物字节（原业务工具绝不重复执行），不再附加宿主业务 `sources` 读门复核；若持久交接记录与底层原产物校验不一致则按 `corrupt-session` 拒绝。

#### Scenario: 原生产子对话已关闭后父对话仍能按交接引用完整分页读完产物
- **WHEN** `ephemeral` 子对话产出 32 KiB 报告交接给父对话后进入 `'closed'`，父对话分多次调用 `read_artifact`
- **THEN** 父对话按原不可变产物字节稳定读完全部 32 KiB 内容且子对话原工具零重跑

## REMOVED Requirements

### Requirement: 工具派发携带可选的可信输入提交者
**Reason**: SDK 已剥离业务层主体身份与 `submitter` 断言签发职责，保持工具调度与宿主身份体系解耦。
**Migration**: 宿主通过自定义工具闭包上下文、会话 `metadata` 或异步局部存储（如 Node.js `AsyncLocalStorage`）自行向业务工具与 MCP 适配器注入调用者凭证。
