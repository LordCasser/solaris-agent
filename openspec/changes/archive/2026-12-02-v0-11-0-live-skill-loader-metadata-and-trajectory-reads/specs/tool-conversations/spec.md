## MODIFIED Requirements

### Requirement: 按冻结请求预算披露技能目录并精确加载
对配置了允许技能集的 `Conversation` 主推理请求，SDK SHALL 基于当前轮次锁定的不可变内存 `HostSurfaceSnapshot.skills`、当前 `Profile.knowledge` 权限选择器（`effectiveAllowedSkillIds = liveCatalog ∩ profileAllowed`）与 `activeBinding.loadedSkills`（排除已固定在 Layer 3 的有效技能后形成 `onDemandEntries`，按 `id` 码点序排列）执行确定性非静默两阶段渐进披露（默认 `catalogBudgetTokens = 2048`，支持 `null` 不限）：
- 当 `onDemandEntries` 为空时，不注入 `<available_skills>` 且不挂载 `load_skill` 与 `search_skills`；
- 当 `disclosure === 'inline'`，或 `disclosure === 'auto'` 且内联目录估算 Token 未超过 `catalogBudgetTokens`（或为 `null`）时，在 Layer 3 注入完整 `<available_skills>` 目录并挂载 `load_skill({ id })`（不挂载 `search_skills`）；
- 当 `disclosure === 'search_only'`，或 `disclosure === 'auto'` 且超出 `catalogBudgetTokens` 时，SHALL NOT 静默截断条目，MUST 在 Layer 3 注入含 `total="N"` 与顶层 `/` 命名空间分组计数的明确 `<available_skills mode="search" total="N">` 摘要，并从首轮起同时恒定挂载 `search_skills({ query, prefix?, limit? })`（搜索范围为 `onDemandEntries`，`query` 必填非空去空白［允许 `"*"`］、`prefix` 禁非法路径、`limit` 默认 `16` 超 `50` 限幅至 `50`）与 `load_skill({ id })`（出站 `tools` 前缀跨轮恒定、跨重启无状态）；
- 三语言统一 `load_skill` 参数为 `{ id: string }`，严格仅允许加载 **`id ∈ pinnedSurface.skills ∩ effectiveAllowedSkillIds(profile, pinnedSurface)`** 的技能（含幂等读取仍在允许集内的已固定技能；非法路径或非法 `SKILL_ID` 返回 `400 invalid-arguments`，不在允许集或已从内存目录移除返回 `404 skill-not-found` 且不泄漏其他技能存在性）；`sideband` 旁路无工具请求不额外注入技能搜索要求。

#### Scenario: 模型调用 load_skill 精确加载目录内技能并拒绝未授权路径猜测
- **WHEN** 内存目录含 `git-workflow` 与 `secret/ops`，当前对话允许 `['git-workflow']`，模型分别调用 `load_skill({ id: 'git-workflow' })`、`load_skill({ id: 'secret/ops' })` 与 `load_skill({ id: '../secret' })`；随后热更新撤回 `git-workflow` 权限并开启下一轮再次尝试加载
- **THEN** 首次调用 `git-workflow` 成功返回规范 JSON 技能正文，`secret/ops` 返回 `skill-not-found`，`../secret` 返回 `invalid-arguments`；撤权后下一轮即使 `git-workflow` 仍在内存目录中亦严格返回 `skill-not-found`

#### Scenario: 超预算大目录不静默截断，输出命名空间摘要并支持 prefix 搜索与精确加载
- **WHEN** Profile 通过 `allowedSkills: ['domain/*', 'component/*']` 从内存目录匹配 35 张技能卡且 `catalogBudgetTokens = 256`，模型先调用 `search_skills({ query: '*', prefix: 'domain/' })`，再调用 `load_skill({ id: 'domain/jvm' })` 与未授权 `load_skill({ id: 'other/hidden' })`
- **THEN** 首轮 Layer 3 输出含 `total="35"` 与 `domain/*`/`component/*` 计数的摘要且首轮已同时挂载 `search_skills` 与 `load_skill`；按前缀搜索仅返回 `domain/` 下未固定技能；加载 `domain/jvm` 成功，加载 `other/hidden` 返回 `skill-not-found`

### Requirement: 技能系统调用归属、停止恢复及保留工具名

技能系统调用 SHALL 通过冻结请求明确标为 SDK 提供的操作，并绑定原 session、分支路径及 head、conversation、turn、requestRef 和稳定调用身份。按已接纳的 ToolCall 计数，包括失败和未执行项。在原工具批内依原序保存配对、收齐后才可继续。兄弟 conversation 的命中、分叉之后的事实、其他会话的标识不可寻址；关停前已提交证据可在显式恢复时完成同一调用的剩余配对。停止/到期优先，关闭只留检查点，迟到结果不能提交成功；冷开、重绑、轮询、只读查询不得触发执行或重扫外部目录。

`search_skills`、`load_skill` SHALL 全局保留给 SDK。新登记、装配或热更新须拒绝普通本机工具或带来源前缀后使用任何一个保留名的 MCP 工具，即使目标 `Profile` 未配置任何技能。失败热更新或重绑不发布部分新注册面。新系统身份必须来自受信冻结事实，不能从 tool name、schema 相似性或模型参数猜测。系统调用的派发事实已登记但结果未提交时，恢复按原身份收束中断/结果未知，不自动重做搜索或加载；已提交证据可补尚缺的配对。

#### Scenario: 已提交命中后外部目录变更或进程关闭

- **WHEN** 技能证据已落盘，配对前进程关闭，原外部目录被删除，另一分支或 child 已成功加载同名 ID
- **THEN** 冷开零采样零工具，显式恢复只按原身份和本会话已落盘的不可变证据/产物记录续配对，不借用其他命中、不访问外部目录。若取消决定已提交或期限已到则先收尾，迟到元数据或正文不能成为成功

#### Scenario: 宿主尝试注册与技能系统工具同名的业务工具

- **WHEN** 宿主在装配期或热更新期尝试注册名为 `search_skills` 或 `load_skill` 的业务工具或 MCP 工具
- **THEN** 无论部署是否启用技能发现都在任何新请求之前以 `400 reserved-tool-name` 拒绝冲突，且既有注册面完好无损
