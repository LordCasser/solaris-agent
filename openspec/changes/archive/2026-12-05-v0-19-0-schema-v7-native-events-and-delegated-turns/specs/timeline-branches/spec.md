## MODIFIED Requirements

### Requirement: 当前分支收尾后切换

服务 SHALL 在同一个串行提交边界核对当前分支没有未终结输入、排队输入、在途调用、未结案委派、关闭屏障、父流程回调或待提交辅助工作，并比较调用方提供的当前分支及 head。忙时三语言 MUST 统一拒绝并返回 **`409 rewind-busy`**（严禁返回 `session-busy`）；`timeline.current` 缺失损坏时三语言统一返回 **`503 corrupt-session`**；未知目标安全点三语言统一返回 **`404 rewind-point-not-found`**；rewind 不隐式取消、等待自动恢复或派发工具。blocked、连接关闭和查询不等于业务收尾。

#### Scenario: 有排队输入或正在收尾的调用
- **WHEN** 目标历史点合法，但当前分支仍有 queued 输入、活跃对话或取消后的本地收尾
- **THEN** 三语言统一返回 `409 rewind-busy`，不创建分支；调用方可通过原取消和查询入口完成收尾后重新请求

#### Scenario: 新输入与 rewind 竞争
- **WHEN** 两者都检查了同一空闲分支，随后竞争提交
- **THEN** 新输入先提交则 rewind 被以 `409 rewind-busy` 拒绝；rewind 先提交则绑定旧 branchId 的新输入被拒绝，不转移到新分支

### Requirement: 分叉的持久原子性与幂等

服务 SHALL 在一次持久提交内完成原分支冻结、新分支起点、当前标记及 rewind 回执，提交确认后才发布 surface。`operationId` 在 session 内唯一并**同时绑定 `pointId` 与 `expectedHead`（`{ branchId, head }`）**；相同 ID 和相同 `(pointId, expectedHead)` SHALL 幂等返回原回执，不再次切换，相同 ID 而 `pointId` 或 `expectedHead` 任一不同 SHALL 三语言统一返回 **`409 request-id-conflict`**。两个不同操作竞争同一 `expectedHead`，至多一个成功（失配报 `409 stale-branch`）。

`operationId` SHALL 与 `requestId` 使用相同的身份格式：1–128 个 ASCII 字符，首字符为字母或数字，后续允许字母、数字、`_`、`.`、`:`、`-`，即 `^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`；非法值（含空串、非法字符或超过 128 字符）三语言 MUST 在控制入口统一返回 **`400 invalid-request-id`**，且不追加事实、不发布新分支或回执。内部回执键前缀不得缩短该范围。该格式只约束身份编码，客户端仍不得从其内容推断路径。

#### Scenario: 操作身份边界与冷重试
- **WHEN** 调用方用合法的 128 字符 `operationId` 完成 rewind 后冷重开，以原 ID 和相同 `pointId`/`expectedHead` 重试、以原 ID 与不同 `expectedHead` 重试，或以 129 字符、空串或不符合字符格式的新 ID 操作
- **THEN** 同参原 ID 幂等返回原回执，不再次切换；不同 `expectedHead` 返回 `409 request-id-conflict`；非法 ID 在三语言均返回 `400 invalid-request-id` 且零事实发布

#### Scenario: 回执丢失后当前分支已经推进
- **WHEN** 创建 B 的完整提交已保存，B 已推进或已切到 C，调用方重试原 operationId 和参数
- **THEN** 返回原 B 的回执，不新建分支、不回退 B 的 head、不切走 C；回执表示原提交结果而非此刻 current

#### Scenario: 写入中断
- **WHEN** rewind 写入在完整批次之前失败，或完整批次保存后进程在返回前退出
- **THEN** 前者不发布切换，重开按原尾部修复规则保留旧状态；后者重开得到同一新分支和原回执，不出现部分冻结或部分切换

### Requirement: 索引读取等价于固定历史版本

服务 MAY 使用由持久记录派生的索引直接定位历史、范围、消息摘要、工具事实与上下文，无需每次逐节点重放完整分支。索引结果 SHALL 与所选分支、head、conversation 及完整状态版本的原始路径语义一致，不能以消息数量、共享消息内容或当前索引代替冻结身份。共享历史上的新追加、摘要采用、分叉及 `rewind` 后同消息下标覆写（如新分支重写 `conv:<cid>:msg:<index>`）MUST NOT 改变旧请求、安全点、冻结分支快照或分页结果；衍生索引中的消息元数据、工具元数据、请求元数据与用量元数据 MUST 按提交序号与分支可见性解析（三语言对任意历史冻结分支统一按该分支谱系可见提交集合解析最大可见版本；对无时间线节点的会计请求与尝试记录，按各分支起始序号区间映射归属分支并与目标分支谱系截断界对齐可见性，冷回退重放不得丢弃被 `rewind` 墓碑覆盖的早期历史版本；不可变外置响应正文浅结果水合按全局最新非空记录解析），确保 `messagesPage`、`messageSummaries`、`turns`、`toolFacts`、`toolFactsByRefs`、`readArtifact` 与 `listSafePoints` 在当前分支与任意历史冻结分支上、无论是否存在衍生索引均产出逐字节等价结果（未知 `branchId` 一律报 **`404 branch-not-found`**）。

执行 `Session.rewind(pointId)` 建立并选中新分支前，三语言 MUST 严格执行统一的前置兼容性守卫与目标分支完整性/漂移门禁（并遵循服务器 `bindingFallback` 策略）：
- **入口兼容守卫**：三语言 `rewind()` 入口 MUST 先校验当前会话 `compatible === true`（已处于冷漂移状态的会话须先由宿主显式 `rebind()`，否则直接拒绝返回 `409 implementation-incompatible`）；
- **目标分支引用完整性核验与 `bindingFallback` 解析**：校验目标安全点快照的 `session:meta.rootProfileId` 及目标分支可见全部对话（**含已关闭对话**）的 `profileKey` 存在于当前 `HostSurface.profiles`、非空 `activeBinding.instructionPreset` 存在于 `profile.instructionPresets`、非空 `activeBinding.settlePreset` 存在于 `profile.completion.settlePresets`；对已失效的 `(activeBinding.model, activeBinding.effort)`，调用服务器 `bindingFallback` 策略（`phase: 'rewind'`）：
  - 若策略为 `'strict'` 或自定义回调返回 `{ action: 'reject' }`，判定引用完整性失败，原子拒绝并返回 **`409 implementation-incompatible`**；
  - 若自定义回调返回非法决策或抛出异常，原子拒绝并返回 **`400 invalid-fallback-binding`**；
  - 若策略为 `'fallback'`（缺省）或自定义回调返回合法回落决策，计算每个对话回落后的有效绑定，并在后续 `forkNode` 原子提交批次中**仅对目标分支 `lifecycle !== 'closed'` 对话**物化写回回落后的 `activeBinding` 且为发生回落的未关闭对话发射携带 `fallbackReason` 的 `conversation_binding` 事件（已 `'closed'` 对话保持持久化不可变，仅以回落有效模型参与指纹对账与只读内存解析）；
- **v7 单哈希结构漂移门禁**：按统一集合口径比较当前活跃分支已覆盖有效实体集合与目标安全点分支（经 `bindingFallback` 解析后的）有效实体集合：若目标分支重引入了当前活跃分支未覆盖的 Profile 或模型（含自定义回调回落至当前活跃分支未覆盖的新模型），且目标安全点记录的结构绑定指纹 `boundHash` 与基于当前注册面计算的目标分支指纹不等（Schema v7 单哈希保守边界：一旦同时发生模型回落并重引入未覆盖实体，单哈希无法独立证明其余重引入实体未发生结构漂移，故确定性保守拒绝），MUST 判定结构漂移；而当目标分支经回落后的有效实体集合为当前活跃分支已覆盖集合的子集（`reintroducesEntity === false`）时，即使 `cutBinding.boundHash !== targetHash` 仍确定性放行；
- 上述任一不满足时，三语言 MUST 一律在提交 `forkNode` 前原子拒绝并返回 **`409 implementation-incompatible`**（附结构化缺失或漂移诊断 `details`，不切换分支、不修改当前会话状态）。

校验通过后执行 `rewind(pointId)` 建立并选中新分支时，三语言 MUST 统一在 `next_seq` 写入显式 `forkNode`（`parent = targetNodeId`、`kind = "rewind"`、不发新安全点，使新分支恒满足 `head !== baseHead` 且 `headSeq === createdSeq > baseSeq`），并在该原子批次内同步保留最新会话全局 `session:meta.{metadata, updatedAt, limitOverrides/maxSessionTokens}`、将 `foregroundConversationId` 恢复为目标安全点快照、仅对目标分支未 `'closed'` 对话物化任何 `bindingFallback` 回落绑定以及完成 `binding` 对账。

索引 SHALL 只发布完整持久提交所对应的状态，并能从原日志重建；缺失原始前驱、消息或产物引用仍按损坏处理，不因存在派生索引而忽略。直接读取摘要及未压缩尾部时，覆盖范围内必须保留的输入原文与单元归属仍 SHALL 按原合同完整保留。

#### Scenario: 共享前缀后在新分支追加
- **WHEN** B 共享 A3 的历史版本，A 已有 A4，B 随后追加 B4，旧请求及游标仍引用 A3 或 A4
- **THEN** B 只见继承前缀与 B4，旧读取仍返回各自原内容；不得通过修改共享末块或复用较长范围的聚合结果泄漏 A4/B4

#### Scenario: rewind 后在新分支重写同一消息下标时索引分页与摘要精确隔离双分支
- **WHEN** 分支 A 写出 `msg:0..4`（其中 `msg:3` 为带 `responseRef` 的助手回复 `"branch-A"`），宿主调用 `updateMetadata({ title: 'Edited' })` 后回退至 `msg:2` 创建分支 B 并写出新的 `msg:3`（`"branch-B"`），随后分别在暖索引与删除衍生索引冷开下查询分支 B 与冻结分支 A 的 `messagesPage`、`messageSummaries`、`turns`、`toolFacts`、`toolFactsByRefs` 与 `readArtifact`
- **THEN** 三语言均在分支 B 返回 `"branch-B"` 且保留最新 `session:meta.metadata`（`{ title: 'Edited' }`）、在冻结分支 A 返回 `"branch-A"`，按冻结分支解析默认 `foregroundConversationId` 与对话存在性，且有无衍生索引两种路径下所有字段与 `preview` 逐字节一致；未知 `branchId` 全部返 `404 branch-not-found`

#### Scenario: rewind 目标冻结分支引用了已通过 updateSurface 退役的 Profile、模型或预设时三语言统一报 409 implementation-incompatible
- **WHEN** 用例 A（`bindingFallback: 'strict'`）：分支 A 上的对话（含已关闭子对话）使用了已退役的模型 `m_old`、Profile `p_old` 或预设 `preset_old`（经切至不含它们的分支 B 后由 `updateSurface` 合法退役），另测已冷漂移会话（`compatible === false`）直接调用 `rewind`，宿主尝试 `session.rewind()` 切回分支 A 的安全点；用例 B（默认 `bindingFallback: 'fallback'`）：分支 A 使用了与分支 B 同 Profile 但不同模型 `m_old`（`m_old` 已退役且 `p.models.default` 为分支 B 覆盖的 `m_default`），分支 A 同时含一条已 `'closed'` 子对话与一条未关闭对话，宿主调用 `session.rewind()` 切回分支 A；另测默认 `'fallback'` 下退役 Profile `p_old` 或预设 `preset_old`
- **THEN** 用例 A 与退役 `p_old`/`preset_old` 场景下三语言均在提交 `forkNode` 前原子拒绝并返回 `409 implementation-incompatible`（附结构化缺失或漂移诊断 `details`），当前活跃分支 B 完好无损；用例 B 在默认 `'fallback'` 下 `rewind` 成功，仅对未关闭对话物化回落至 `m_default` 并发射携带 `fallbackReason: 'model-unavailable'` 的 `conversation_binding` 事件，已 `'closed'` 子对话保持持久化不可变

#### Scenario: 消息相同但摘要采用状态不同
- **WHEN** 两个完整状态引用同一组原始消息，其中一个尚未采用 S1，另一个已采用 S1 或新增停止说明
- **THEN** 各请求按各自冻结状态形成上下文，不因消息索引相同而共用最新摘要、说明或父检查点

#### Scenario: 压缩范围内仍保留必要输入与底层产物引用
- **WHEN** 服务经派生索引跳过被摘要替代的 assistant/tool 原文，但范围内包含必须保留的用户输入及产物引用
- **THEN** 用户原文与有效产物引用不会因索引快速读取而丢失，缺失底层持久记录仍明确报 `corrupt-session`

#### Scenario: 候选索引与持久提交失败
- **WHEN** 新历史索引已在内存中准备好，但对应批次未完整写入
- **THEN** 不将候选内容暴露给当前 surface、请求或分页；重开后从已完整保存的日志恢复相同逻辑历史

#### Scenario: 丢弃索引后重开
- **WHEN** session 关闭，进程内索引全部丢弃，随后按同一完整日志重新打开
- **THEN** 旧请求、历史分页、safe point 和分支引用得到相同内容与来源范围；原始链损坏仍被拒绝，不能重建为空历史继续

### Requirement: 召回范围属于声明调用的冻结请求

召回 SHALL 绑定本次 ToolCall 对应 answer 的 session 实例、分支、目标 conversation、固定 history head/提交上界及该 answer 实际使用的单一已采用压缩。replacement 使用其同批提交的采用关系及源请求冻结的真实历史端点，其他 answer 使用其准备版本。候选含该范围内已被替换的公开 `assistant` 正文、已配对的 `tool` 模型可见回执及持久化原生 `role: 'event'` 记录（`RecallItem.role` / `RecallPage.role` 统一包含 `'user' | 'assistant' | 'tool' | 'event'` 并在 `role === 'event'` 时透传 `event` 字段）。语料按完整工具交换核对闭合性，跳过已经逐字保留的输入、系统指令、私有 reasoning、参数、技能正文与未配对项；原业务回执所引用的附件按附件合同单独读取。查找、评分、邻居选择、命中数量和按 ref 读取均不得利用其它路径材料。

系统给出的精读引用 SHALL 在同一分支同一已采用范围内跨新请求及冷开保持稳定。发生新的滚动采用、分支切换、其他 session 或对话时，旧范围精读引用报 `recall-not-found`，新请求可以重新按问题定位。摘要中的普通 ID 只有在当前范围内可唯一归到可读正文时才能作为别名。不可达、不能唯一定位或无适用正文的合法 ref 均使用同一不可寻址结果。新记录必需关系损坏为 `corrupt-session`。

#### Scenario: fork 与采用提交先后不同
- **WHEN** A 的压缩覆盖共同祖先而实际采用在分叉以后，B 请求同一段历史；另有 child 使用父对话的 ref
- **THEN** B 的请求不能借用后来在 A 采用的摘要或 ref，child 不能读取父材料；在分叉截点已经采用的范围可由 B 在其自己的 scope 重新发现

#### Scenario: 两次滚动采用之间冷开
- **WHEN** 已保存 S1 的调用且后续 S2 覆盖更大范围，进程重开读取旧配对回执，同时新请求试用 S1 精读游标
- **THEN** 原回执仍可按原冻结边界重建并确定性读取；新请求拒绝旧游标，按问题搜索才返回 S2 的坐标
