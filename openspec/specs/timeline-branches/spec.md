# Timeline 分支

共同 Schema：`timeline-branches@2.0.0`。

## Purpose
规定统一 Session 内各 Conversation 在同一 session timeline 上从安全边界分叉、冻结原分支、显式接纳后续执行，以及固定历史、上下文投影、幂等和恢复的共同合同。原生数据结构由各语言实现规格规定。

## Requirements

### Requirement: 不可变历史上的分叉

服务 SHALL 将 rewind 定义为从同一 session 的安全点建立并选中新分支，同时冻结原当前分支。原路径、消息身份、输入终态、调用事实及用量 MUST 保留；所选分支的有效历史包含截点及其祖先，排除截点之后的旧路径。冻结分支只读，沿它继续须再建立新分支，不提供直接重新激活或合并。

#### Scenario: 从 A3 分叉
- **WHEN** 原路径为 A1、A2、A3、A4，调用方从安全点 A3 建立 B 并随后产生 B4
- **THEN** B 的有效历史是 A1、A2、A3、B4，A 的历史仍为 A1、A2、A3、A4；共享前缀保留原身份，A4 不进入 B 的模型上下文或业务进度

#### Scenario: 再次从冻结分支选择安全点
- **WHEN** 当前为 B，调用方选择冻结 A 上仍可访问的安全点
- **THEN** 冻结 B 并创建新的 C，A 保持冻结；不删除 B 的结果，也不复活 A 的原执行

### Requirement: 完整的父子安全边界
每个 `Session` SHALL 仅在会话级时间线上公布可由已提交事实确定性重建的分支安全点（初始空历史边界、或会话内全部对话已完成工具回执配对与本地子工作收尾的静止闭合边界），SHALL NOT 将未配对的半截工具调用、未校验候选或单条中间消息暴露为分叉安全点。

#### Scenario: 工具批次运行中途不产生半闭合安全点
- **WHEN** 会话已完成第 1 轮闭合，第 2 轮工具仍在运行尚未配对完成时宿主查询 `listSafePoints`
- **THEN** 返回列表包含初始边界与第 1 轮闭合点，不包含第 2 轮未收口中间态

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

### Requirement: 分支准备与执行接纳分离
对 `Session` 调用 `rewind` SHALL 仅在会话级持久分支树上原子创建并切换至指向目标安全点的新分支（新分支不继承截点之后的旧排队输入或未决调用），SHALL NOT 自动隐式触发模型请求；后续推理统一由宿主向该新分支显式提交新一轮输入启动。

#### Scenario: 执行 rewind 后对话保持静止直至宿主提交新输入
- **WHEN** 宿主对处于 `'idle'` 的会话执行 `rewind` 切回早期安全点
- **THEN** 新分支原子生效且会话内对话保持 `'idle'` 零模型请求，直至宿主在新分支上提交新输入才开启新轮次

### Requirement: 身份与实际消耗不回退

requestId SHALL 在整个 session 内去重，原输入的查询、重复提交及终态保持原身份和分支。新续行使用新的 submission/turn/请求/调用身份及自己的接纳时间、期限和有限预算；同一新执行恢复时不得刷新。真实 attempt、usage 和旧额度记录 MUST 保留，不因分叉减少累计用量，不将共享历史计为再次调用。

#### Scenario: 在新分支重试旧 requestId
- **WHEN** 调用方在 B 提交已属于 A 的 requestId
- **THEN** 幂等返回 A 的原记录，不占 B 的名额、不在 B 执行，也不改变 A 的期限或终态

#### Scenario: 从已过期的原流程建立新续行
- **WHEN** 原 submission 已过期并收尾，调用方从其合法历史点建立分支并显式接纳新 requestId
- **THEN** 新执行按新接纳时刻计算有限期限与预算，原过期状态、调用计数和已知 usage 保留

### Requirement: 当前分支的会话摘要
查询 `Session` 摘要视图 SHALL 返回其当前活跃分支 `{ branchId, head }`，查询各 `Conversation` 视图返回其生命周期状态（`idle | active | paused | closed`）与布尔活跃标记，且状态严格由该分支自身在途工作派生，不将从父分支继承的历史终态误判为新分支正在执行，也不再区分固定通道形状。

#### Scenario: 刚完成分叉且尚未提交新输入的新分支摘要显示非活跃空闲态
- **WHEN** 从已完成多轮交互的主分支分叉出新分支 `b2` 后立即读取会话与对话摘要
- **THEN** 摘要准确反映当前分支为 `b2` 且对话处于非活跃 `'idle'` 状态

### Requirement: 路径固定的分支历史读取
每个 `Session` 维护统一会话级不可变时间线分支树（记录各分支节点链、分叉关系与各对话在该分支下的消息/工具事实视图）。按指定分支 ID 或历史点读取任意对话的消息、工具事实与产物时，SDK SHALL 严格固定该分支快照的确定性序列，SHALL NOT 附加外部业务主体来源重授权。

#### Scenario: 分支切换后按旧分支 ID 仍能确定性读取原路径历史
- **WHEN** 会话从分支 `main` 的第 4 步回退分叉出 `alt` 并向前推进后，宿主显式指定读取 `main` 分支历史
- **THEN** 返回序列精确还原 `main` 分支上的全部已提交消息，不受 `alt` 分支后续写入影响

### Requirement: 提交历史与模型上下文分开投影
每个分支的持久提交历史（不可变原始消息节点树）与组装给模型的有效上下文视图（`CompactionView(<= coveredThroughSeq) + RawTail(> coveredThroughSeq)`）SHALL 严格分层存储与投影：选择性跨度压缩仅演进分支关联的 `CompactionView` 索引，绝不改写或截断分支的提交历史链。

#### Scenario: 多次递进压缩后原始分支节点哈希与序号保持恒定
- **WHEN** 同一分支连续经历两代选择性跨度压缩
- **THEN** 底层全部历史节点的持久序号与内容保持逐字节不变，仅分支活跃 `CompactionView` 指针向前推进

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

### Requirement: 压缩范围使用原始历史身份
`CompactionPlanSchema` 及落盘的 `CompactionView` 中记录的所有保留（`keep`）与折叠（`compact`）区间边界，SHALL 统一锚定到底层不可变的闭合上下文单元身份与物理提交序号 `snapshotSeq`，不依赖易变的运行时数组临时偏移量。

#### Scenario: 拼接尾部新消息或二次压缩时原单元身份引用稳定不漂移
- **WHEN** 第二代压缩同时引用第一代保留下来的原始单元 `u_6` 与新增单元 `u_15`
- **THEN** `u_6` 与 `u_15` 均映射到各自唯一持久的底层单元身份，精读与回退定位零偏差

### Requirement: 冻结请求与压缩不跟随 current
在途异步压缩 `sideband` 在启动时 SHALL 固定目标分支 `branchId` 与 `snapshotSeq`。若压缩采样期间宿主执行 `Session.rewind()` 将会话当前活跃分支切换到了新分支 `alt`：
- 原分支的在途压缩结果 SHALL NOT 污染 `alt` 分支；
- 新分叉出的 `alt` 分支若其分叉点序号大于等于父分支已提交 `CompactionView.coveredThroughSeq`，SHALL 零拷贝继承该视图并拼接分叉点之前的剩余尾部；若分叉点落在被压缩范围内部（`< coveredThroughSeq`），SHALL 自动回退至覆盖范围不超过分叉点的更早祖先 `CompactionView`（无更早视图时回退至原始单元序列）。

#### Scenario: 回退到已被折叠区间内部的安全点时自动解除越界压缩视图
- **WHEN** 主分支已在 `u_10` 处提交压缩视图，宿主调用 `rewind` 回退至 `u_4` 创建新分支 `alt`
- **THEN** `alt` 分支不沿用覆盖到 `u_10` 的压缩视图，而是精确还原 `u_1..u_4` 的完整上下文

### Requirement: 冻结分支拒绝迟到提交

每次异步结果采用 SHALL 核对原执行的分支、输入/turn 和调用资格。失效的模型、工具、摘要或父流程回调 MUST NOT 修改冻结分支，也不得借当前分支标记写入新分支。资格核对不替代切换前的本地收尾。

#### Scenario: 旧回调在切换后返回
- **WHEN** 一个已失效的旧调用在 B 选中后尝试提交 A 的结果
- **THEN** 拒绝该业务提交，A 的终态与 B 的历史、进度均保持不变，不把该返回值标成新执行成功

### Requirement: 共同控制与读取字段
三语言原生 SDK SHALL 在统一的 `Session` 编程接口上提供语义一致的分支控制与读取原语（不再硬编码绑定 `/channels/{channel}/...` HTTP 路由）：
- `listSafePoints({ branchId?, limit?, cursor? })`：返回 `{ items, branch: { branchId, head }, untilCommit, cursor? }`，其中安全点类型统一标识为初始边界点或轮次闭合安全点；
- `rewind({ operationId, pointId, expectedHead: { branchId, head } })`：原子分叉切换并支持同参数 `operationId` 幂等重放，分支头不匹配时返回 `stale-branch` 冲突错误，会话不兼容或目标安全点快照缺失所需注册面实体/发生结构漂移时返回 `409 implementation-incompatible`。

#### Scenario: 并发分支头推进导致 expectedHead 失配时拒绝过期 rewind
- **WHEN** 宿主基于旧 `head` 发起 `rewind`，而该分支此前刚提交了新轮次使 `head` 前移
- **THEN** `rewind` 原子拒绝并返回 `stale-branch` 结构化错误，当前分支不受破坏

### Requirement: 分支操作不撤销外部效果

服务 SHALL 保留工具副作用与本地历史选择的区别。rewind 不承诺撤销远端动作、文件变化、模型消耗或未知结果；新分支主动发起的工具调用是新的业务动作，既有不安全动作恢复规则继续成立。

#### Scenario: 旧分支已经执行外部动作
- **WHEN** A4 已执行工具而调用方从 A3 建立 B
- **THEN** A4 的事实和费用仍可追溯，服务不自动补偿或重发该动作，不把 B 的选中解释成外部状态已经回滚

### Requirement: 召回范围属于声明调用的冻结请求
召回 SHALL 严格限定在本次 `ToolCall` 所属会话、当前活动分支祖先路径及目标 `Conversation` 内，绝不跨会话、跨分支或跨对话越权读取：
- **Search 语料与水位快照**：Search 模式仅索引当前活动 `CompactionView` 中 `kind === "compact"` 条目的叶级原子单元 `u_<N>`（按消息/调用级反回声剔除 `recall_context`/`read_artifact` 记录，排除未折叠的 `keep`/`RawTail`）；签名游标 `nextCursor` 采用 5 段格式 `rc1.<mac22>.<wmTag11>.<watermark_b36>.<rank_b36>`，绑定 `(conversationId, wmTag11, query, watermarkMsgIndex, nextRank)`（128 位 MAC + 64 位水位消息指纹），翻页时固定冻结于 `endMsgIndex <= watermarkMsgIndex`，使前向分支上的并发后台压缩（追加更新的 `c_k`）不会令旧游标失效或引发排名抖动；当水位不再位于当前分支 `compact` 跨度内或 `wmTag11` 与当前分支水位消息不符（含 `rewind` 回退到水位之前或新分支覆写重新压缩）时拒绝旧游标并报 `400 invalid-arguments { field: "cursor", reason: "stale-cursor" }`；
- **Range 单元坐标与 MessageSlice 物理索引**：Range 模式基于当前活动分支逻辑叶单元与多代 `summaryRanges` 解析 `u_<N>` / `c_<N>` 坐标（缺失或已回退单元报 `404 recall-not-found`）；MessageSlice 模式基于当前分支稳定的物理 0-based `messageIndex`（及可选 `callId`）读取非 `system` 消息原文、`call.continuation` 底层完整产物或 `call.rawArguments`（跨冷重开与前向压缩持久稳定，已回退或跨对话索引报 `404 recall-not-found`）。

#### Scenario: fork 与并发后台压缩下保持游标稳定与分支严格隔离
- **WHEN** 分支 `A` 在第 1 页搜索拿到 `nextCursor` 后后台异步压缩提交了新的 `c_2`（覆盖更晚消息），随后 `A` 持 `nextCursor` 翻第 2 页；另将 `A` `rewind` 至 `watermarkMsgIndex` 之前形成分支 `B`，并在 `B` 复用旧游标或尝试读取仅存在于 `A` 的 `messageIndex`
- **THEN** `A` 第 2 页零 `404`、零重复零遗漏地完成冻结水位分页；`B` 拒绝旧游标（`stale-cursor`）且对仅属 `A` 的 `messageIndex` 与单元坐标统一报 `404 recall-not-found`

### Requirement: 检索、合成、再交付均复核原材料
在已启用压缩或分支切换的 `Conversation` 中执行上下文召回或产物续读时，运行时 SHALL 严格校验目标原材料确实隶属于当前请求所在的 `Conversation` 分支祖先路径，防止跨分支混入，且 SHALL NOT 执行宿主业务 IAM 撤权拦截。

#### Scenario: 分支回退后召回不会混入已被抛弃旁路分支的历史消息
- **WHEN** 分支 `A` 在第 6 步产生消息 `M6`，回退至第 3 步创建分支 `B` 后触发历史召回（Search、Range 或 MessageSlice）
- **THEN** 分支 `B` 的召回检索与读取范围严格限制在公共前缀 `1..3` 及 `B` 自身后续节点，绝不返回旁路 `M6`

### Requirement: 同轮打断的分支路径与安全点

服务 SHALL 将打断输入、失效决定、说明位置和续采认领绑定在接纳时的当前分支、同一主 conversation 与精确 turn。`pending`、旧 attempt 的有限收尾、认领与新冻结请求均处在活动轮内，不产生安全点。新 `rewind` SHALL 在创建安全点前最终复核原轮的未结工作及后代。此时仍有 pending、收尾、认领、续采或未结后代时，返回 409 `rewind-busy`，不生成安全点，不自动丢弃、迁移或认领输入。`whenIdle` 仍等待本地驱动与收尾；`rebind` 和空闲 `compact` 对开放工作分别返回 `session-busy` 和 `compaction-busy`。

打断说明 SHALL 绑定原路径和生效批分配的全卷连续物理消息位置，可在公开历史和固定游标中读取；后来的用户消息、摘要或新分支不得重新编号或挪动它。从该轮以前的安全点分叉，新的历史排除本轮打断与后缀；从本轮完全收尾的安全点分叉，可读取该截点路径上的已提交说明和已纳入消息。两种情况均不继承运行中的 pending、队列、失效信号或续采义务。物理 session 用量保留，冻结分支上的原输入仍可按原 ID 读取或幂等重提。

#### Scenario: 冷开 pending 后请求分叉

- **WHEN** 失效批已提交，重开后未 recover 就从更早的合法安全点请求 rewind
- **THEN** 返回 `rewind-busy`，输入仍为 pending、没有用户消息且零模型派发；该打断的提交点也不会作为新安全点列出

#### Scenario: 从打断轮前后两个安全点分叉

- **WHEN** T 成功认领并完全收尾后，分别从 T 之前及 T 结束的安全点建立分支
- **THEN** 第一条路径排除 T 的说明与用户消息，第二条保留各一次；两条路径均无待认领输入和重发的 attempt；原固定游标、旧请求 payload 和物理用量各保留其原范围

### Requirement: 完整分支拓扑枚举（branches）
`Session` 与 `SessionInspector` SHALL 同步暴露纯只读分支枚举方法 `branches()`，使宿主无需直接扫描 `journal.jsonl` 即可获取会话内全部活跃与冻结分支的确定性拓扑摘要：
- 返回按 **`(createdSeq ASC, branchId ASCII ASC)`** 排序的 `BranchSummary[]`，每项包含三语言完全一致的字段：`{ branchId, head, baseHead, headSeq, baseSeq, createdSeq, frozen, isCurrent }`（均直接从 `timeline.branches`、`timeline.nodes` 与 `timeline.current` 派生，零 `journal.jsonl` 正文 `pread`）；
- 三语言统一在 `rewind(pointId)` 落盘 `forkNode` 使每个 `rewind` 分支均满足 `head !== baseHead` 且 `headSeq >= createdSeq > baseSeq`；`isCurrent` 仅对 `timeline.current.branchId` 为 `true`，所有已冻结旧分支 `frozen === true`；空会话初始单分支亦稳定返回 1 项。

#### Scenario: 多次 rewind 后 branches() 按确定顺序返回活跃与全部冻结分支拓扑
- **WHEN** 会话在主分支 A 完成 2 轮后从 P1 `rewind` 建立分支 B，再从冻结分支 A 的 P2 `rewind` 建立分支 C，随后分别通过 `session.branches()` 与 `inspector.branches()` 查询
- **THEN** 两者均零正文 `pread` 返回按 `(createdSeq, branchId)` 排序的 `[A, B, C]`，其中仅 C 的 `isCurrent === true` 且 `frozen === false`，A 与 B 的 `frozen === true` 且三语言对 B/C 的 `head !== baseHead` 与 `headSeq >= createdSeq > baseSeq` 逐字段精确一致
