## MODIFIED Requirements

### Requirement: 完整的父子安全边界
每个 `Session` SHALL 仅在会话级时间线上公布可由已提交事实确定性重建的分支安全点（初始空历史边界、或会话内全部对话已完成工具回执配对与本地子工作收尾的静止闭合边界），SHALL NOT 将未配对的半截工具调用、未校验候选或单条中间消息暴露为分叉安全点。

#### Scenario: 工具批次运行中途不产生半闭合安全点
- **WHEN** 会话已完成第 1 轮闭合，第 2 轮工具仍在运行尚未配对完成时宿主查询 `listSafePoints`
- **THEN** 返回列表包含初始边界与第 1 轮闭合点，不包含第 2 轮未收口中间态

### Requirement: 分支准备与执行接纳分离
对 `Session` 调用 `rewind` SHALL 仅在会话级持久分支树上原子创建并切换至指向目标安全点的新分支（新分支不继承截点之后的旧排队输入或未决调用），SHALL NOT 自动隐式触发模型请求；后续推理统一由宿主向该新分支显式提交新一轮输入启动。

#### Scenario: 执行 rewind 后对话保持静止直至宿主提交新输入
- **WHEN** 宿主对处于 `'idle'` 的会话执行 `rewind` 切回早期安全点
- **THEN** 新分支原子生效且会话内对话保持 `'idle'` 零模型请求，直至宿主在新分支上提交新输入才开启新轮次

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

### Requirement: 索引读取等价于固定历史版本

服务 MAY 使用由持久记录派生的索引直接定位历史、范围、消息摘要、工具事实与上下文，无需每次逐节点重放完整分支。索引结果 SHALL 与所选分支、head、conversation 及完整状态版本的原始路径语义一致，不能以消息数量、共享消息内容或当前索引代替冻结身份。共享历史上的新追加、摘要采用、分叉及 `rewind` 后同消息下标覆写（如新分支重写 `conv:<cid>:msg:<index>`）MUST NOT 改变旧请求、安全点、冻结分支快照或分页结果；衍生索引中的消息元数据、工具元数据、请求元数据与用量元数据 MUST 按提交序号与分支可见性解析（三语言对任意历史冻结分支统一按该分支谱系可见提交集合解析最大可见版本；对无时间线节点的会计请求与尝试记录，按各分支起始序号区间映射归属分支并与目标分支谱系截断界对齐可见性，冷回退重放不得丢弃被 `rewind` 墓碑覆盖的早期历史版本；不可变外置响应正文浅结果水合按全局最新非空记录解析），确保 `messagesPage`、`messageSummaries`、`turns`、`toolFacts`、`toolFactsByRefs`、`readArtifact` 与 `listSafePoints` 在当前分支与任意历史冻结分支上、无论是否存在衍生索引均产出逐字节等价结果（未知 `branchId` 一律报 **`404 branch-not-found`**）。

执行 `Session.rewind(pointId)` 建立并选中新分支前，三语言 MUST 严格执行统一的前置兼容性守卫与目标分支完整性/漂移门禁：
- **入口兼容守卫**：三语言 `rewind()` 入口 MUST 先校验当前会话 `compatible === true`（已处于冷漂移状态的会话须先由宿主显式 `rebind()`，否则直接拒绝返回 `409 implementation-incompatible`）；
- **目标分支引用完整性核验**：校验目标安全点快照的 `session:meta.rootProfileId` 及目标分支可见全部对话（**含已关闭对话**）的 `profileKey` 存在于当前 `HostSurface.profiles`、`activeBinding.model` 存在于当前 `HostSurface.modelCatalog` 且满足对应 `Profile.models.allowed`、非空 `activeBinding.instructionPreset` 存在于 `profile.instructionPresets`、非空 `activeBinding.settlePreset` 存在于 `profile.completion.settlePresets`；
- **v6 单哈希结构漂移门禁**：按统一集合口径比较当前活跃分支已覆盖实体集合（`liveSeeds = { rootProfileId } ∪ { 活跃分支可见对话 profileKey }`，`liveModels = { p.models.default | p ∈ liveSeeds } ∪ { 活跃分支对话 activeBinding.model }`）与目标安全点分支实体集合：若目标分支重引入了当前活跃分支未覆盖的 Profile 或模型，且目标安全点记录的结构绑定指纹 `boundHash` 与基于当前注册面计算的目标分支指纹不等（Schema v6 单哈希保守边界），MUST 判定结构漂移；
- 上述任一不满足时，三语言 MUST 一律在提交 `forkNode` 前原子拒绝并返回 **`409 implementation-incompatible`**（附结构化缺失或漂移诊断 `details`，不切换分支、不修改当前会话状态）。

校验通过后执行 `rewind(pointId)` 建立并选中新分支时，三语言 MUST 统一在 `next_seq` 写入显式 `forkNode`（`parent = targetNodeId`、`kind = "rewind"`、不发新安全点，使新分支恒满足 `head !== baseHead` 且 `headSeq === createdSeq > baseSeq`），并在该原子批次内同步保留最新会话全局 `session:meta.{metadata, updatedAt, limitOverrides/maxSessionTokens}`、将 `foregroundConversationId` 恢复为目标安全点快照以及完成 `binding` 对账。

索引 SHALL 只发布完整持久提交所对应的状态，并能从原日志重建；缺失原始前驱、消息或产物引用仍按损坏处理，不因存在派生索引而忽略。直接读取摘要及未压缩尾部时，覆盖范围内必须保留的输入原文与单元归属仍 SHALL 按原合同完整保留。

#### Scenario: 共享前缀后在新分支追加
- **WHEN** B 共享 A3 的历史版本，A 已有 A4，B 随后追加 B4，旧请求及游标仍引用 A3 或 A4
- **THEN** B 只见继承前缀与 B4，旧读取仍返回各自原内容；不得通过修改共享末块或复用较长范围的聚合结果泄漏 A4/B4

#### Scenario: rewind 后在新分支重写同一消息下标时索引分页与摘要精确隔离双分支
- **WHEN** 分支 A 写出 `msg:0..4`（其中 `msg:3` 为带 `responseRef` 的助手回复 `"branch-A"`），宿主调用 `updateMetadata({ title: 'Edited' })` 后回退至 `msg:2` 创建分支 B 并写出新的 `msg:3`（`"branch-B"`），随后分别在暖索引与删除衍生索引冷开下查询分支 B 与冻结分支 A 的 `messagesPage`、`messageSummaries`、`turns`、`toolFacts`、`toolFactsByRefs` 与 `readArtifact`
- **THEN** 三语言均在分支 B 返回 `"branch-B"` 且保留最新 `session:meta.metadata`（`{ title: 'Edited' }`）、在冻结分支 A 返回 `"branch-A"`，按冻结分支解析默认 `foregroundConversationId` 与对话存在性，且有无衍生索引两种路径下所有字段与 `preview` 逐字节一致；未知 `branchId` 全部返 `404 branch-not-found`

#### Scenario: rewind 目标冻结分支引用了已通过 updateSurface 退役的 Profile、模型或预设时三语言统一报 409 implementation-incompatible
- **WHEN** 分支 A 上的对话（含已关闭子对话）使用了已退役的模型 `m_old`、Profile `p_old` 或预设 `preset_old`（经切至不含它们的分支 B 后由 `updateSurface` 合法退役），另测已冷漂移会话（`compatible === false`）直接调用 `rewind`，宿主尝试 `session.rewind()` 切回分支 A 的安全点
- **THEN** 三语言均在提交 `forkNode` 前原子拒绝并返回 `409 implementation-incompatible`（附结构化缺失或漂移诊断 `details`），当前活跃分支 B 完好无损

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

### Requirement: 冻结请求与压缩不跟随 current
在途异步压缩 `sideband` 在启动时 SHALL 固定目标分支 `branchId` 与 `snapshotSeq`。若压缩采样期间宿主执行 `Session.rewind()` 将会话当前活跃分支切换到了新分支 `alt`：
- 原分支的在途压缩结果 SHALL NOT 污染 `alt` 分支；
- 新分叉出的 `alt` 分支若其分叉点序号大于等于父分支已提交 `CompactionView.coveredThroughSeq`，SHALL 零拷贝继承该视图并拼接分叉点之前的剩余尾部；若分叉点落在被压缩范围内部（`< coveredThroughSeq`），SHALL 自动回退至覆盖范围不超过分叉点的更早祖先 `CompactionView`（无更早视图时回退至原始单元序列）。

#### Scenario: 回退到已被折叠区间内部的安全点时自动解除越界压缩视图
- **WHEN** 主分支已在 `u_10` 处提交压缩视图，宿主调用 `rewind` 回退至 `u_4` 创建新分支 `alt`
- **THEN** `alt` 分支不沿用覆盖到 `u_10` 的压缩视图，而是精确还原 `u_1..u_4` 的完整上下文

### Requirement: 共同控制与读取字段
三语言原生 SDK SHALL 在统一的 `Session` 编程接口上提供语义一致的分支控制与读取原语（不再硬编码绑定 `/channels/{channel}/...` HTTP 路由）：
- `listSafePoints({ branchId?, limit?, cursor? })`：返回 `{ items, branch: { branchId, head }, untilCommit, cursor? }`，其中安全点类型统一标识为初始边界点或轮次闭合安全点；
- `rewind({ operationId, pointId, expectedHead: { branchId, head } })`：原子分叉切换并支持同参数 `operationId` 幂等重放，分支头不匹配时返回 `stale-branch` 冲突错误，会话不兼容或目标安全点快照缺失所需注册面实体/发生结构漂移时返回 `409 implementation-incompatible`。

#### Scenario: 并发分支头推进导致 expectedHead 失配时拒绝过期 rewind
- **WHEN** 宿主基于旧 `head` 发起 `rewind`，而该分支此前刚提交了新轮次使 `head` 前移
- **THEN** `rewind` 原子拒绝并返回 `stale-branch` 结构化错误，当前分支不受破坏
