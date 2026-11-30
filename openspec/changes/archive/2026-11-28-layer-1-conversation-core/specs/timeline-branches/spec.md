## MODIFIED Requirements

### Requirement: 完整的父子安全边界
每个 `Conversation` SHALL 仅公布可由已提交事实确定性重建的分支安全点（初始空历史边界、或已完成全部工具回执配对与本地子工作收尾的轮次闭合边界），SHALL NOT 将未配对的半截工具调用、未校验候选或单条中间消息暴露为分叉安全点。

#### Scenario: 工具批次运行中途不产生半闭合安全点
- **WHEN** 对话已完成第 1 轮闭合，第 2 轮工具仍在运行尚未配对完成时宿主查询 `listSafePoints`
- **THEN** 返回列表包含初始边界与第 1 轮闭合点，不包含第 2 轮未收口中间态

### Requirement: 分支准备与执行接纳分离
对 `Conversation` 调用 `rewind` SHALL 仅在持久分支树上原子创建并切换至指向目标安全点的新分支（新分支不继承截点之后的旧排队输入或未决调用），SHALL NOT 自动隐式触发模型请求；后续推理统一由宿主向该新分支显式提交新一轮输入启动。

#### Scenario: 执行 rewind 后对话保持静止直至宿主提交新输入
- **WHEN** 宿主对处于 `'idle'` 的对话执行 `rewind` 切回早期安全点
- **THEN** 新分支原子生效且对话保持 `'idle'` 零模型请求，直至宿主在新分支上提交新输入才开启新轮次

### Requirement: 当前分支的会话摘要
查询 `Conversation` 摘要视图 SHALL 返回其当前活跃分支 `{ branchId, head }`、生命周期状态（`idle | active | paused | closed`）与布尔活跃标记，且状态严格由该分支自身在途工作派生，不将从父分支继承的历史终态误判为新分支正在执行，也不再区分固定通道形状。

#### Scenario: 刚完成分叉且尚未提交新输入的新分支摘要显示非活跃空闲态
- **WHEN** 从已完成多轮交互的主分支分叉出新分支 `b2` 后立即读取对话摘要
- **THEN** 摘要准确反映当前分支为 `b2` 且处于非活跃 `'idle'` 状态

### Requirement: 路径固定的读取与来源授权
每个 `Conversation` 维护自己独立的不可变消息有向无环分支树（`conv:<cid>:branch:<branchId>`）。按指定分支 ID 或历史点读取消息、工具事实与产物时，SDK SHALL 严格固定该分支快照的确定性序列，SHALL NOT 附加外部业务主体来源重授权。

#### Scenario: 分支切换后按旧分支 ID 仍能确定性读取原路径历史
- **WHEN** 对话从分支 `main` 的第 4 步回退分叉出 `alt` 并向前推进后，宿主显式指定读取 `main` 分支历史
- **THEN** 返回序列精确还原 `main` 分支上的全部已提交消息，不受 `alt` 分支后续写入影响

### Requirement: 共同控制与读取字段
三语言原生 SDK SHALL 在统一的 `Conversation` 编程接口上提供语义一致的分支控制与读取原语（不再硬编码绑定 `/channels/{channel}/...` HTTP 路由）：
- `listSafePoints({ branchId?, limit?, cursor? })`：返回 `{ items, branch: { branchId, head }, untilCommit, cursor? }`，其中安全点类型统一标识为对话初始点或轮次闭合安全点；
- `rewind({ operationId, pointId, expectedHead: { branchId, head } })`：原子分叉切换并支持同参数 `operationId` 幂等重放，分支头不匹配时返回 `stale-branch` 冲突错误。

#### Scenario: 并发分支头推进导致 expectedHead 失配时拒绝过期 rewind
- **WHEN** 宿主基于旧 `head` 发起 `rewind`，而该分支此前刚提交了新轮次使 `head` 前移
- **THEN** `rewind` 原子拒绝并返回 `stale-branch` 结构化错误，当前分支不受破坏

### Requirement: 检索、合成、再交付均复核原材料
在已启用压缩或分支切换的 `Conversation` 中执行上下文召回、辅助合成或产物续读时，运行时 SHALL 严格校验目标原材料确实隶属于当前冻结请求所在的 `Conversation` 分支祖先路径，防止跨分支幻觉混入，且 SHALL NOT 执行宿主业务 IAM 撤权拦截。

#### Scenario: 分支回退后召回不会混入已被抛弃旁路分支的历史消息
- **WHEN** 分支 `A` 在第 6 步产生消息 `M6`，回退至第 3 步创建分支 `B` 后触发历史召回
- **THEN** 分支 `B` 的召回检索范围严格限制在公共前缀 `1..3` 及 `B` 自身后续节点，绝不返回旁路 `M6`
