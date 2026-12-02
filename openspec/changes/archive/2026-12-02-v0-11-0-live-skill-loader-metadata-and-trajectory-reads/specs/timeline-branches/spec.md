## MODIFIED Requirements

### Requirement: 索引读取等价于固定历史版本

服务 MAY 使用由持久记录派生的索引直接定位历史、范围、消息摘要、工具事实与上下文，无需每次逐节点重放完整分支。索引结果 SHALL 与所选分支、head、conversation 及完整状态版本的原始路径语义一致，不能以消息数量、共享消息内容或当前索引代替冻结身份。共享历史上的新追加、摘要采用、分叉及 `rewind` 后同消息下标覆写（如新分支重写 `conv:<cid>:msg:<index>`）MUST NOT 改变旧请求、安全点、冻结分支快照或分页结果；衍生索引中的消息元数据、工具元数据、请求元数据与用量元数据 MUST 按提交序号与分支可见性解析（三语言对任意历史冻结分支统一以 `visible(timeline, branchId).seqs` 解析最大可见版本［对无时间线节点的会计请求记录，按 `timeline.branches` 的 `createdSeq` 区间映射 `writeBranch(seq) = argmax_{B : B.createdSeq <= seq} B.createdSeq` 与 `targetBranch` 分支谱系截断界 `cutSeq` 对齐可见性：`writeBranch(seq) === targetBranch` 或祖先分支 `seq <= cutSeq(anc)`］，冷回退重放不得丢弃被 `rewind` 墓碑覆盖的早期历史版本；不可变 `request:<responseRef>` 浅结果水合按全局最新非空记录解析），确保 `messagesPage`、`messageSummaries`、`turns`、`toolFacts`、`toolFactsByRefs`、`readArtifact` 与 `listSafePoints` 在当前分支与任意历史冻结分支上、无论是否存在 `index/` 均产出逐字节等价结果（未知 `branchId` 一律报 **`404 branch-not-found`**）。

执行 `rewind(pointId)` 建立并选中新分支时，三语言 MUST 统一在 `next_seq` 写入显式 `forkNode`（`parent = targetNodeId`、`kind = "rewind"`、不发新安全点，使新分支恒满足 `head !== baseHead` 且 `headSeq === createdSeq > baseSeq`），并在该原子批次内同步保留最新会话全局 `session:meta.{metadata, updatedAt, limitOverrides/maxSessionTokens}`、将 `foregroundConversationId` 恢复为目标安全点快照以及完成 `binding` 对账。

索引 SHALL 只发布完整持久提交所对应的状态，并能从原日志重建；缺失原始前驱、消息或产物引用仍按损坏处理，不因存在派生索引而忽略。直接读取摘要及未压缩尾部时，覆盖范围内必须保留的输入原文与单元归属仍 SHALL 按原合同完整保留。

#### Scenario: 共享前缀后在新分支追加
- **WHEN** B 共享 A3 的历史版本，A 已有 A4，B 随后追加 B4，旧请求及游标仍引用 A3 或 A4
- **THEN** B 只见继承前缀与 B4，旧读取仍返回各自原内容；不得通过修改共享末块或复用较长范围的聚合结果泄漏 A4/B4

#### Scenario: rewind 后在新分支重写同一消息下标时索引分页与摘要精确隔离双分支
- **WHEN** 分支 A 写出 `msg:0..4`（其中 `msg:3` 为带 `responseRef` 的助手回复 `"branch-A"`），宿主调用 `updateMetadata({ title: 'Edited' })` 后回退至 `msg:2` 创建分支 B 并写出新的 `msg:3`（`"branch-B"`），随后分别在暖索引与删除 `index/` 冷开下查询分支 B 与冻结分支 A 的 `messagesPage`、`messageSummaries`、`turns`、`toolFacts`、`toolFactsByRefs` 与 `readArtifact`
- **THEN** 三语言均在分支 B 返回 `"branch-B"` 且保留最新 `session:meta.metadata`（`{ title: 'Edited' }`）、在冻结分支 A 返回 `"branch-A"`，按冻结分支解析默认 `foregroundConversationId` 与对话存在性，且有无 `index/` 两种路径下所有字段与 `preview` 逐字节一致；未知 `branchId` 全部返 `404 branch-not-found`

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

## ADDED Requirements

### Requirement: 完整分支拓扑枚举（branches）
`Session` 与 `SessionInspector` SHALL 同步暴露纯只读分支枚举方法 `branches()`，使宿主无需直接扫描 `journal.jsonl` 即可获取会话内全部活跃与冻结分支的确定性拓扑摘要：
- 返回按 **`(createdSeq ASC, branchId ASCII ASC)`** 排序的 `BranchSummary[]`，每项包含三语言完全一致的字段：`{ branchId, head, baseHead, headSeq, baseSeq, createdSeq, frozen, isCurrent }`（均直接从 `timeline.branches`、`timeline.nodes` 与 `timeline.current` 派生，零 `journal.jsonl` 正文 `pread`）；
- 三语言统一在 `rewind(pointId)` 落盘 `forkNode` 使每个 `rewind` 分支均满足 `head !== baseHead` 且 `headSeq >= createdSeq > baseSeq`；`isCurrent` 仅对 `timeline.current.branchId` 为 `true`，所有已冻结旧分支 `frozen === true`；空会话初始单分支亦稳定返回 1 项。

#### Scenario: 多次 rewind 后 branches() 按确定顺序返回活跃与全部冻结分支拓扑
- **WHEN** 会话在主分支 A 完成 2 轮后从 P1 `rewind` 建立分支 B，再从冻结分支 A 的 P2 `rewind` 建立分支 C，随后分别通过 `session.branches()` 与 `inspector.branches()` 查询
- **THEN** 两者均零正文 `pread` 返回按 `(createdSeq, branchId)` 排序的 `[A, B, C]`，其中仅 C 的 `isCurrent === true` 且 `frozen === false`，A 与 B 的 `frozen === true` 且三语言对 B/C 的 `head !== baseHead` 与 `headSeq >= createdSeq > baseSeq` 逐字段精确一致
