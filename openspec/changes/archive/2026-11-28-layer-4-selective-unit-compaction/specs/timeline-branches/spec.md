## MODIFIED Requirements

### Requirement: 提交历史与模型上下文分开投影
每个分支的持久提交历史（不可变原始消息节点树）与组装给模型的有效上下文视图（`CompactionView(<= coveredThroughSeq) + RawTail(> coveredThroughSeq)`）SHALL 严格分层存储与投影：选择性跨度压缩仅演进分支关联的 `CompactionView` 索引，绝不改写或截断分支的提交历史链。

#### Scenario: 多次递进压缩后原始分支节点哈希与序号保持恒定
- **WHEN** 同一分支连续经历两代选择性跨度压缩
- **THEN** 底层全部历史节点的持久序号与内容保持逐字节不变，仅分支活跃 `CompactionView` 指针向前推进

### Requirement: 压缩范围使用原始历史身份
`CompactionPlanSchema` 及落盘的 `CompactionView` 中记录的所有保留（`keep`）与折叠（`compact`）区间边界，SHALL 统一锚定到底层不可变的闭合上下文单元身份与物理提交序号 `snapshotSeq`，不依赖易变的运行时数组临时偏移量。

#### Scenario: 拼接尾部新消息或二次压缩时原单元身份引用稳定不漂移
- **WHEN** 第二代压缩同时引用第一代保留下来的原始单元 `u_6` 与新增单元 `u_15`
- **THEN** `u_6` 与 `u_15` 均映射到各自唯一持久的底层单元身份，精读与回退定位零偏差

### Requirement: 冻结请求与压缩不跟随 current
在途异步压缩 `sideband` 在启动时 SHALL 固定目标分支 `branchId` 与 `snapshotSeq`。若压缩采样期间宿主执行 `rewind` 将对话当前活跃分支切换到了新分支 `alt`：
- 原分支的在途压缩结果 SHALL NOT 污染 `alt` 分支；
- 新分叉出的 `alt` 分支若其分叉点序号大于等于父分支已提交 `CompactionView.coveredThroughSeq`，SHALL 零拷贝继承该视图并拼接分叉点之前的剩余尾部；若分叉点落在被压缩范围内部（`< coveredThroughSeq`），SHALL 自动回退至覆盖范围不超过分叉点的更早祖先 `CompactionView`（无更早视图时回退至原始单元序列）。

#### Scenario: 回退到已被折叠区间内部的安全点时自动解除越界压缩视图
- **WHEN** 主分支已在 `u_10` 处提交压缩视图，宿主调用 `rewind` 回退至 `u_4` 创建新分支 `alt`
- **THEN** `alt` 分支不沿用覆盖到 `u_10` 的压缩视图，而是精确还原 `u_1..u_4` 的完整上下文
