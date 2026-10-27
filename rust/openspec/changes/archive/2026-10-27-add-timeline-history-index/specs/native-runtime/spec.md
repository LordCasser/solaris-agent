## ADDED Requirements

### Requirement: 不可变 timeline 与 Rust 控制参数

Rust SHALL 使用现有 `Records`、Tokio 状态锁与 `StateGuard::blocking` 承接根 [timeline-branches](../../../../../../../openspec/changes/archive/2026-10-27-add-timeline-branch-rewind/specs/timeline-branches/spec.md) 合同。公开参数 SHALL 从 crate root 导出，interactive/workflow 的新接纳与取消 SHALL 显式携带 branch；HTTP 与 SDK 委托相同提交入口，不增加平行 actor。

#### Scenario: 阻塞 rewind 等待者被丢弃
- **WHEN** rewind 已取得 owned guard 并进入阻塞写入，而调用方 future 被丢弃
- **THEN** guard 继续持有事务直至完整写入及发布完成，关闭等待相同所有权，原操作重试读取同一持久回执

### Requirement: Arc 分块历史索引

Rust SHALL 从日志派生共享不可变分块序列和稀疏引用，按 head/history/conversation 的固定版本投影。追加 SHALL 仅复制必要的索引路径及末叶引用，不复制全部正文或历史 Vec；分叉 SHALL 共享目标前缀。索引 SHALL 随候选在提交成功后发布，不持久化另一份索引文件或 typed 业务账本。冷重建 SHALL 校验原始来源、安全点闭合和不可变记录。

#### Scenario: 共享末叶后追加与摘要采用
- **WHEN** 两条分支共享消息 root，其中一条追加消息或采用新摘要/notes
- **THEN** 旧 Arc 快照、冻结请求和安全点保持各自原版本；消息相同不使采用状态串到另一版本

#### Scenario: 写入失败与缺失原始引用
- **WHEN** 候选已经派生索引但 append 失败，或重放缺少 history-base 来源、前驱或父级收尾证明
- **THEN** 失败候选不发布，损坏日志返回 corrupt-session，不能依赖摘要或索引构造空历史继续
