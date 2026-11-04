## ADDED Requirements

### Requirement: Rust 原 Attempt 的逐字段确认与统计快照

Rust SHALL 复用 Attempt 保存 final_fields，按安全整数原子合并每个计量事件；已有最终确认不得降级或改值。请求出生的 selected key、purpose、owner 与 summaryFor SHALL 保持原归属。完整/写集/cold 采用相同持久约束，不保存累计统计账本。

#### Scenario: 临时缓存观测与最终总量
- **WHEN** input/output 最终确认而旧 cacheRead 仍临时，或非法分项确认到达
- **THEN** 原子保存合法字段，非法事件保持旧值；总量与缓存样本按根合同各自计算

### Requirement: Rust 完整 Records 的基础统计读取

Session::usage SHALL 固定完整物理 Records/seq，再在锁外执行当前基础 read 授权及交付复核，覆盖所有分支和 loop 轮。调查 SHALL 绑定原 requestId 与公开 ref，分组排序、null/zero、checked_add 溢出及 HTTP 错误遵守根 usage 合同。

#### Scenario: 授权等待期间新计量提交
- **WHEN** 查询已经捕获原 Arc 快照，等待授权期间当前 attempt 继续提交
- **THEN** 本响应保持原记录与 commitSeq，下一次可见新值；失权或关闭仍拒绝交付

#### Scenario: 仅模型或正文来源不可用
- **WHEN** 当前主体基础读取权成立而旧目录、实现、凭证或正文来源不可用
- **THEN** SDK 可打开句柄并读取数字；正文接口继续独立核对其来源，不为数字查询恢复业务
