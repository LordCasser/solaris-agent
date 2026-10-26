## ADDED Requirements

### Requirement: 模型 attempt 的单一工作类型

Rust 运行时 SHALL 以具名 struct 表达模型 attempt 的必需字段，以 enum 表达结果与带完整错误字段的失败，未终结 SHALL 保留结果未知。采样、重试、usage 更新和摘要额度读取 SHALL 使用该工作类型，在通用 JSON journal 边界转换，不保留平行 typed cache 或第二账本。serde SHALL 保留现有扁平字段、未知扩展及计量缺失语义；开放业务正文仍可使用 JSON。

#### Scenario: 已保存 attempt 重放
- **WHEN** 运行时读取既有合法 JSONL 的登记、部分 usage 或终态 attempt
- **THEN** 还原原 requestRef、number、recordedAt、usage 和终态；缺失计量不变成零或 null，未知扩展仍可在更新后保留

#### Scenario: 类型化状态推进
- **WHEN** 模型调用报告累计 usage 或从已登记状态进入结果或失败
- **THEN** 同一 attempt 的工作类型承载更新，累计值覆盖原键，Result 与带 code/retryable/retryAt 的 Error 互斥，提交仍经过原资格及 journal 发布边界

#### Scenario: 损坏 attempt 被拒绝
- **WHEN** attempt 缺少必需字段、字段类型或 outcome 非法、失败缺少错误字段、非失败状态带有错误专属字段，或记录 key 与 requestRef/number 不一致
- **THEN** 提交及重放拒绝该记录为 corrupt-session，不发布坏候选；optional flattened enum 的解析失败不得被当成未终结，扩展字段不得覆盖 typed 错误字段
