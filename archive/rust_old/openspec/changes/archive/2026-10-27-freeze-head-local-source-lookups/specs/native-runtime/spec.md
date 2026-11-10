## ADDED Requirements

### Requirement: Rust 持久 turn 输入身份唯一

Rust SHALL 固定已绑定 turn 的 input.turnId、requestId 与 submissionId；一个 turn 不得由不同输入身份持有。候选及 previous 的来源查找 SHALL 与这些持久身份一致，完整校验、写集校验与逐批冷重建 SHALL 采用相同规则。合法首次 turn 绑定和 parsed/状态/终态更新仍 SHALL 沿原记录流程保存，不新增来源账本。

#### Scenario: 同正文 input alias
- **WHEN** 内部批次新增同正文但 requestId/submissionId 不同的 input，并复用旧 turn，或同批多个新 input 共用新 turn
- **THEN** 拒绝该批，不改变旧冻结摘要来源、旧 Arc 快照和原持久记录；冷重放按每个完整批次拒绝冲突

#### Scenario: 排队输入首次纳入与终态更新
- **WHEN** 未绑定 turn 的合法输入首次纳入 turn，或原输入保存 parsed、状态与终态且身份不变
- **THEN** 正常提交，后续冻结读取仍保留原 requestId/submissionId
