## ADDED Requirements

### Requirement: 输入接纳可绑定可信提交者

宿主原生 SDK SHALL 允许在 interactive `followUp` 接纳时独立提供经认证的 `submitter`，形状为两个非空字符串 `{namespace,id}`。身份形状错误返回 `invalid-submitter`（400）。该边界只接受宿主提供的身份，公开 HTTP 请求正文、输入正文、模型与工具参数均不得注入该字段。会话 `principal`、归属与当前权限规则保持原义。提交者作为当前 submit 授权的附加事实和输入在同一批持久接纳时冻结，不进入公开视图或模型材料。

原身份绑定 SHALL 随输入排队、纳入、同 ID 重读与显式恢复保留。携带提交者的重试经原 read 门后，若提交者与首次接纳的身份不同或原记录无身份，则返回 `submitter-conflict`（409），不更新或再执行原输入。未携带提交者时保持原重读语义。其他模式与 channel 的新输入请求携带提交者时返回 `unsupported-capability`。无该字段的既有记录继续可读和恢复。

#### Scenario: 共享会话交替接纳
- **WHEN** 宿主在同一 interactive session 依次接纳 A、B 的两项可信 followUp 输入
- **THEN** 各自的提交者随各自输入持久化，B 的接纳不替换正在执行的 A 的归属

#### Scenario: 不同提交者重试同 ID
- **WHEN** B 经当前 read 有权重试已经绑定 A 的输入 ID，且本次声明 B
- **THEN** 返回 `submitter-conflict`，原输入和执行保持原样
