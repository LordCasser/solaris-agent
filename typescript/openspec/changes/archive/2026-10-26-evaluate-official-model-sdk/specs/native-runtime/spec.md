## ADDED Requirements

### Requirement: 模型客户端替换的单次发送保真

TypeScript 模型协议替换 SHALL 先以现有协议 fixture 核验发送次数、工具增量、usage、完整终态、错误映射及取消，再决定采用或保留当前实现。若采用官方 SDK，SHALL 关闭隐藏重试；core 的持久 attempt、冻结请求与原期限保持唯一执行依据，不增加协议内恢复层。

#### Scenario: 候选 SDK 默认自动重试
- **WHEN** 评估的官方 SDK 对传输或限流错误缺省进行重试
- **THEN** 替换方案显式关闭该重试，并以一次 protocol 调用只有一次 HTTP 请求的受控验证作为采用前提

#### Scenario: SDK 无法保持现有受控协议语义
- **WHEN** 候选 SDK 的工具流、结束判断或错误映射未能通过既有协议失败场景
- **THEN** 继续使用当前实现并记录差异，不通过新增兼容开关或隐藏重发掩盖偏差

#### Scenario: 解析事件丢弃结束证据
- **WHEN** SDK typed stream 对正常结束、缺少 DONE 或 DONE 后额外数据返回完全相同的 chunk 序列
- **THEN** 不以 chunk 归约推断原始流完整；评估公开 raw Response 能否保留证据及减少自有实现，不能因采用 SDK 而放宽当前终态校验
