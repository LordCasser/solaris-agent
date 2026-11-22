## MODIFIED Requirements

### Requirement: Conversation 主请求按完整预算阻塞压缩

Conversation 主请求 SHALL 按完整输入估值、输出预留和安全余量计算预算。仅当本地输入达到预算，或 endpoint 明确报告 context-overflow 时，服务才可为当前主请求启动一次阻塞压缩。恢复 SHALL 继续同一压缩机会，不得重置主请求剩余额度或 deadline。除该预算与溢出自动触发路径外，`interactive` 通道主对话另可在空闲边界按 [interactive-channel](../interactive-channel/spec.md) 的显式手动压缩合同主动触发一次压缩；该手动路径共享本规格的闭合步选区、固定层与输入原文保留、五节结构与 `[ref:ID]` 校验、严格缩短及已存候选恢复纪律，不改变 `generation`、无 conversation 直接请求或其他通道的自动触发条件。

#### Scenario: 输入未达到预算
- **WHEN** 完整输入估值 `P` 小于可用输入预算 `B`
- **THEN** 服务可发送冻结的主请求，不创建压缩记录

#### Scenario: 本地输入达到预算
- **WHEN** 完整输入估值 `P` 大于或等于 `B`，且当前主请求有剩余 attempt 和有效期限
- **THEN** 服务持久化一次压缩机会和选定历史范围，使用摘要请求处理；若没有合法历史前缀则按 context-budget 失败并保留原上下文

#### Scenario: endpoint 报告上下文超限
- **WHEN** 本地检查允许发送但 endpoint 返回明确的 context-overflow，且当前请求尚未使用压缩机会
- **THEN** 服务进入同一阻塞压缩路径，不按网络错误重复发送相同 payload

#### Scenario: 同一请求恢复后再次达到预算
- **WHEN** 请求已持久记录本次压缩机会已使用，恢复或后续 attempt 再次触发上下文超限
- **THEN** 服务不得创建第二次压缩，并按预算错误收尾

#### Scenario: interactive 空闲手动触发复用同一压缩纪律
- **WHEN** `interactive` 会话处于空闲且下一主请求尚未存在，调用方通过显式手动压缩入口对已闭合历史前缀触发压缩
- **THEN** 服务按本规格的闭合步选区、原文保留、五节与引用校验、严格缩短及最多两次 attempt 纪律生成并原子采用摘要，不改变原历史且不影响非 `interactive` 通道的触发条件
