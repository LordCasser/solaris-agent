# tool-conversations Specification

## Purpose
提供针对实际冻结模型请求的只读上下文预算投影。

## ADDED Requirements

### Requirement: 单次请求预算快照

服务 SHALL 允许按 requestRef 只读获得该冻结请求所用模型的 `contextTokens`（窗口）、`estimatedInputTokens`、`reservedOutputTokens`、`headroomTokens` 及 `remainingInputTokens`。输入值 SHALL 从该 request 的实际模型身份、序列化 payload、工具定义及既有预算估算规则派生，而非 session 累计 usage。响应 SHALL 为 `{sessionId,requestRef,commitSeq,model,contextTokens,estimatedInputTokens,reservedOutputTokens,headroomTokens,remainingInputTokens}`，未知数值为 null。`remainingInputTokens` SHALL 为已知预算差额与零的较大值；无冻结请求时不得借用其他请求的数值。`estimatedInputTokens` SHALL 明确为估值。HTTP SHALL 提供 `GET /channels/:channel/sessions/:sessionId/context?requestRef=...`。窗口未知时 SHALL 返回未知，不得猜测默认值。该读取 SHALL 不采样模型、不压缩、不写账本且不改变工作状态。

#### Scenario: 冻结请求具有已知预算
- **WHEN** 调用方查询一个已冻结且 model 窗口已配置的 request
- **THEN** 服务按该 request 的具体模型和 payload 返回窗口、估值、输出预留、headroom 和剩余输入预算

#### Scenario: 实际 usage 与估值不同
- **WHEN** provider 最终报告的 prompt usage 与预算估值不相等
- **THEN** context budget 仍表示冻结 request 的估算值，provider usage 仍由原用量合同表达，两者不互相覆盖

#### Scenario: 模型窗口未知
- **WHEN** request 使用的模型没有已配置的 context window
- **THEN** 服务将窗口及依赖它的余量表达为未知，不借用其他 model 或硬编码默认值

#### Scenario: 同 session 存在不同冻结请求
- **WHEN** session 有历史 request、retry 或摘要后新 request
- **THEN** 每个 requestRef 查询仅返回该 request 自己的模型与 payload 预算，不使用后续输入或替代请求覆盖旧视图

#### Scenario: 只读查询
- **WHEN** 调用方查询预算视图
- **THEN** 服务不发送模型请求、不触发压缩、不追加 Journal 记录，也不修改 frozen payload 或 usage
