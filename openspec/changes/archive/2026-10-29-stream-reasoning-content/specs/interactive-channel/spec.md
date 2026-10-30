# interactive-channel Specification

## Purpose
保持交互式内容块的临时流、响应接纳、持久历史和恢复之间的边界。

## ADDED Requirements

### Requirement: Reasoning attempt 流与已接受历史

assistant 内容流 SHALL 保留 text/reasoning block 类型，并分别表示 attempt 临时预览与完整已接受响应。attempt retry、失败或取消 SHALL 废弃该 attempt 未被接受的预览，不得拼入后续 attempt 或持久历史。服务只 SHALL 在完整响应通过既有接纳提交后持久化其 blocks；历史查询与 SSE 使用一致的 block 顺序和类型。摘要、签名及 opaque 载荷 SHALL 保持非展示/非 reasoning 语义；不存在 reasoning 时不产生伪造块。

#### Scenario: 采样时流出 reasoning
- **WHEN** 当前 Chat Completions attempt 流出 reasoning block
- **THEN** SSE delta 标明 `kind=reasoning`，并与普通 text delta 按实际顺序区分

#### Scenario: attempt 重试
- **WHEN** 带有临时 text/reasoning 的 attempt 失败并进入原有重试
- **THEN** 旧 attempt preview 按既有边界 discard，后续 attempt 从自身内容开始，history 不包含旧预览

#### Scenario: 响应已接受并持久化
- **WHEN** 完整响应正常结束且 accepted response 与历史在原提交路径持久化
- **THEN** 已提交 message 事件及后续历史读取包含同样完整、有序的 text/reasoning blocks；业务 input 终态仍保持原 output 语义

#### Scenario: 接受响应时写入中断
- **WHEN** 完整响应写入失败或只写入不完整 Journal 批次
- **THEN** 服务不公开部分持久历史；恢复按原结果事实继续，不重新拼入已丢弃 preview

#### Scenario: reasoning 没有对应文本
- **WHEN** provider 未返回 reasoning，或只返回非展示的摘要/签名/opaque 字段
- **THEN** SSE/history 不伪造 reasoning 文本，也不把非文本字段当作 reasoning
