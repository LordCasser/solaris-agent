# generation-channel Specification

## Purpose
在 provider 明确提供时保留单次生成响应的 reasoning 内容类型与原有输出顺序。

## ADDED Requirements

### Requirement: Chat Completions typed reasoning 内容

对于本 change 已确认支持的 Chat Completions 响应，provider adapter SHALL 将 provider 明确提供的普通文本和 reasoning 内容保留为有序且有类型的 blocks。未提供 reasoning 时 SHALL 不生成 reasoning block。摘要、signature 和 opaque/非文本字段 SHALL 不被猜测为 reasoning 文本。本合同不推定其他协议具有相同字段或语义。

#### Scenario: 响应含文本与 reasoning
- **WHEN** Chat Completions attempt 流明确返回普通文本和 reasoning 内容
- **THEN** adapter 按接收顺序产生分类型的 text 与 reasoning blocks

#### Scenario: provider 未提供 reasoning
- **WHEN** 正常响应仅包含普通文本或没有任何 reasoning 字段
- **THEN** 服务只返回实际文本，不合成空白、摘要或推测的 reasoning

#### Scenario: 响应含摘要、签名或 opaque 数据
- **WHEN** provider 返回摘要、签名、加密或其他非文本载荷
- **THEN** 服务不将其改标为 reasoning 文本；未由本合同支持展示的载荷不作为文本内容交付
