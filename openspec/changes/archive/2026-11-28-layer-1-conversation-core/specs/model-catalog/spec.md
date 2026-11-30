## MODIFIED Requirements

### Requirement: 请求出生时固定模型身份
每个模型请求（覆盖主循环推理、`conversation.sideband` 旁路采样、上下文压缩及召回辅助合成）SHALL 在派发前固定所选 `provider/model` 目录键及协议配置快照。凭证引用、网关地址与流式字节上限均来自同一次目录解析，模型返回体中的 wire model 名称不反向覆盖目录身份；断线重试与恢复 MUST 沿用原请求出生时固定的模型身份（同一凭证引用允许密钥轮换），若目录项已被移除无法安全解析则以 `implementation-incompatible` 阻止盲目续行。

#### Scenario: 重试在途请求保持原冻结模型身份且支持凭证轮换
- **WHEN** 请求冻结绑定 `openai/gpt-5` 后因网络中断触发重试，期间宿主轮换了该 Provider 的 API 密钥
- **THEN** 重试请求保持原模型身份与冻结载荷，并使用轮换后的最新有效凭证完成发送
