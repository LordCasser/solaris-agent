# generation-channel Specification

共同 Schema：`generation-channel@0.1.0`。整体版本对应关系与兼容性规则见[根 README](../../../README.md#版本与兼容性)。

## Purpose
提供受配置、模型预算和输出校验约束的一次生成服务，使业务开发者通过普通配置完成无工具的内容转换，同时沿用共享服务的身份、持久记录、观察与恢复行为。

## Requirements

### Requirement: 单次无工具处理

generation channel SHALL 每个 session 只接纳一个业务输入，不创建 conversation、turn、工具调查或委派；装配时拒绝工具配置，模型请求不携带可调用工具定义。已接纳输入失败后，新业务输入应使用新 session。

#### Scenario: 第二个业务输入到达
- **WHEN** session 已接纳一个 requestId，调用方提交不同的新 ID
- **THEN** 服务返回 409，不分配第二次处理；原 ID 重试仍返回原输入

#### Scenario: 模型要求外部查询
- **WHEN** 仍可采用的无工具生成响应包含工具调用
- **THEN** 服务以协议不符结束，不派发工具，也不追加解释或修复生成

#### Scenario: 取消后才收到工具调用
- **WHEN** 停止决定已保存，迟到的模型响应包含工具调用
- **THEN** 服务只按原停止决定收尾，不执行工具，也不以协议错误替换停止原因

### Requirement: 服务侧 BYOK 模型配置

服务 SHALL 支持本阶段明确实现的一种 BYOK 协议，通过 provider 配置及唯一 provider/model 目录身份确定模型、接入与凭证；不接受业务正文指定任意模型地址，不泄露密钥。实际 wire model 可与目录 modelId 不同，当前执行授权与持久请求必须使用所选完整目录身份。

在 attempt 持久登记完成后、实际发送前重新检查当前执行与材料权限；登记本身不是发送许可，也不证明远端收到请求。

#### Scenario: 登记写入期间撤权
- **WHEN** attempt 写入期间撤销执行或必需材料权限
- **THEN** 不发送模型请求，按已有停止顺序处理授权失败；保留原 attempt 登记事实及未知 usage，不重置额度

#### Scenario: 调用方伪造 endpoint
- **WHEN** 业务输入要求改用外部地址或指定新的模型凭证
- **THEN** 服务仍按锁定 provider 配置执行或由输入校验拒绝，不将其作为运行配置

### Requirement: 预算与完整输出校验

服务 SHALL 在发送前检查完整输入预算及输出预留，并仅交付正常结束且通过业务校验的结果。超预算、截断、意外工具调用或校验失败不得通过自动修复循环伪装成功。

#### Scenario: 文本可解析但响应被截断
- **WHEN** 模型报告长度截断，而文本恰好符合输出解析格式
- **THEN** 服务仍以失败结束，不发布成功结果

### Requirement: 有界模型恢复

模型重试 SHALL 使用已固定的请求及原剩余次数和期限，并保留每次尝试的用量归属；网络重试不增加新的业务输入。

#### Scenario: 请求发出但结果未保存便重启
- **WHEN** 原请求尚未终结、没有停止决定，且原重试额度、期限、实现与当前授权检查均通过
- **THEN** 服务可以重发原冻结内容并记录新尝试，同时保留可能重复计费的事实

### Requirement: 校验后结果交付

generation SHALL 提供接纳、处理和校验活动以及最终结果，不公开未经业务校验的正文增量。SDK 和 HTTP SHALL 遵守相同的接纳、查询、取消及恢复语义。

#### Scenario: 模型正文已返回但校验尚未完成
- **WHEN** 调用方查询或订阅该输入
- **THEN** 服务显示仍在处理，不将候选正文或流结束当作 completed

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
