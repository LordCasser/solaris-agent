## MODIFIED Requirements

### Requirement: 服务侧 BYOK 模型配置

服务 SHALL 支持本阶段明确实现的一种 BYOK 协议，通过 provider 配置及唯一 provider/model 目录身份确定模型、接入与凭证；不接受业务正文指定任意模型地址，不泄露密钥。实际 wire model 可与目录 modelId 不同，当前执行授权与持久请求必须使用所选完整目录身份。

在 attempt 持久登记完成后、实际发送前重新检查当前执行与材料权限；登记本身不是发送许可，也不证明远端收到请求。

#### Scenario: 登记写入期间撤权
- **WHEN** attempt 写入期间撤销执行或必需材料权限
- **THEN** 不发送模型请求，按已有停止顺序处理授权失败；保留原 attempt 登记事实及未知 usage，不重置额度

#### Scenario: 调用方伪造 endpoint
- **WHEN** 业务输入要求改用外部地址或指定新的模型凭证
- **THEN** 服务仍按锁定 provider 配置执行或由输入校验拒绝，不将其作为运行配置
