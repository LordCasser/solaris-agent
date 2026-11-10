## ADDED Requirements

### Requirement: Rust 单 provider 目录与冻结目录 key

Rust SHALL 用 ServerOptions.providers 装配唯一 provider 目录，角色 model 以完整字符串表达，并按首个斜线精确查找。请求 SHALL 保存原 selected key，协议 provider/payload/secret 的 payload.model 使用锁定 wire 映射；授权 SHALL 使用原完整 key。恢复 SHALL 沿现有完整配置和 implementation 身份核对，不新增兼容目录或当前目录反向推断。

#### Scenario: 共享 wire 的多个目录项
- **WHEN** 不同 provider 或同一 provider 的多个目录项发送相同 wire 名
- **THEN** 请求、授权和后续统计保持各自保存的完整 key，含额外斜线的 model id 不截断

#### Scenario: 同 key 更改 wire 配置
- **WHEN** 重开服务改变相同 key 的 wire 映射或 provider 配置
- **THEN** 原请求恢复按配置不匹配阻塞，获准只读仍保留原身份，不重新选择模型
