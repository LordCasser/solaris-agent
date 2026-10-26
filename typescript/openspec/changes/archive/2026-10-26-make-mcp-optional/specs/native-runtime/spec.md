## ADDED Requirements

### Requirement: 可选 MCP 子路径

TypeScript SDK SHALL 将 MCP 作者接口限定在 `solaris-agent/mcp` 子路径，并以 optional peer 声明官方 MCP client。根入口的执行依赖与公开类型声明 SHALL 不要求安装或加载 MCP client；源码开发与 MCP 验证可以使用开发依赖。

#### Scenario: 应用只安装通用 SDK
- **WHEN** 消费者在干净目录安装打包 SDK 并省略开发依赖，且没有显式安装 MCP client
- **THEN** 根 SDK、HTTP 与模型协议可导入，根公开类型可由消费者编译；未请求的 MCP 包不会被自动安装或加载

#### Scenario: 应用显式采用 MCP
- **WHEN** 消费者安装受支持的 MCP client 并导入 MCP 子路径
- **THEN** 可以构造原生 ToolDefinition 并沿现有 core 执行；schema、授权、取消与未知动作恢复仍遵守共同合同

#### Scenario: 应用未安装 MCP 却导入集成
- **WHEN** 未安装 MCP client 的消费者显式导入 MCP 子路径
- **THEN** 标准模块解析明确失败，不静默启用替代实现或运行时安装依赖
