## ADDED Requirements

### Requirement: 配置选择基于有效工具交集
configuration.conversations 中 workflow selector SHALL 对应 configurations 的具名配置，interactive 的 main、generation 的 generate 及 delegate:<target> 保持原名称。工具选项 SHALL 从 session 快照与 conversation 选择求交后的有效用户工具中选择（省略选择时为 channel 上限）；输入持久接纳时固定，排队、重试、委派及恢复沿用该选择。配置不开放 role、modelTools 或系统工具权限。

#### Scenario: 省略工具声明后收紧
- **WHEN** conversation 未声明 tools、channel 允许 A/B，宿主开放 A/B 选项且输入选择 B
- **THEN** 该输入及其归属执行按 B 收紧；后续默认值变化不改变原输入
