## Why

现有 Loop 已解决持久间隔执行，但没有金融调查、历史校准或可读页面。需要在实验分支验证常驻宏观调查闭环。

## What Changes

- 装配每小时调查与每 24 小时校准两个 Loop。
- 采集政策证据和跨市场行情，保存不可变快照与报告。
- 使用累计记忆、近期报告与确定性预测评分辅助后续判断。
- 提供受凭证保护的只读 API、响应式页面、离线演示及 Compose 部署。

## Capabilities

### New Capabilities
- `macro-observatory`: 服务端宏观调查、校准和结果展示。

### Modified Capabilities

无。复用现有 Loop、工具和 session 合同。

## Impact

新增 `src/macro/` 与测试；实验分支默认入口转为宏观服务。核心 Runtime 不变。外部服务需要凭证与权限，真实调查质量尚未验收。
