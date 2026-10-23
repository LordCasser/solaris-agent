## Why

先证明服务能可靠接纳、执行和找回一次无工具生成，再扩展工具与对话。启动本增量时只有目标架构，没有可用服务；直接实现全部能力会使最基本的身份和恢复路径难以独立验证。

依据：[基础服务 PRD](../../../../docs/prd/core-service.md)，C-01 至 C-08、G-01 至 G-03。优先级 P0，对应 MVP-0；没有前置实现依赖。

## What Changes

- 提供普通 TypeScript generation channel 装配及共享 SDK/HTTP 入口。
- 建立可信主体、JSONL 持久接纳、原 ID 查询、只读状态观察、取消和进程恢复。
- 接入一个 BYOK 协议，保存冻结请求、attempt、usage 和输出校验结果。
- 使用通用文本 fixture 演示；SQL 只作为可选测试材料，不定真实业务 schema。

不做工具、workflow、interactive、队列、压缩、委派、feedback、report 聚合或完整 Web UI。

## Capabilities

### New Capabilities

- `session-service`：可信身份下的 session、幂等输入、状态查询与独立于连接的生命周期。
- `generation-channel`：无工具的一次生成、BYOK、预算及校验后的结果交付。

### Modified Capabilities

无。本增量之前没有已实现规格。

## Impact

需要建立服务入口、最小 core、存储和模型模块及故障测试，本增量没有既有实现需要迁移。具体接线见 [design](design.md)，实施项见 [tasks](tasks.md)。本 change 不接真实 IAM 或业务反馈系统；目标 endpoint 联调证据是退出条件，缺凭证时不得标为已验证。
