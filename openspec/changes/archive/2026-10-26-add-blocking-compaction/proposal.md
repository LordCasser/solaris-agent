## Why

连续调查和交互对话会累积历史。现有实现按完整请求检查预算，超限时保留历史并失败；没有 W-05 的阻塞压缩路径。

依据：[workflow PRD](../../../../docs/prd/workflow.md)，W-05。优先级 P2，对应独立特性 `add-blocking-compaction`；依赖已验收的 P1 工具与对话执行，不依赖 interactive。代码实现、对抗性场景验证及最终全量回归均已完成。

## What Changes

- 在 `GenerationConfig.generate.context` 及 conversation role 配置中支持 `headroomTokens` 与 `keepRecentTokens`，装配时验证近期保留量小于可用输入预算。
- 对 conversation 主请求在本地预算超限或服务端明确报告 context-overflow 时，至多启动一次阻塞摘要；摘要使用现有 sampler、同一 endpoint/model、原期限和独立两次 attempt 上限。
- 将摘要候选、历史范围及采用结果保存在 JSONL。摘要通过结构、来源和完整替换预算检查后，同批提交范围替换和新的主请求，并沿用原请求剩余 attempt 额度。
- 保留历史输入原文及来源标识，冻结请求继续引用未改写的原历史。

本 change 不实现手动压缩、提前/异步压缩、skills、权限分类、动态材料准备、缓存调优或新的 sideband API。现有请求没有可控的缓存提示，本 change 不宣称禁用了远端缓存。测试使用受控 fixture，不代表真实 BYOK 联调或业务数据验收。

## Capabilities

### Modified Capabilities

- `tool-conversations`：补充阻塞压缩的预算、摘要、采用、取消和恢复合同。

### New Capabilities

无。

## Impact

变更限于现有 channel 配置、core 的请求检查点与 history 投影；继续使用一个 session JSONL、现有 sampler 和串行提交入口。压缩只替换模型上下文中的指定范围，不删除原始消息记录，也不新增 session、conversation、通用 task 或 step。
