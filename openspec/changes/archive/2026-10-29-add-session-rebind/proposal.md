# 增加显式 session 打开与实现重绑定

## Why

对应 SDK 需求清单第 2、3 项：部署实现变化会使所有旧 session 无法续聊；Journal 丢失又可能被同 ID 静默当成首次创建。调用方必须能够区分首次创建、已存在和缺失，并明确接受新实现影响未来输入。

前置：已有 `session-service` 持久接纳/显式恢复合同、channel 配置冻结能力，以及 [add-structured-service-errors](../2026-10-29-add-structured-service-errors/proposal.md) 和 [enforce-storage-ownership](../2026-10-29-enforce-storage-ownership/proposal.md)。按“结构化错误→卷独占→重绑定”顺序实施，使拒绝原因明确且读取/重绑位于单 owner 边界内。最小范围涵盖 create/open/recover/rebind 语义与实现身份判定，不迁移未完成 workflow。

## What Changes

- 首次创建以原 ID 幂等接纳；显式 open 只打开已存在 session，缺失时返回 session-not-found，不隐式重建。
- 保留宿主显式 recover 才恢复工作；查询和 open 都不调度执行。
- 新增显式 rebind：仅在无在途/待执行工作且无活动 loop 调度时接受当前兼容实现，且只影响之后接纳的新输入。
- 旧历史和冻结请求保持不可变；首版不迁移未完成 workflow。
- implementation hash 只覆盖该 channel 实际依赖，不因无关 channel 的装配变化使 session 不可用。

## Capabilities

### Modified Capabilities

- `session-service`：明确创建/打开/恢复/重绑定边界和实现依赖比较。

## Impact

0.x 阶段允许明确的 SDK/API 行为调整；现有同 ID 静默补建行为改为显式创建/打开语义。首次正式发布前整体、包与已有 schema 仍为 0.1.0，不增加 schema 登记。本 change 不提供自动数据迁移、不重写历史，也不对活动工作做隐式取消或接管。

首版 rebind 限于已静止 interactive。按 channel 的 implementationHashes 替代全局实现标识，输入固定绑定版本；不提供旧全局参数别名，不迁移业务 workflow checkpoint。初始/旧输入记录保持不可变，历史读取和 rewind 使用原绑定。
