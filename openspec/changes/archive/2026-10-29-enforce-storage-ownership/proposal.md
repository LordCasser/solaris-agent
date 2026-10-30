# 明确数据卷的操作系统级独占所有权

## Why

对应 SDK 需求清单第 9 项：进程内卷集合无法阻止同一数据卷被多个服务进程同时写入，造成 JSONL 并发损坏风险。单进程部署建议不能替代运行时拒绝冲突 owner。

前置：现有 session Journal 与 session-service 恢复合同，以及 [add-structured-service-errors](../add-structured-service-errors/proposal.md) 提供的稳定拒绝原因。该 change 排在结构化错误之后。最小范围是服务生命周期内以 OS 文件锁独占其可写数据卷；不设计分布式锁、跨主机协调或逐次 append 锁。

## What Changes

- 打开可写数据卷时取得覆盖卷生命周期的操作系统级独占锁。
- 同卷已由另一进程持有时，第二进程明确拒绝启动/接管，并返回稳定错误。
- 正常关闭、启动失败和进程退出时释放 owner；单次 append 仍由原 Journal 提交边界串行化。

## Capabilities

### Modified Capabilities

- `session-service`：可写数据卷在 OS 进程间保持单 owner。

## Impact

这是多进程安全边界，不提供分布式服务。跨语言语义相同、锁实现遵循各 OS 标准文件锁；首次发布前版本仍为 0.1.0，不登记新 schema。
