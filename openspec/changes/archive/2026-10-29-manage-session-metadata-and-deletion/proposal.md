# 为 session 增加元数据、枚举与空闲删除

## Why

对应 SDK 需求清单第 10、11 项：业务侧目前维护 sidecar session 映射、猜测存在性并自行清理目录，多进程和清理时容易失配。session 本身应能原子保存业务元数据、按授权枚举并删除已静止会话。

前置：现有 session-service 创建、可信归属和存储合同，以及 [add-structured-service-errors](../2026-10-29-add-structured-service-errors/proposal.md)、[enforce-storage-ownership](../2026-10-29-enforce-storage-ownership/proposal.md) 和 [add-session-rebind](../2026-10-29-add-session-rebind/proposal.md)。按“结构化错误→卷独占→重绑定→metadata/删除”推进，复用明确的 create/open、owner 和活跃拒绝边界。本 change 与 activity、context budget 独立。

## What Changes

- session 创建时可提交 metadata，并与初始化同批原子保存；同 ID 幂等重试返回原 metadata，不覆盖。
- 提供按 channel/获准主体 list 与单 session view 的 metadata 读取。
- 提供只删除静止 session 的入口：先从可见集合移除，再清除持久文件；忙碌时拒绝，不暗中取消工作。
- metadata 中业务 ID 是普通业务字段，不自动视为唯一键或建立唯一性约束。

## Capabilities

### Modified Capabilities

- `session-service`：创建 metadata、列举/查看和静止 session 删除。

## Impact

新增 session 元数据与只读列表/视图、删除操作，不增加业务级映射服务或唯一索引。首次正式发布前保持 0.1.0，不新增 schema 登记。删除不提供取消语义，也不扩展对活动工作、loop 或未收尾子会话的强制清理。
