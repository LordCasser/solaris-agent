# Rust 实现文档

这里记录 `solaris-agent` crate 如何实现共享合同。跨语言组件边界、功能和接口以[根文档](../../docs/README.md)与[共享规格](../../openspec/specs/)为准；Rust 的实现约束见[本地 OpenSpec](../openspec/README.md)。

- [架构](architecture.md)：模块职责、trait 与 `Arc` 所有权、Tokio 任务、同步存储、协议适配和后续债务。
- [开发与验证](development.md)：装配入口、验证命令、失败路径测试与产物清理。
- [Timeline 分支与索引](timeline-branches.md)：rewind、Arc 共享历史、阻塞提交与原生验证。
- [会话配置](../openspec/specs/native-runtime/spec.md#requirement-rust-会话配置入口)：配置声明、持久默认值与每次接纳的冻结选择遵循根 [session-configuration](../../openspec/specs/session-configuration/spec.md) 合同。
- [Journal 候选与写集校验](journal-candidate-validation.md)：D-J01 测量、旧引用完整回退、冷 oracle 和原子发布。
- [模型身份与用量](model-identity-and-usage.md)：已实现的 provider/model、Attempt 确认与共享快照统计。
- [数据卷所有权](architecture.md#同步文件与-json)：本机 OS 生命周期文件锁、关闭顺序与 SIGKILL 后显式恢复验证。
- [共享快照验收归档](../openspec/changes/archive/2026-10-26-share-record-snapshots/tasks.md)：不可变记录共享、失败不发布与授权/取消竞争的本地验证。

- [阻塞存储隔离验收归档](../openspec/changes/archive/2026-10-26-isolate-blocking-storage/tasks.md)：owned guard、取消/关闭顺序及真实部分写入失败验证。
- [模型 attempt 类型闭环验收归档](../openspec/changes/archive/2026-10-26-type-core-records/tasks.md)：serde 字段所有权、旧 wire 重放、损坏拒绝及累计 usage。

文档区分代码已经具备的机制与待处理的设计问题。历史测试结论引用[实施矩阵](../../docs/implementation-matrix.md)和[原生 SDK 审查](../../docs/native-sdk-audit.md)，不把既有受控测试写成真实 provider 或 IAM 联调。
