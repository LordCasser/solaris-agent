## 1. Shared Contract
- [x] 1.1 明确本机/MCP 统一执行及已提交事实读取边界，记录共同增量规格。
- [x] 1.2 实施验收后合并共同 spec，核对初始 0.1.0 schema/README 映射和迁移影响。

## 2. TypeScript
- [x] 2.1 补齐结构化状态及公开调查事实读取，更新 [语言设计](../../../../typescript/docs/architecture.md)。
- [x] 2.2 验证本机/MCP 成功、失败、未知结果、取消、权限、有界读取和重启不执行，记录于 [开发指南](../../../../typescript/docs/development.md)。
- [x] 2.3 使用实际分发包在源码目录外验证公开消费。

## 3. Python
- [x] 3.1 补齐结构化状态及公开调查事实读取，更新 [语言设计](../../../../python/docs/architecture.md)。
- [x] 3.2 验证本机/MCP 成功、失败、未知结果、取消、权限、有界读取和重启不执行，记录于 [验证记录](../../../../python/docs/validation.md)。
- [x] 3.3 使用实际 wheel 在源码目录外验证公开消费。

## 4. Rust
- [x] 4.1 补齐结构化状态及公开调查事实读取，更新 [语言设计](../../../../rust/docs/architecture.md)。
- [x] 4.2 验证本机/MCP 成功、失败、未知结果、取消、权限、有界读取和重启不执行，记录于 [开发指南](../../../../rust/docs/development.md)。
- [x] 4.3 验证外部 crate 默认及 MCP feature 消费；结束后清理本项目 target。

## 5. Cross-language Acceptance
- [x] 5.1 对照三语言状态、错误和授权语义，完成独立对抗性复核。
- [x] 5.2 更新 [实现矩阵](../../../../docs/implementation-matrix.md)；三语言全部验收后才归档。

## Acceptance（2026-10-26）

三位 GPT-6.1 Sol agent 分语言实现，父审查及非作者 agent 完成对抗复核后冻结源码。TypeScript 全量 **205** 项、类型检查与 tarball 消费 **1/1** 通过；Python 全量 **160** 项、实际 sdist 构建 wheel 的默认与 MCP extra 消费通过；Rust 默认 **95** 项、MCP **100** 项及源码外 crate 默认 **2**／MCP **3** 项消费者通过。Rust 示例构建、fmt 通过，最终已清理本项目 target，保留锁文件及分发包。

共同 [workflow fixture](../../../../scripts/check-workflow-contract.py) **10 组**场景与 [HTTP fixture](../../../../scripts/check-http-contract.py) **13 组**稳定结果三语言同轮通过，版本映射检查通过。完整页预算、授权等待快照、逐调用来源、未知权限阻塞、拒绝配对、子期限、未知结果及原候选恢复的发现与修复见[对抗审查](../../../../docs/native-sdk-audit.md#workflow-end-与工具事实复核初始-010)。[实现矩阵](../../../../docs/implementation-matrix.md#workflow-工具事实与-end-交付2026-10-26)记录共同验收，语言 docs 保存各自运行机制与测试入口。

本次仍为首次正式发布前的 0.1.0；实际分发包已在源码目录外消费，未发布 registry，未新增真实 provider、业务 MCP、IAM、容器或断电验收。
