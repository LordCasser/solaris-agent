## 1. Shared Contract
- [x] 1.1 补充必备本机 end、自动 system prompt、独占批次、候选及停止/恢复合同。
- [x] 1.2 前置工具事实 change 完成；实施验收后合并共同 spec，核对初始 0.1.0 映射和破坏性影响。

## 2. TypeScript
- [x] 2.1 实现调查 end 定义、冻结提示/schema、结构化结果与原证据关联，补充 [语言设计](../../../../typescript/docs/architecture.md)。
- [x] 2.2 对抗验证成功无额外模型调用、缺失 end、无效参数、混合批次、取消、撤权及各提交边界恢复，记录于 [开发指南](../../../../typescript/docs/development.md)。
- [x] 2.3 验证实际分发包中的本机与 MCP 消费，以及原其他 channel/直接请求行为。

## 3. Python
- [x] 3.1 实现调查 end 定义、冻结提示/schema、结构化结果与原证据关联，补充 [语言设计](../../../../python/docs/architecture.md)。
- [x] 3.2 对抗验证成功无额外模型调用、缺失 end、无效参数、混合批次、取消、撤权及各提交边界恢复，记录于 [验证记录](../../../../python/docs/validation.md)。
- [x] 3.3 在源码目录外使用实际 wheel 验证 Sentinel 形态三阶段消费，本机工具不依赖 MCP，业务门控仍由父流程决定。

## 4. Rust
- [x] 4.1 实现调查 end 定义、冻结提示/schema、结构化结果与原证据关联，补充 [语言设计](../../../../rust/docs/architecture.md)。
- [x] 4.2 对抗验证成功无额外模型调用、缺失 end、无效参数、混合批次、取消、撤权及各提交边界恢复，记录于 [开发指南](../../../../rust/docs/development.md)。
- [x] 4.3 验证外部 crate 默认及 MCP feature 消费、其他 channel/直接请求行为；清理本项目 target。

## 5. Cross-language Acceptance
- [x] 5.1 比较三语言提示义务、工具定义、候选身份、错误、调用次数、停止与恢复；包含 loop 单轮继承验证。
- [x] 5.2 独立对抗复核后更新 [实现矩阵](../../../../docs/implementation-matrix.md)，三语言验收完成才归档。

## Acceptance（2026-10-26）

三位 GPT-6.1 Sol agent 分语言实现，父审查及非作者 agent 完成对抗复核后冻结源码。TypeScript 全量 **205** 项、类型检查与 tarball 消费 **1/1** 通过；Python 全量 **160** 项、实际 sdist 构建 wheel 的默认与 MCP extra 消费通过；Rust 默认 **95** 项、MCP **100** 项及源码外 crate 默认 **2**／MCP **3** 项消费者通过。Rust 示例构建、fmt 通过，最终已清理本项目 target，保留锁文件及分发包。

共同 [workflow fixture](../../../../scripts/check-workflow-contract.py) **10 组**场景与 [HTTP fixture](../../../../scripts/check-http-contract.py) **13 组**稳定结果三语言同轮通过，版本映射检查通过。完整页预算、授权等待快照、逐调用来源、未知权限阻塞、拒绝配对、子期限、未知结果及原候选恢复的发现与修复见[对抗审查](../../../../docs/native-sdk-audit.md#workflow-end-与工具事实复核初始-010)。[实现矩阵](../../../../docs/implementation-matrix.md#workflow-工具事实与-end-交付2026-10-26)记录共同验收，语言 docs 保存各自运行机制与测试入口。

本次仍为首次正式发布前的 0.1.0；实际分发包已在源码目录外消费，未发布 registry，未新增真实 provider、业务 MCP、IAM、容器或断电验收。
