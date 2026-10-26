# multilanguage-sdk Specification

## Purpose
为开发者提供 TypeScript、Rust 和 Python 原生云端 agent SDK，明确语言目录、共同的行为合同与逐语言验收边界。特性演进以共享 OpenSpec 为准，持久执行、当前授权、取消、恢复和上下文压缩须在三种语言同步实现并验证。

## Requirements

### Requirement: 原生语言 SDK 边界
仓库 SHALL 在一级 `typescript/`、`rust/`、`python/` 提供原生 SDK、构建和验证入口；共享规格与文档 SHALL 保留于根目录。新增语言 SHALL 实现既有共享合同，不能将占位接口或另一语言子进程包装当作完成。

#### Scenario: 开发者选择一种语言
- **WHEN** 开发者在对应目录安装依赖、运行示例和测试
- **THEN** SDK 以本语言运行时执行工作，遵循共同的 HTTP 和持久执行生命周期合同

### Requirement: change 同步完成
每个 OpenSpec change SHALL 分别记录三种语言的实现与对抗性验证；全部完成前 SHALL 保持未完成。历史 TypeScript 验收 SHALL 与新增语言补齐记录区分。

#### Scenario: 只有一种语言通过
- **WHEN** TypeScript 已通过，但 Rust 或 Python 的对应实现或故障验收仍缺失
- **THEN** 共享记录保持该语言未完成，不能宣称跨语言完成或将新 change 归档
