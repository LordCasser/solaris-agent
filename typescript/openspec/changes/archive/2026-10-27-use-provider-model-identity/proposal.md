# TypeScript provider/model 身份

## Why

原 ModelRef 对象与 endpoint 装配不能表达目录别名。按根共同合同迁移公开结构类型和持久请求身份。

## What Changes

- 落实[根共同 change](../../../../../openspec/changes/archive/2026-10-27-use-provider-model-identity/proposal.md)的 TypeScript 实现。
- 迁移本语言示例、测试、类型与实际 tarball 消费者，并记录分阶段验证。

## Capabilities

### Modified Capabilities

- `native-runtime`：本语言的原生装配、不可变提交和读取边界。

## Impact

0.1.0 初始发布前切换，不增加兼容入口或迁移旧卷；共同字段、错误与数值均引用根合同，不另定义语言版行为。
