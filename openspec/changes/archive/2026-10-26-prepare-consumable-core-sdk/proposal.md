# 可独立消费的核心 SDK

## Why

用户要求多个业务项目通过升级包复用 Solaris 核心，并明确 0.x 可声明破坏性更新、1.0 起维护兼容性及共同 schema 版本。前置为已归档的 `add-multilanguage-sdks` 和语言内部架构调整，承接根 PRD 的通用 SDK 定位，不扩展新的业务能力。

当前 TypeScript/Python 将可变运行状态和装配映射暴露给应用，Rust 公开内部日志与投影模块；Python/Rust 缺少打包后的外部消费者验证，版本映射也尚未自动核对。目录分层本身不能保证下游不绑定实现细节。

## What Changes

- 将三语言支持的入口限定为服务装配、session/submission 句柄、业务扩展及通用适配，内部提交、运行队列和存储投影不作为公共 API。
- 隔离调用方可变装配数据，保留宿主提供的普通回调，不增加插件容器或另一套执行状态。
- 将内部入口收敛纳入尚未正式发布的 `0.1.0` 初始版本；整体、三语言包及六项 schema 均保持 `0.1.0`，既有共同数据和 HTTP/恢复语义不变。
- 增加独立打包消费、版本/schema 一致性检查和 CI 构建产物，业务项目按版本依赖 SDK。

## Capabilities

### New Capabilities

无。

### Modified Capabilities

- `multilanguage-sdk`：公共包边界与打包消费者验收。

## Impact

TypeScript 不再从根入口提供服务/句柄类的运行时构造入口；Python 的内部属性改为私有约定；Rust 内部模块路径不再公开，支持类型从 crate 根导入。正常服务工厂与会话操作保留。0.x 不保留旧内部路径兼容层。

本轮不发布到外部 registry、不改变许可证、不新增 wire schemaVersion、timeline 或旧任务自动迁移。代码升级仍执行原实现摘要和显式恢复规则，未完成工作不能因包版本更新而跳过依赖核对。
