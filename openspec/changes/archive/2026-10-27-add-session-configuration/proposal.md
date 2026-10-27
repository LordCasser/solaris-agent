# 会话受限配置与 skills 选择

## Why
客户端需要在宿主允许的范围内调整后续 conversation 行为；直接暴露 channel 会泄露私密装配信息，并可能绕过工具、委派和预算边界。

## What Changes
- 声明 conversation 指令预设、模型、输出预算和工具，以及每输入预算、委派限制、目录型 skills 选择器。
- 新增 session configuration GET/PUT 与 configure 授权动作；更新只影响之后接纳的输入。
- 开放的模型和工具调用额度按一次输入的整棵委派树共享，超额通过原停止与回执配对路径收尾。
- 在原 Journal 内固定选择、恢复所属请求和保持不可变历史，三种语言同步实现。
- 初始版本仍为 0.1.0；新增 session-configuration schema 0.1.0。不提供旧内部日志自动迁移。

## Impact
共享合同见 [session-configuration](../../../specs/session-configuration/spec.md)。影响 channel 定义、Session API、HTTP、输入接纳、模型前缀和恢复校验；不新增 agent、运行时注册框架或配置任意路径接口。
