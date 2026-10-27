## ADDED Requirements

### Requirement: 原生 provider 目录与冻结身份

TypeScript SHALL 用 ServerOptions.providers 与 Provider/ProviderProtocol 结构类型装配唯一接入目录，generation/role 与 Access.model 使用字符串 key。Request.model SHALL 与原锁定配置及 wire payload 的映射一起校验，完整校验及按写集增量校验 SHALL 拒绝更改既有请求身份。

共同合同见[根 change](../../../../../../../openspec/changes/archive/2026-10-27-use-provider-model-identity/proposal.md)。

#### Scenario: 模型目录项使用不同 wire 名
- **WHEN** 调用方选中包含额外斜线的目录 key
- **THEN** 授权与 Request 保留原字符串，异步协议仅接收原 Provider 和锁定 wire payload

## MODIFIED Requirements

### Requirement: 稳定的 SDK 服务句柄

TypeScript 根入口 SHALL 通过 `createAgentServer` 返回冻结的 `AgentServer` 句柄，其公开操作仅包括 `createSession`、`openSession`、`listSessions`、`recover` 与 `close`。运行时 Map、许可池、配置、协议及关闭状态 SHALL 保持在 SDK 实现边界内；`AgentRuntime` 可以供仓库源码级白盒测试使用，但 SHALL NOT 由 package 根入口或 package exports 暴露。`Session` 与 `Submission` SHALL 由公开工厂产生并通过类型声明描述。

runtime SHALL 在装配时保存 `ServerOptions` 的浅拷贝并冻结该副本，后续修改调用者的 options 顶层字段不得改变已创建服务。channel 与 provider 数据继续由既有定义及校验路径复制冻结；回调函数仍由部署进程持有。

#### Scenario: 独立安装根包
- **WHEN** 消费者只安装打包后的通用 SDK 并调用 `createAgentServer`
- **THEN** 得到的句柄只包含五个服务操作，不暴露 sessions、options、permits 或 AgentRuntime 构造入口；严格 TypeScript 消费者不能访问这些内部成员

#### Scenario: 工厂之后替换装配 options
- **WHEN** 调用方在创建服务后替换原 options 的实现摘要、授权回调、协议或 provider 列表
- **THEN** 已创建服务继续使用装配时保存的顶层配置，且既有 session 仍按原实现依赖和授权检查处理

#### Scenario: 定义 0.1.0 初始服务句柄
- **WHEN** TypeScript SDK 确定首次正式打包版本的公共边界
- **THEN** 根入口只提供 `createAgentServer` 工厂及五个公开服务操作，不将实现类和值对象作为稳定入口；该边界不声明已有发布或兼容迁移
