## Context

采用架构的 [HTTP/SDK](../../../../docs/design/service/02-api.md)、[JSONL 存储](../../../../docs/design/runtime/04-storage.md)、[模型协议](../../../../docs/design/runtime/07-models.md) 中 generation 所需的子集。目标是一个可演示、可故障验证的服务，不先创建所有后续模块。

## Goals / Non-Goals

实现可信主体提交一次生成后，可断连查询、取消并在进程重启后恢复。只装配 generation；不预建 conversation、turn、工具状态、反馈记录或插件接口。

## Decisions

1. 使用 Node.js/TypeScript 单进程和一个可写数据卷。每个 session 一个串行提交入口，一行 JSONL 保存一个批次；内存查询索引可从日志重建，不先上 SQLite。
2. 认证入口由服务代码把受控凭证映射到稳定 principal，并提供当前授权检查。测试配置至少两个主体及可撤销权限；不接受正文 userId 作为身份。实际 IAM 接入留待业务确认。
3. 实现现有 createSession/openSession、submit/findInput、凭据 wait、watch/abort、resume/close 的最小接线；REST 提供 session 创建/列表/查询、inputs 提交/列表/查询/events 和 cancellations。SDK 只是同一路径的普通函数，不另建网络客户端包。ID、响应码及读取授权按第 2 章，不额外设计 generation 专用提交 API。
4. 首个协议采用 Chat Completions，已通过 BigModel glm-5.3-flash 的限定真实联调，证据见 docs/development.md。sampler 只做一次调用，关闭 SDK 隐藏重试；原请求记录管理有界 attempt。协议入口按普通函数扩展，不预装另两种 SDK。密钥从部署解析，日志只保存引用与非敏感模型配置。
5. 内容直接来自受控部署配置，session 保存所用内容和实现标识；请求保存实际准备结果。恢复核对当前实现，不托管旧代码，不建设内容发布日志、经验目录或 hook 管理系统。完整输入估值加输出预留检查预算；无历史可压缩则失败。只接受正常结束且通过 readOutput 的回答，禁止工具和自动格式修复。
6. SDK 和 HTTP 共用提交路径。SSE 只发输入状态、活动和校验后的结果，不发未校验正文。按原记录保存 acceptedAt、terminalAt 和 attempt.recordedAt，以及已知 usage/usageFinal；重试和恢复不重置这些事实。统计聚合和缓存优化不在本 change。

## Failure and Recovery

提交成功后才派发或确认接纳，读接口不触发恢复。完整终态只读；准备未保存可以在仍有资格时重做，已冻结请求使用原内容登记新 attempt。模型重发可能重复计费，不承诺远端恰好调用一次。

使用架构第 5.5 节的停止顺序及有限收尾。停止先提交则迟到成功或协议错误均不能覆盖；成功先提交则保留。shutdown 只关闭本地调用并保留检查点。JSONL 提交不明停止派发，重开记录判断；只有末尾未换行记录可以截除。运行 log 输出失败不能触发业务重试。先处理停止和到期，其余工作才因恢复依赖不足或授权未知保持 blocked；运行中确认撤权则失败收尾。获准的通用取消不依赖旧模型凭证或业务函数，单纯读取失权只拒绝交付，不改变这些执行事实。

## Risks / Trade-offs

一个协议不等于所有兼容 endpoint 均已支持，需实际联调。JSONL 本阶段只保证约定的进程恢复，不承诺断电零丢失。业务输出正确率、SQL 语义和真实 IAM 均未验证，不混入基础服务验收结论。
