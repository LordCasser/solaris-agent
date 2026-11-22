# 6. 实现验收

本章定义 Solaris Agent 的工程实现约束、阶段交付顺序、核心边界与故障验收矩阵、跨语言对齐规范，以及接入生产身份认证（IAM）的集成边界。

## 6.1 首版范围

功能优先级、阶段划分与已交付状态统一由 [PRD 交付记录](../../prd/delivery-plan.md) 和 [跨语言实施矩阵](../../implementation-matrix.md) 维护。核心工程取舍遵循以下准则：

1. **保持最小闭环**：SDK 只实现四类通道执行、持久接纳、三态授权、工具取证、受监督委派、分支回退与显式恢复所需的机制；不引入分布式作业调度器、脱离父生命周期的后台 Agent、动态插件容器（如 Cordis）、代码热更新或自定义工作流 DSL。
2. **标准库与成熟生态优先**：各语言优先采用标准库、主流异步运行时（Node.js >= 24 原生异步与 `node:sqlite`、Rust Tokio、Python `asyncio`）和官方 MCP SDK；外部输入与模型结构化输出必须经过运行时 Schema 校验，不能仅依赖编译期静态类型。
3. **能力诚实暴露**：会话视图中的 `capabilities` 字段如实反映该通道当前已交付的能力开关；尚未纳入核心包的目标设计（见 [待排期特性](deferred-features.md)）不得在公开配置或能力标志中谎报支持。

## 6.2 实现顺序

跨语言特性的开发与验收遵循 OpenSpec 增量流程：

- 凡涉及共同功能、公开接口或可观察执行语义的变更，先在根 `openspec/` 更新或新增规格与 change，再同步在 TypeScript、Rust、Python 三个语言中实现并通过验收。
- 每个阶段既运行受控单元测试与跨语言契约对拍脚本（`scripts/check-*.py`），又针对持久接纳、崩溃截断与恢复执行真实子进程 `SIGKILL` 测试。

## 6.3 必须验证的边界

下表汇总核心运行时机制在对抗性测试与跨语言验收中必须覆盖的关键边界：

| 机制领域 | 边界或并发竞争条件 | 预期可观察行为 |
|---|---|---|
| 输入接纳与队列 | 活动 `Turn` 超时或被取消时，队列中同时存在 `followUp` 与未认领 `steer` | 终态批次按 `queue` 策略（`discard`/`preserve`）处置 `followUp`；未认领的 `steer` 在同一批次自动退回 `next-turn` 队列，按原接纳顺序参与后续新 `Turn` |
| 输入接纳与队列 | 队列中某条排队的 `followUp` 自身已过 `deadlineAt`，而前序 `Turn` 仍在运行 | 仅将过期项标为 `discarded`，不连带取消正在运行的 `Turn` 或队列中其他未过期输入 |
| 配置与技能注入 | 会话创建时从 `configuration.knowledge` 读取技能目录，后续文件变更或撤权 | 输入绑定创建时冻结的 `SKILL.md` 快照；恢复与派发时重新核对 `skill:<id>` 来源权限，路径穿越（`..`）在装配期直接拒绝 |
| 提示词与来源隔离 | 工具回执、技能正文或跨对话 `send` 消息中包含试图覆盖权限或篡改计划的指令文本 | 保持材料的数据来源标记（`sources`），不提升为可信系统指令，工具执行门仍按锁定配置拦截越权动作 |
| 工具取证与恢复 | 工具执行返回大体积结果，或在派发标记落盘后、证据落盘前进程崩溃 | 大结果写入不可变附件并向模型返回有界 UTF-8 投影；崩溃恢复时非幂等已派发工具收敛为 `result-unknown` 配对回执，绝不盲目重复执行 |
| 工具批次有界并发 | 配置 `limits.maxConcurrentTools > 1` 且模型一次返回多个普通工具与系统协调工具 | 连续普通外部工具按上限分组并发执行，系统协调工具保持串行栅栏；全部配对回执按原序齐备后才发起下一次模型请求 |
| 受监督委派与等待 | 父子、兄弟对话并发调用 `observe(wait=true)`、`ask` 与 `send`，或构造循环等待 | `observe(wait=true)` 不占模型信号量；自等待、子等祖先及多方循环等待在接纳时即返回 `wait-deadlock` 工具错误 |
| 停止优先级裁决 | 用户取消（或到期）与模型流/工具正常返回在同一时刻竞争提交 | 单会话串行队列定序：若停止决定先落盘，迟到的模型成功响应或工具结果被丢弃，统一以 `cancelled`/`deadline` 收尾 |
| 时间线分支与 `rewind` | 空闲时从安全点 `rewind` 创建分支 B，而原分支 A 截点之后包含压缩摘要或失权材料 | 忙时拒绝 `rewind`；分支 B 仅继承截点之前已采用的摘要与来源，不受原分支截点之后 `A4` 节点的失权材料阻塞 |

## 6.4 实现职责

三语言核心模块按以下职责边界划分并各自承担不变式检查：

| 模块层 | 核心实现职责 | 禁止跨越的边界 |
|---|---|---|
| `server` / `definitions` | 校验 Provider 目录、工具 Schema、通道配置与 `configuration.knowledge` 目录；管理数据卷 OS 独占锁与会话句柄表 | 不在装配期跳过 Schema 校验，不允许两个进程同时可写打开同一数据卷 |
| `storage` | 维护单会话串行提交队列、UTF-8 JSONL 原子批次追加、不可变附件原子发布、尾部半行截除与按需派生读索引校验 | 提交回调内禁止执行网络 I/O；派生读索引失配时必须整体回退全量日志重放 |
| `session` / `core/execution` | 执行幂等去重、三态授权复核、四类通道状态机流转、两阶段显式 `recover`、`whenIdle` 与静止会话删除 | 只读查询严禁触发恢复或写日志；已提交终态严禁被迟到回调覆盖 |
| `core/context` / `core/model` | 组装分层上下文、计算 `bytes / 3` 窗口预算、执行闭合步阻塞压缩、管理 `requestRef`/`attempt` 与五项 Token 确认 | 密钥不落盘；`stop = length` 截断响应禁止当作成功回答或触发工具调用 |
| `core/tool` / `core/conversation` | 执行工具三级过滤、参数与证据持久化、有界投影格式化、`read_artifact` 分页、父子委派生命周期与有向等待图防环 | 工具未全部配对回执前禁止开启下一轮采样；父级终结前必须等待全部子对话收尾 |

## 6.5 本地与故障验证

除常规单元与集成测试外，三语言实现均包含针对持久性与进程中断的故障注入验证：

1. **真实子进程 `SIGKILL` 恢复测试**：在输入刚接纳、模型流生成中、工具派发标记刚落盘、工具证据已落盘以及 `workflow` 阶段检查点刚提交等关键位置直接向工作子进程发送 `SIGKILL`，重启后验证日志尾部恢复、按 `requestId` 幂等找回以及两阶段显式 `recover` 的确定性收敛。
2. **日志损坏与半行截断测试**：人为构造末尾无换行半行、中间行 JSON 损坏、`commitSeq` 跳号、引用缺失以及派生读索引摘要失配，验证半行安全截除、中间损坏报 `corrupt-session`（503）以及派生索引自动回退全量重放。
3. **源码外打包消费验证**：通过 `npm pack`、`uv build --wheel` 与 `cargo package` 生成实际分发产物，并在脱离仓库源码树的临时目录中安装运行端到端验证，确保发布产物不遗漏任何运行时资源或内部模块。

## 6.6 多语言对齐要求

TypeScript、Rust、Python 三套实现通过以下机制保持跨语言可观察行为一致：

- **共同 OpenSpec 与 Schema 版本**：根 `openspec/specs/` 下的 11 项共同数据契约声明独立 Schema 版本，由 `scripts/check-release.py` 强制核对三语言包版本、锁文件与根 `README.md` 版本表一致。
- **跨语言契约对拍脚本**：通过 `scripts/check-http-contract.py`、`scripts/check-workflow-contract.py`、`scripts/check-timeline-contract.py`、`scripts/check-model-usage-contract.py`、`scripts/check-conversation-wait-contract.py` 与 `scripts/check-configuration-contract.py` 对三语言运行相同的多步与对抗场景，逐字段比对输出状态与持久投影。

## 6.7 待补充：现有 IAM 接入

SDK 在架构上通过 `Principal`（`namespace`、`id`、`scope`）和宿主注入的 `authenticate` / `authorize` 回调完成多租户与资源权限隔离。在将基于 Solaris Agent 构建的业务服务接入企业生产环境前，上层宿主应用需完成以下 IAM 集成闭环：

1. **网关认证与主体映射**：在 HTTP/网关层验证生产身份凭据（如内部 SSO JWT、服务间 mTLS 或 API Token），并将其确定性地映射为不可伪造的 `Principal` 对象传入 SDK。
2. **细粒度资源授权对接**：将宿主 `authorize(principal, session, action, { channel, model, sources })` 对接至企业权限中心，落地对具体资产域、日志库来源（`sources`）和模型目录项（`providerId/modelId`）的实时权限查询与撤权感知。

## 6.8 Channel 与计划调查验收

四类通道与多步调查的专项验收重点如下：

| 验收维度 | 核心判据 |
|---|---|
| 通道类型隔离 | `generation` 配置工具或委派在装配期直接拒绝；`generation` 与 `workflow` 拒绝接纳第二个普通外部输入 |
| Workflow 阶段与 `end` 闭环 | 调查子对话必须通过 `end` 工具提交符合 Schema 的候选；模型遗漏 `end` 直接停止时自动触发同轮纠正；同 `key` 直接请求禁止并发重复在途调用 |
| 同阶段多调查并行与恢复 | 单次 `advance` 并发等待多个不同 `key` 调查时按 `key` 串行合并状态；崩溃恢复后已终结调查直接命中缓存返回，不重复取证 |
| Loop 周期调度与双粒度取消 | 首次提交锚定节拍，超时轮次跨过的触发点跳过不补跑；`scope: "current-turn"` 仅停当前轮，`scope: "session"` 永久停止整个调度 |
