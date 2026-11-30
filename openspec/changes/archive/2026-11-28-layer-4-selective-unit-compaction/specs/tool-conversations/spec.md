## MODIFIED Requirements

### Requirement: 完整上下文预算
每次组装 `Conversation` 模型请求及计算双水位压缩阈值时，预算核算器 SHALL 完整计入静态系统指令、同源挂载的 Layer 4a/4b 工具提示词、激活工具与输出 JSON Schema、当前分支有效历史投影（`CompactionView + RawTail`）、待注入动态状态增量及预留输出空间，确保预估窗口与实际出站载荷一致。

#### Scenario: 工具准入新增大 Schema 与 usagePrompt 后立即反映于预算水位计算
- **WHEN** 延迟工具准入使系统提示词与工具 Schema 显著增大并跨过 `backgroundTriggerRatio`
- **THEN** 下一次 `BoundaryCommit` 预算快照准确反映新增开销并按水位触发后台压缩

### Requirement: Conversation 主请求按完整预算阻塞压缩
当 `BoundaryCommit` 核算完整上下文预算达到或超过 `blockingLimitRatio`（默认 `0.95`）时，主循环 SHALL 在发出普通模型请求前进入 `BlockingCompact` 相位（优先复用在途单飞压缩，必要时同步执行基于 `sideband` 的单元跨度压缩），直至有效上下文回落至模型物理窗口安全上限之内；若压缩后仍超出硬上限则拒绝盲目发送超限请求并返回明确上下文溢出错误。

#### Scenario: 单轮打满窗口上限时先完成阻塞压缩再发起主采样
- **WHEN** 对话上下文逼近模型窗口 96% 且无在途压缩
- **THEN** 运行时先通过 `BlockingCompact` 生成并采纳 `CompactionView` 释放窗口，再发出主推理请求

### Requirement: 摘要只处理闭合的历史前缀
无论是异步压缩、阻塞压缩还是显式手动 `compact()`，`captureSnapshot` SHALL 仅截取截至最近一个完整闭合 `ContextUnit` 边界 `snapshotSeq` 的历史单元序列 `[u_1..u_N]`，绝不纳入尚未完成 `role: 'tool'` 配对的半截工具批次或未提交流式分片。

#### Scenario: 工具批次仍在执行中触发后台压缩仅截取上一闭合单元边界
- **WHEN** 单元 `u_1..u_8` 已闭合，第 9 步工具仍在运行未完成配对时触发压缩
- **THEN** 压缩快照严格截止于 `u_8`，第 9 步在配对闭合后作为 `RawTail` 自然保留在尾部

### Requirement: 摘要候选通过验证后才可替换上下文
压缩 `sideband` 返回的候选结果 MUST 同时通过 `CompactionPlanSchema` 结构校验、`[u_1..u_N]` 连续无遗漏无重叠分区校验、非空摘要文本校验以及净 Token 缩减收益校验后，方可通过 `commitCompactionView` 替换模型上下文投影；任一校验失败时 SHALL 丢弃该候选并维持既有上下文视图不变。

#### Scenario: 模型返回存在单元空洞的非法跨度计划被拒绝采纳
- **WHEN** 快照包含 `u_1..u_10`，而压缩返回的 `spans` 遗漏了 `u_5`
- **THEN** 分区校验器拒绝该候选，原有上下文投影保持完好不发生损坏

### Requirement: 压缩保留原始输入并隔离冻结请求
采纳 `CompactionView` SHALL 仅更新该分支后续新请求的模型上下文投影，底层 `SessionJournal` 中的全部原始外部输入、助手推理与工具记录保持不可变可查；在 `CompactionView` 提交前已经冻结在途的采样重试请求继续按其出生时的上下文载荷发送，不受事后提交的压缩视图干扰。

#### Scenario: 压缩生效后宿主分页查询历史仍获得完整未折叠原始消息
- **WHEN** `u_1..u_6` 被折叠进 `CompactionView` 后宿主调用对话历史读取接口
- **THEN** 宿主历史接口仍完整返回 `u_1..u_6` 的原始逐条消息，仅发往大模型的上下文窗口使用折叠后的紧凑视图

### Requirement: 取消和恢复不得采用失效候选
当对话发生分支回退、会话关闭或在途压缩被取消，抑或落后快照（`snapshotSeq <= coveredThroughSeq`）的旧异步压缩迟到返回时，`commitCompactionView` 的分支匹配与单调序号 CAS 守卫 SHALL 拒绝写入失效候选；崩溃重启后的 `recover()` 仅认可已原子落盘的 `CompactionView`。

#### Scenario: 旧水位异步压缩晚于新阻塞压缩返回时被 CAS 自动丢弃
- **WHEN** 覆盖至 `u_8` 的慢速异步压缩尚未返回期间，对话已完成覆盖至 `u_12` 的新压缩并落盘，随后 `u_8` 候选返回
- **THEN** `commitCompactionView` 因 `8 <= 12` 原子忽略旧候选，不会导致上下文视图倒退

### Requirement: 在已采用压缩的冻结回答中提供召回
一旦当前分支的模型上下文投影中包含至少一个已生效的 `compact` 折叠摘要跨度，运行时 SHALL 自动同源挂载内置工具 `recall_context` 及其 Layer 4a 指引（当分支尚未发生任何折叠压缩时保持物理缺席），使模型可在需要核对精确细节时按需回查底层原始单元。

#### Scenario: 首次压缩生效前后自动控制 recall_context 挂载状态
- **WHEN** 对话前 5 轮未触发压缩，第 6 轮采纳首个包含 `compact` 跨度的 `CompactionView`
- **THEN** 前 5 轮请求不含 `recall_context`，自第 6 轮压缩生效后的首次新请求起自动挂载 `recall_context`

### Requirement: 以确定坐标精读或按问题查找原文
内置 `recall_context` 工具 SHALL 支持直接传入 `compact` 摘要锚点标注的被折叠闭合单元坐标区间（如 `[startUnitId, endUnitId]`）确定性精读原始消息与工具回执摘要，也支持在当前分支已折叠单元范围内按关键词或问题检索匹配片段（可选开启单次辅助合成），所有召回结果严格限定在当前分支祖先历史之内。

#### Scenario: 模型根据摘要块标注的单元坐标精确取回被折叠的代码补丁原文
- **WHEN** 摘要锚点标明折叠了 `[u_3..u_5]`，模型调用 `recall_context({ startUnitId: 'u_3', endUnitId: 'u_5' })`
- **THEN** 工具从持久日志精确还原并返回 `u_3..u_5` 的原始闭合单元内容
