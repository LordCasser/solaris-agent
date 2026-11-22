# 交付记录与未交付规划

本文档记录 Solaris Agent 从早期分阶段原型（MVP-0 至 MVP-2）到三语言原生 SDK 正式发布（`0.1.0` 与 `0.2.0`）的交付轨迹，并列出尚未纳入核心包的候选能力。各特性的详细测试计数与跨语言验证证据见 [跨语言实施与验收矩阵](../implementation-matrix.md)。

## 优先级阶段总览

| 优先级 | 能力范围 | 当前状态 |
|---|---|---|
| P0 | 持久接纳、幂等重试、三态授权、停止优先、显式恢复与单次 `generation` | 三语言已交付并归档 |
| P1 | 工具调用、不可变附件、固定程序 `workflow`、必备 `end` 工具与漏调纠正、已提交工具事实读取 | 三语言已交付并归档；`0.2.0` 新增直接请求同 key 在途唯一与 workflow 通道级期限声明 |
| P2 | `interactive` 多轮对话、固定间隔 `loop`、已闭合范围阻塞压缩、受监督父子对话委派、同文件 `timeline` 分支与 `rewind`、模型目录身份与用量统计、有限配置与共享预算、会话元数据/删除与 `rebind` | 除 W-06（动态调查计划）、C-09（额外协议）、C-10（跨会话报表）、C-11（按需 `load_skill`）外，其余全部在三语言交付并归档 |
| P3 | 交互增强与执行效率扩展 | `steer` 同轮补充、`interruptAndSend` 原子打断、普通工具批次有界并发（`maxConcurrentTools`）、同阶段多 key 并行调查已提前交付；手动/提前后台压缩、权限模型自动分类与缓存估算校正待排期 |
| P4 | 待业务侧确认的领域规则与 Feedback 改进闭环 | 暂缓，详见 [待确认事项](deferred-decisions.md) |

## 早期三个 MVP 的验证目标与演进说明

项目启动初期曾通过三个递进式 MVP 建立核心执行边界，后续特性均在此基础上扩展：

| 早期阶段 | 最初验证的核心命题 | 关联需求 | 当前实现演进说明 |
|---|---|---|---|
| MVP-0 | 单次无工具生成在连接断开后可查，进程重启后有确定性的恢复或收尾语义 | C-01 至 C-08、G-01 至 G-03 | 恢复入口统一命名为 `recover`；崩溃时尚未保存结果的 generation 收尾为 `result-unknown`，仅在因授权未知处于 `blocked` 且未到期时恢复原冻结请求 |
| MVP-1 | 无需人工中途介入的多阶段取证工作流，持久化工具原始证据并由程序控制阶段流转 | W-01 至 W-04 | 后续补齐了必备本机 `end` 工具、漏调 `end` 原预算内纠正、工具批次有界并发、同阶段多 key 并行调查、直接请求同 key 在途唯一及通道级期限声明 |
| MVP-2 | 同一会话内连续多轮追问，忙时排队，页面刷新重连后准确补齐已提交历史 | I-01、I-02 | 后续补齐了 `steer` 安全边界同轮补充、`interruptAndSend` 原子打断、`rewind` 分支重选以及空闲显式 `rebind` |

## OpenSpec 拆分

以下为已验收并归档的核心 OpenSpec 变更提案（完整列表见 `openspec/changes/archive/`）：

| 变更提案（Change） | 交付内容摘要 |
|---|---|
| [build-durable-generation](../../openspec/changes/archive/2026-10-23-build-durable-generation/proposal.md) | 基础会话服务、持久接纳与 `generation` 通道 |
| [add-tool-workflows](../../openspec/changes/archive/2026-10-23-add-tool-workflows/proposal.md) | 工具注册、有界模型投影与 `workflow` 检查点推进 |
| [add-interactive-channel](../../openspec/changes/archive/2026-10-23-add-interactive-channel/proposal.md) | `interactive` 主对话、`followUp` 队列与流式观察 |
| [add-loop-channel](../../openspec/changes/archive/2026-10-24-add-loop-channel/proposal.md) | L-01 至 L-05：固定间隔调度与轮次独立上下文 |
| [add-blocking-compaction](../../openspec/changes/archive/2026-10-26-add-blocking-compaction/proposal.md) | W-05：模型窗口预算与已闭合历史范围的阻塞摘要压缩 |
| [add-committed-tool-facts](../../openspec/changes/archive/2026-10-26-add-committed-tool-facts/proposal.md) | 已提交工具事实分页与原始结果只读查询 |
| [add-workflow-end-tool](../../openspec/changes/archive/2026-10-26-add-workflow-end-tool/proposal.md) / [correct-missing-workflow-end](../../openspec/changes/archive/2026-10-27-correct-missing-workflow-end/proposal.md) | workflow 必备本机 `end` 工具与漏调 `end` 的原预算内纠正 |
| [add-supervised-delegation](../../openspec/changes/archive/2026-10-27-add-supervised-delegation/proposal.md) / [extend-conversation-wait](../../openspec/changes/archive/2026-10-29-extend-conversation-wait/proposal.md) | W-07：受监督父子对话、`observe(wait=true)` 同树等待与环检测、`ask`/`send` |
| [use-provider-model-identity](../../openspec/changes/archive/2026-10-27-use-provider-model-identity/proposal.md) / [add-token-cache-statistics](../../openspec/changes/archive/2026-10-27-add-token-cache-statistics/proposal.md) | M-01 至 M-03、U-01 至 U-05：`providerId/modelId` 身份与逐字段确认的 token/缓存统计 |
| [add-timeline-branch-rewind](../../openspec/changes/archive/2026-10-27-add-timeline-branch-rewind/proposal.md) | R-01 至 R-06：同文件分支、安全点、`rewind` 与 workflow 显式续行 |
| [add-session-configuration](../../openspec/changes/archive/2026-10-27-add-session-configuration/proposal.md) | 会话有限配置选项、`skills` 目录选择与输入树共享执行预算 |
| [rewrite-native-sdks](../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/proposal.md) | 三语言从头原生重写；交付 `steer`、工具批次有界并发、同阶段多 key 并行调查、全动作面授权与只读表面 |
| [close-contract-gaps](../../openspec/changes/archive/2026-11-11-close-contract-gaps/proposal.md) | 补齐会话管理（open/metadata/list/delete）、实现指纹与 `rebind`、MCP 动态工具源、中断摘要恢复续做等 17 族合同细节 |
| [unique-direct-request-key](../../openspec/changes/archive/2026-11-18-unique-direct-request-key/proposal.md) | `0.2.0`：workflow 同一次 `advance` 内直接请求同 key 在途唯一 |
| [workflow-deadline-declaration](../../openspec/changes/archive/2026-11-19-workflow-deadline-declaration/proposal.md) | `0.2.0`：workflow 通道级 `timeoutMs` 期限声明与配置面上限接入 |

## 待排期候选能力（尚未交付）

以下能力按实际业务需求独立排期，未立项前不在核心包中预留空壳接口。2026-11-19 双模型架构裁定（gemini-4-neon 与 gpt-6.2-sol 独立判定）已给出纳入顺序与延后触发条件，详见各行备注；已裁定纳入的三项在对应根 change 立项后开工。

| 需求编号 | 优先级 | 候选方向 | 最小闭环范围说明 |
|---|---|---|---|
| 跨对话附件引用交付 | 已裁定纳入（E 波） | 同一输入归属树内显式交接 | 先补 `send`/收件记录的原生产者谱系持久化（现仅存 sources），再以显式交接字段把已闭合调用的 `p1.` 交给父/同树对话续读；两道读门、撤权零交付、原工具恰执行一次。两模型一致裁定核心 |
| I-04a 手动触发压缩 | 已裁定纳入（F 波） | 空闲 `interactive` 显式 `compact` 入口 | 复用 W-05 闭合选区/原文保留/摘要采用；与新输入、`rewind`、`rebind` 互斥；`capabilities.manualCompact` 能力位；排序在历史召回（B 波）之后，使手动压缩范围可被 recall。两模型一致裁定核心 |
| 同轮原位打断 | 已裁定纳入（G 波，排最后） | `pending` 投递态 + 精确 `turnId` 的 `interrupt` 模式 | 停止当前采样但保留原 `Turn`；设计已预留 pending 状态。双模型分歧项（Sol 即做 / Neon 延后至慢模型+存活子调查实测痛点），架构裁定纳入但排 E/F 之后 |
| W-06 动态调查计划 | P2 | `add-dynamic-investigation-plans` | 延后。触发：≥2 个真实工作流在 `advance` 上重复编写“规划→阶段 ID→限次修订→检查点恢复”样板并收敛出稳定 schema。两模型一致 |
| C-09 额外模型协议 | P2 | `extend-byok-protocols` | 延后。触发：生产目标必须直连原生 Anthropic Messages / OpenAI Responses 且兼容网关不可用（两模型共同给出的排序反例：该条件成立时 C-09+缓存控制跃升最优先） |
| I-04b 提前后台压缩 | P3 | `add-background-compaction` | 延后（Neon 主张纳入、Sol 主张延后，裁定取保守侧）。触发：手动压缩落地后，W-05 阻塞等待实测使首 token P95 超标且软硬阈值间有可利用时间窗 |
| C-10 跨会话统计报表 | P2 | `add-usage-reports` | 不属 SDK 核心：归宿主观测/BI 聚合层，SDK 提供单会话权威计量。两模型一致 |
| W-08c 权限自动分类 | P3 | `add-permission-classification` | 不属 SDK 核心：宿主安全策略负责分类与人工确认，SDK 维持三态授权执行门。两模型一致 |
| C-12 缓存与估算校正 | P3 | `tune-context-cache` | 延后。触发：B/C/D 冻结最终请求前缀后，实测 `hitRate`/`inputCoverage` 不达标或估算误判超阈 |
| D-01 至 D-07 | P4 | 待业务侧确认后立项 | 用户反馈闭环及垂直业务场景归业务应用。两模型一致 |
| 跨会话通信 / 独立后台任务 / 多节点租约 / 热备 / 检查点自动迁移 / 完整诊断导出 | — | 归宿主编排、部署与运维层 | 不属 SDK 核心，破坏单会话取消域与共享预算守恒。两模型一致 |
