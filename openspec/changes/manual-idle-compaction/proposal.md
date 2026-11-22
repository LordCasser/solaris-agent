# interactive 空闲边界手动压缩（I-04a）

承接 PRD 的 I-04（主动手动压缩）、W-05（已闭合范围摘要压缩）、C-02（当前授权）与 C-05（显式恢复），落实[交付规划](../../../docs/prd/delivery-plan.md)中「I-04a 手动触发压缩」（F 波）的双模型裁定最小闭环与[上下文预算设计](../../../docs/design/runtime/08-context-budget.md#87-channel-类型与手动压缩)既有目标。**排序依赖**：本项排在[历史召回](../recall-compacted-history/proposal.md)（B 波）已交付之后实施，使手动压缩采用的历史区间可被后续主轮已注入的 `recall`（及必要 `read_artifact`）检索与精读。[交互对话需求](../../../docs/prd/interactive.md) · [工具调查需求](../../../docs/prd/workflow.md) · [基础服务需求](../../../docs/prd/core-service.md)

## Why

当前 Solaris 仅在模型主请求达到输入窗口预算或远端返回上下文长度溢出时触发 W-05 阻塞压缩。在长周期 `interactive` 调查对话中，用户往往希望在上一轮完整收尾、会话处于空闲状态时主动整理上下文：一方面在发起下一轮高成本提问前提前缩减长前缀体积、降低阻塞等待与突发预算失败风险；另一方面在主题切换时以显式、可审计、幂等的控制操作收束旧阶段。现行 `interactive-channel` 规格已预留 `manualCompact` 能力位，但尚未定义空闲触发入口、并发互斥边界、授权矩阵、无 `replacement` 主请求时的采用规则，以及与 B 波 `recall` 的联动合同。

## What Changes

- **空闲显式 `compact` 入口与 `manualCompact` 能力位**：在 `SessionView.capabilities` 公开布尔 `manualCompact`（`interactive` 为 `true`，`generation`/`workflow`/`loop` 为 `false`）；提供 `interactive` 空闲边界的显式手动压缩控制入口（`POST /channels/{channel}/sessions/{sessionId}/compactions` 及三语言同义原生 SDK 入口），请求体为 `{operationId, expectedHead: {branchId, head}}`，以 `operationId` 保证幂等与冲突检测。
- **与控制及提交面共享同一准入并严格互斥**：手动压缩与新 `submit`（含 `followUp`/`steer`/`interruptAndSend`）、`rewind`、`rebind` 及另一手动压缩竞争同一 session 串行提交边界并互相排斥。会话非空闲时拒绝手动压缩；手动压缩在途期间拒绝并发 `submit`/`rewind`/`rebind`/另一 `compact`，仅允许只读查询、显式取消（停止优先）与关闭保检查点。
- **复用 W-05 选区、原文保留、验证、采用与恢复纪律**：沿用 W-05 的闭合步选区、固定层与已接纳输入原文保留、五节结构与 `[ref:ID]` 引用校验、严格缩短检查及最多两次 `attempt`；因空闲边界尚无下一条待派发主请求，验证通过后原子提交该分支的摘要采用与操作回执，不创建伪造的业务 turn 或 `replacement` 请求，不移动 `branch.head` 或篡改不可变原历史。崩溃后显式 `recover` 若发现摘要候选已持久化，直接复核并采用（或按无效收尾），**绝不重新采样**。
- **分阶段授权与 B 波召回联动**：接纳边界核对 `configure` 与所选摘要模型的 `execute` 权限；摘要采样前与采用前（含恢复路径）复核当前 `execute` 以及被覆盖范围内全部必需材料来源与原具体 `prepared` 资源的 `read` 权限。采用成功后，后续在该分支接纳的 `interactive` 主轮自动识别该采用范围并按 B 波合同注入 `recall`（及必要 `read_artifact`），使被手动压缩的原文继续可查找、可精读、可按原资源撤权拦截。

### 最小范围与不做的内容

- **最小范围**：仅限 `interactive` 通道主对话在完全空闲边界的显式手动压缩（I-04a），严格复用 W-05 闭合选区/原文保留/校验/恢复与 B 波 `recall` 范围绑定；`manualCompact` 能力位落在 `SessionView.capabilities`，不新增用户可配 `configuration` 选项。
- **明确不做**：不实现 I-04b 提前后台异步压缩（`backgroundCompactAt`）或自动定时压缩；不对 `generation`/`workflow`/`loop` 开放手动压缩；不支持在主轮运行中或排队队列非空时强制插入压缩，也不允许由调用方自定义压缩提示词、强行突破 `keepRecentTokens` 裁切未闭合步或跳过输入原文保留；不新增自定义授权 `action` 词汇（继续使用既有 `configure`/`execute`/`read`/`cancel`）。

## Impact

- **受影响共同规格与拟议 Schema 影响**：
  - `interactive-channel`（当前 `0.2.0`）：更新 `Requirement: 实际能力声明` 的 `manualCompact` 状态，并新增空闲边界手动压缩入口、互斥、授权、恢复与召回联动需求；拟在交付时递增次版本（如 `0.3.0`）。
  - `tool-conversations`（当前 `0.2.0`）：对 W-05 `Requirement: Conversation 主请求按完整预算阻塞压缩` 作最小修订，注明 `interactive` 通道除预算/溢出阻塞触发外亦允许空闲手动触发，共享闭合选区、原文保留、五节校验与恢复纪律；拟与同期变更合并发布时统一递增次版本。
  - `session-configuration`（无需修改规格）：`manualCompact` 属于通道级 `SessionView.capabilities` 声明（与 `capabilities.rewind` 同层），不作为 `GET/PUT /configuration` 的可选配置面；手动压缩仅在接纳时只读冻结当前分支已有的 `main` 默认模型、输出预算与 `timeoutMs` 选择，不改写 `configuration.values`。
  - [usage-statistics](specs/usage-statistics/spec.md) 合并 B 波 `purpose=recall` 与 F 波 `origin=manual-compaction`，手动摘要按操作归属计入 session 用量。
  - [timeline-branches](specs/timeline-branches/spec.md) 补全无 replacement 的同批采用及沿创建链继承的条件。
  - 上述 schema 升版仅作拟议影响，不在本提案阶段修改现行 `openspec/specs/`、根 README 版本映射或实施矩阵。
- **兼容性与升级路径**：
  - 公开视图与协议：`SessionView.capabilities` 在既有 `rewind` 之外公开 `manualCompact`（向后兼容的增量字段）；新增空闲压缩入口不影响既有 `submit`/`rewind`/`rebind`/`cancel` 的合法请求格式，仅在手动压缩在途窗口对并发写入返回明确的 409 忙状态。
  - 持久数据：手动压缩采用记录沿用与 W-05 同形的分支压缩采用结构，旧会话冷开可正常读取既有历史并在空闲时发起首次手动压缩，无需迁移旧数据卷。
  - 验收门禁：须在 B 波交付基础上，由 TypeScript、Rust、Python 三语言全部完成实现、并发互斥/授权/恢复对抗性验收及源码目录外实际分发产物消费验证后，方可归档并更新实施矩阵。[设计](design.md) · [三语言验收任务](tasks.md) · [交互通道增量](specs/interactive-channel/spec.md) · [工具对话增量](specs/tool-conversations/spec.md)
