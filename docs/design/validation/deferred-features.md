# 待排期与暂缓纳入核心的特性边界

> **架构边界说明**：本文档明确记录在 **`v1.0.0`（GA 稳定主版本 · Schema v7 + 冻结公开 API + 严格 6 层无环 DAG）**基线之上，暂不纳入核心运行时范围、留待未来版本（如 Schema v8 或上层业务生态）按实际需求评估的扩展方向。已交付的核心能力——包括统一 `ConversationRegistry`、四动词生命周期（`close`/`cancel`/`terminate`/`deleteSession`）、原生 12 类 `role: "event"` 运行事件、`conversation_delegate` 专属轮与 8 个内置协作工具、`conversation_configure` 与结构化 `configure()` 回执、实时 `server.modelDefaults()` 与开放式 `bindingFallback`、协议感知 L2 `llm/estimate`、OpenAI `strict: true` 选择性区间压缩、统一 `InteractionChannel`、`postToInbox` 与 `usage-statistics@1.0.0`——详见 [架构总纲](../README.md)。

## 暂缓纳入核心的扩展方向

在未建立根 `openspec/` 正式提案并完成跨语言设计评审前，SDK 核心不预留以下特性的未激活空壳接口：

| 暂缓特性 | 核心设想 | 暂缓原因、当前上限与重评条件 |
|---|---|---|
| **`modelBindingHash` 线层同源指纹与能力参数分离** | 将持久化在 `assistant` / `request` 上的 `modelBindingHash` 拆分为纯线层传输身份哈希与独立能力字段（使仅调整 `contextTokens` / `maxOutputTokens` 不触发异源推理剥离或 `route_handoff`） | 改变已落盘 Schema v7 与 `implementationHash` v7 指纹计算口径，属破坏性存储变更；明确延期至未来 **Schema / Descriptor v8** 边界统一评估（当前 v7 卷维持位级稳定零 `409`） |
| **Pass-Through 跨对话告警直通路由** | 在运行时内部配置规则引擎，将外部涌入的异步告警或行情异动事件自动匹配并直通路由至某个最合适的子对话 | 路由规则高度依赖具体业务域语义；当前统一由**宿主编排层**通过 `conversations.list()` 选定目标 `conversationId` 后直接调用 `session.postToInbox()` 或 `session.directive()` 投递，保持运行时核心简洁正交 |
| **基于独立小模型的工具参数风险分类器** | 在工具执行门内挂载专用安全小模型对复杂自由参数做实时风险分级 | 当前已内置工具级确定性 `approvalPolicy` / `evaluateApproval` 人工审批挂起门（[第 1.6 节](../runtime/01-system.md#16-工具执行门与对接统一通道的审批挂起门)）；若业务需要小模型辅助评估，可直接在宿主提供的 `evaluateApproval` 函数内部按需调用 |
| **负面反馈事后归因与提示词审批发布流** | 自动对用户点踩会话发起事后归因分析并生成 `Profile` 提示词或技能修订动议 | 属于上层运营闭环（P4 候选设计见 [第 9 章](../service/09-feedback.md)），可在宿主层利用无锁 `SessionInspector` 只读轨迹接口、独立分析会话与 `updateSurface` / `SkillLoader` 构建 |
| **跨节点分布式会话写租约与热迁移** | 允许多个无共享存储的服务节点动态抢占并热迁移正在流式运行中的同一 `Session` | 当前采用双粒度本地 OS 文件锁（`'volume' \| 'session'`）配合接入层按 `sessionId` 一致性路由（[第 1.1 节](../runtime/01-system.md#11-部署范围与双粒度锁模型)），故障切换通过共享卷重挂载后显式调用 `recover()` 完成 |
| **内置供应商单价表与法币账单对账** | 在 SDK 内维护各模型实时单价并按美元/人民币硬限额熔断 | 模型定价与企业折扣随商业合同频繁变化；SDK 核心提供三语言齐平的 `usage-statistics@1.0.0` 五维 Token/7 字段 `cache` 事实与基于确认下界的 `maxSessionTokens` 水位（[第 11.3 节](../runtime/11-execution-boundaries.md#113-三层正交配额步内重试与活性看门狗架构)），法币折算由宿主计费层按 `byModel` 负责 |
