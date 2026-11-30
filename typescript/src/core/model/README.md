# `core/model/` — 逻辑模型请求冻结、Attempt 执行与 v5 调度投影

`core/model/` 管理单次逻辑模型请求（`FrozenRequest`）的构建与预算估算、配置换算、单次网络尝试（`runAttempt`）的流式执行与超时看门狗集成、流式预览观察（`AttemptObservation`）、v5 异步调度投影以及按需技能目录披露。

## 架构位置与职责边界

本模块位于 [core/execution/](../execution/README.md) 与 [core/sideband/](../sideband/README.md) 之下、[llm/](../../llm/README.md) 之上：

- **冻结与出向投影分离**：`FrozenRequest` 记录冻结时刻的逻辑消息、四段稳定排序的工具声明、上下文预算快照、可选 `compactionViewId`、`toolChoice`、`responseFormat`、v5 `scheduling` 投影、统一有序的第 7 层 `layer7Notices`（固定序 `[task_board_notice, tool_changes_notice]`）、`announcedToolPool`（仅 `turn`）与 `toolFingerprints`（仅 `turn`）；`providerRequest` 与 `computeContextBudget` 共用单一 `projectLayer7NoticeMessages` 投影（合并 v5 `<tasks>` 差量通知、迟到结果块与成对合成 Layer 7 通知，保持第 1–5 层 `system` 缓存逐字节不变，并对工具 Schema 执行零拷贝透传）。
- **无业务 IAM 过滤与两阶段技能刷新**：保留面向 `Profile.knowledge` 的技能目录披露与单向错误诊断脱敏闸门（`publicDiagnostics`）；`skillCatalog.ts` 同时提供严格磁盘校验与 `.skills-<ref>.tmp` 两阶段 `fsync` 暂存 / 原子 `rename` 提交以支持热刷新打开会话的技能快照。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [request.ts](request.ts) | 定义 `FrozenRequest`（含 `layer7Notices`、`announcedToolPool`、`toolFingerprints`）、`ContextBudgetSnapshot`、`RequestPurpose`（`turn \| sideband \| compaction \| recall`）与 `RequestOwner`，实现 `resolveHeadroomTokens`、`projectLayer7NoticeMessages`、`computeContextBudget`、`providerRequest`、`effectiveMaxOutputTokens`、`buildAnnouncedToolPool`、`buildToolFingerprints`、`findLastCommittedTurnAnnouncedPool` 与 `buildToolChangesNotice`（XML 转义、`<= 2048` UTF-8 字节条目级截断与按需 `search_tools` 提示） |
| [attempt.ts](attempt.ts) | 定义 `AttemptRecord`、`PendingAttempt`、`AttemptAborted`，实现 `runAttempt`（集成取消信号、`turnDurationMs` 截止时间、Tier 2 `streamIdleTimeoutMs` 看门狗与 `onTransportConfirmed`）、记录构造器、`publicDiagnostics` 脱敏闸门与 `isAdoptableSchedulingReply` |
| [observation.ts](observation.ts) | 实现 `AttemptObservation`：实时累积流式 `delta` 预览草稿与五项 `usage` 折叠并驱动 `watch` 通知 |
| [scheduleProjection.ts](scheduleProjection.ts) | 实现 v5 异步调度投影（`<tasks view="active"\|"settled"/>`、迟到结果 `tool_scheduling_results` 64 KiB 裁剪、历史锚点重放与重复通知抑制） |
| [schedulingPrompt.ts](schedulingPrompt.ts) | 从 [prompts/scheduling/base.md](../prompts/scheduling/base.md) 读取并缓存单一自动重叠调度静态前缀（按 `{{limit}}` 渲染并发上限） |
| [selection.ts](selection.ts) | 实现模型目录查找、`ModelBinding` 绑定换算（含 `modelBindingHash` 一致性核对）、三层工具状态求值 `resolveConversationToolStates`（6 态分类、`effectiveDelivery`、纯 Journal 物理 `commitSeq` 序 `deriveAdmittedDeferredTools`）、四段稳定出站排序的 `assembleConversationCapabilities`（同源挂载内置工具集（含 `discovery: 'always'` 与有活跃后台任务时保持 `background_task`）及 Layer 4a/4b 能力提示词）与 `listSessionToolsFromCapabilities` |
| [skillCatalog.ts](skillCatalog.ts) | 实现技能目录元数据检索与摘要披露（供 `search_skills` / `load_skill` 使用），以及 `scanSkillSnapshotStrict`、Phase 1 `stageSkillSnapshotFile`（`.skills-<ref>.tmp` + `fsync`）、Phase 2 `commitStagedSkillSnapshot` 与 `cleanupStagedSkillFiles` 两阶段原子热刷新 |
