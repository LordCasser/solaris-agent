# Tasks: TypeScript Layer 1 — 统一 Conversation 核心底座、声明式 Profile 与跨对话结构守卫

## 1. 声明层、包导出与旧通道/IAM 代码剥离
- [x] 1.1 新增 `src/definitions/profile.ts`，在 `src/definitions/tool.ts` 增加 `usagePrompt?: string`，移除 `src/definitions/{channel,generationChannel,interactiveChannel,workflowChannel,loopChannel}.ts` 及全部 `Principal` / `Authorizer` / `Submitter` 类型，更新 `src/index.ts`。
- [x] 1.2 移除 `src/records/{loop,checkpoint,readSources}.ts`、`src/session/{generation,interactive,workflow,loop,continuation,factRead}.ts`、`src/core/execution/{workflow/*,loop/*,interactive/submitter.ts}` 及 `src/core/surface/` 中的三态鉴权过滤逻辑。

## 2. 正交记录格式与 `ConversationRegistry`
- [x] 2.1 新增 `src/records/conversation.ts` 并升级 `src/records/{timeline,binding,attempt,closure}.ts` 采用 `session:meta`、`conversation:<cid>`、`conv:<cid>:msg:<seq>` 与 `conv:<cid>:branch:<branchId>` 键空间；同步更新 `src/storage/journalIndex.ts` manifest 身份与折叠摘要。
- [x] 2.2 实现 `src/session/registry.ts`：根与子对话注册、`retention: 'persistent' | 'ephemeral'` 状态流转、`foregroundConversationId` / `setForeground`、瞬时 `maxActiveChildren` 槽位回收、`birthTools` 出生交集冻结、严格后代 `conversation_cancel`（`not-descendant`）与零异步间隙同步预检的 `reparent`。

## 3. `submitTurnOutput`、双层提示词装配与三维配额
- [x] 3.1 新增 `src/core/tool/submitTurnOutput.ts`（删除 `src/core/tool/end.ts`），实现 `'open' | 'strict' | 'collaborative'` 完成门控及 `validate(candidate, ctx)` 原地 `isError: true` `role: 'tool'` 纠偏回执。
- [x] 3.2 重构 `src/core/model/request.ts` 与 `src/core/prompts/`：实现 Layer 4a 内置能力提示词同源装配与 Layer 4b `activeBinding.tools` 确定性序 `usagePrompt` 注入；更新 `scripts/check-package.mjs`。
- [x] 3.3 新增 `src/core/execution/quotas.ts`（删除 `src/core/execution/treeQuota.ts`）：实现回到 `'idle'` 自动清零的单轮软预算、`AbortController` 驱动的流静默与单工具超时看门狗、以及 `maxSessionTokens` 触发 `Paused(quota_paused)` 与 `updateLimits` 恢复。

## 4. 测试迁移与严格验收门禁
- [x] 4.1 新增并迁移核心测试套件：`test/conversation-registry.test.ts`（含 `setForeground`、`reparent` 四不变量、`maxActiveChildren` 周转、`not-descendant`）、`test/profile-completion-policy.test.ts`、`test/tool-usage-prompts.test.ts`、`test/three-tier-quotas.test.ts`。
- [x] 4.2 执行真实子进程 `SIGKILL` 崩溃窗口验证（`createSession`、`conversation_spawn`、`reparent`、`submit_turn_output` 落盘前后强制退出并 `openSession` + `recover`）。
- [x] 4.3 运行 `npm run build`、`npm test` 全绿及 `node scripts/check-package.mjs` 源码外 tarball 安装消费验收通过，并同步各子目录 `README.md`。
