# TypeScript Layer 1 实施设计：模块重构映射与单事件循环提交边界

本文件规定 [2026-11-28-layer-1-conversation-core](../../../../openspec/changes/2026-11-28-layer-1-conversation-core/design.md) 在 `typescript/src/` 中的模块落点、同步/异步边界与存储索引适配，不重复复述根契约已定义的公开行为。

## 1. 模块增删改精确映射表

| 职责域 | 新增 / 重构落地模块 (`typescript/src/`) | 退役清理模块 (`typescript/src/`) |
|---|---|---|
| 声明层 (`definitions/`) | 新增 `definitions/profile.ts`；精简 `definitions/{configuration,delegation,tool,mcpTool,provider}.ts`（补充 `ToolDefinition.usagePrompt`） | 删除 `definitions/{channel,generationChannel,interactiveChannel,workflowChannel,loopChannel}.ts` |
| 存储与记录 (`storage/`, `records/`) | 复用 `storage/{lock,journal,journalIndex,newresponse}.ts`；新增 `records/conversation.ts`；升级 `records/{timeline,binding,attempt,closure}.ts` 键前缀为 `conv:<cid>:*` | 删除 `records/{loop,checkpoint,readSources}.ts` |
| 会话与注册表 (`server/`, `session/`) | 新增 `session/registry.ts`；重构 `server/{agentServer,implementation}.ts` 与 `session/{session,public,history,timeline,timelineCommit,activity,usage,facts,toolValue,inputs,inputList,status,idle,watch}.ts` | 删除 `session/{generation,interactive,workflow,loop,continuation,factRead}.ts` |
| 模型组装与提示词 (`core/model/`, `core/prompts/`) | 重构 `core/model/{selection,request,attempt,skillCatalog,skillText}.ts`；新增 `core/prompts/runtime/submit-output.md`、`core/prompts/runtime/delegation.md` | 移除 `skillText.ts` 与 `request.ts` 中的 `sources` 血缘收集 |
| 工具与执行边界 (`core/tool/`, `core/execution/`) | 新增 `core/tool/submitTurnOutput.ts`、`core/execution/quotas.ts`、`core/execution/turnDriver.ts`（Layer 1 同步有界组版）；升级 `core/conversation/{conversation,turn,delegation/*}.ts` | 删除 `core/tool/end.ts`、`core/execution/{treeQuota.ts,workflow/*,loop/*,interactive/submitter.ts}` |
| 同步表面投影 (`core/surface/`) | 精简 `core/surface/{views,activity,facts,usage,inputs,context,response,toolEvents}.ts` 为无鉴权纯内存快照投影 | 删除 `core/surface/{factScope,usageScope}.ts` 中的主体授权裁剪分支 |

## 2. Node.js 单事件循环与 `Journal` 提交关键约束

1. **`reparent` 与 `setForeground` 的零异步间隙预检**：
   - `ConversationRegistry.reparent(cid, newParentId)` 的四项拓扑不变量校验（非 `'closed'`、DFS 无环、子树相对最大高度 + `newParent.depth <= maxDepth` 且不突破出生 `remainingDepth`、`newParent` 活跃子对话计数 `< maxActiveChildren`）必须在调用 `journal.append(batch)` 之前的**同一个同步宏任务帧内**基于最新内存快照完成；中间严禁插入任何 `await` 宿主回调，防止并发交错破坏有根树不变量；`journal.append` `fsync` 成功后立即同步 `adopt` 更新内存父子邻接表。
2. **`journalIndex.ts` 派生读索引平滑适配**：
   - `storage/journalIndex.ts` 的 `manifest` 会话身份绑定从 `(channel, sessionId, initDigest)` 收敛为 `(sessionId, schemaVersion, initDigest)`；`stateDigest` 折叠函数直接覆盖新的 `conversation:<cid>` 与 `conv:<cid>:*` 记录族，保持“失配即回退全量 dense 重放”的崩溃安全承诺不变。
3. **宿主 `CompletionPolicy.validate` 回调异常隔离**：
   - `validate(candidate, ctx)` 允许同步返回或返回 `Promise<ValidationVerdict>`；执行期受 `toolExecutionTimeoutMs` 的 `AbortSignal` 保护。若宿主抛出未捕获异常而非返回结构化拒绝，边界捕获后封装为 `ServiceError('validation-callback-failed')` 或受控工具错误回执，绝不破坏 `SessionJournal` 单写队列。
4. **提示词打包自检（`scripts/check-package.mjs`）**：
   - 所有 Layer 4a 内置提示词 Markdown 文件随 `dist/` 发布并在模块加载期缓存，禁止运行时拼装相对于源码仓的文件路径；`scripts/check-package.mjs` 在源码外临时目录安装 tarball 后验证全部 `Profile` 模式冷启动零缺失文件。
