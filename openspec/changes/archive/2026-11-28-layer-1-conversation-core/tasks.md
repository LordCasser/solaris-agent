# Tasks: Layer 1 — 统一 Conversation 核心底座、声明式 Profile 与跨对话结构守卫

## 1. 共同契约与存储正交化
- [x] 1.1 定义声明式 `Profile`、`CompletionPolicy`（`open | strict | collaborative`）、`RetentionPolicy`（`persistent | ephemeral`）与三维配额公共类型契约，移除 `generation`、`workflow`、`interactive`、`loop` 四通道专属声明接口（TS: `typescript/src/definitions/`，Python: `python/src/solaris_agent/definitions/`，Rust: `rust/src/definitions/`）。
- [x] 1.2 移除全链路 `Principal`、`submitter`、三态 `authorize` 回调、`auth_blocked` 状态与 `sources` 血缘撤权复核逻辑，收敛公开查询与历史读取签名（三语言同步完成，0 遗留引用）。
- [x] 1.3 将 `SessionJournal` 记录模型统一迁移至正交键空间（`session:meta`、`conversation:<cid>`、`conv:<cid>:msg:<seq>`、`conv:<cid>:branch:<id>`），保持单文件原子提交、尾修与派生读索引兼容（TS: `typescript/src/storage/`，Python: `python/src/solaris_agent/storage/`，Rust: `rust/src/storage/`）。

## 2. `ConversationRegistry` 与结构守卫实现
- [x] 2.1 实现会话级 `ConversationRegistry`：根对话初始化、子对话创建（`conversation_spawn`）、四态生命周期（`idle | active | paused | closed`）与 `retention` 驻留语义。
- [x] 2.2 实现 `foregroundConversationId` 读取与 `setForeground(conversationId)` 原子切换（拒绝已 `closed` 或不存在的目标）。
- [x] 2.3 实现 `reparent(conversationId, newParentId)` 及其四项原子预检不变量（非关闭、无环、子树深度双重边界、活跃子对话并发槽位）。
- [x] 2.4 实现跨 `Conversation` 结构守卫：瞬时 `maxActiveChildren` 计数与关闭释放、`maxDepth`/`remainingDepth` 单调递减、`birthTools` 出生交集冻结、严格后代范围 `conversation_cancel`（非后代拒绝为 `not-descendant`）。

## 3. `CompletionPolicy`、双层工具提示词与三维配额
- [x] 3.1 实现内置 `submit_turn_output` 工具与 `CompletionPolicy` 三模式完成门控；支持 `outputSchema` 校验与宿主 `validate(candidate, ctx)` 回调，拒绝时原地写入 `isError: true` 的 `role: 'tool'` 回执而不回删历史。
- [x] 3.2 实现上下文组装 Layer 4a（内置运行时工具提示词与能力开关同源挂载）与 Layer 4b（业务工具 `usagePrompt` 按 `activeBinding.tools` 确定性序注入）。
- [x] 3.3 实现三维解耦配额看护：单轮软预算在每次回到 `Idle` 时归零、单步流静默与工具执行超时看门狗、以及可选 `maxSessionTokens` 触发 `Paused(quota_paused)` 与 `updateLimits` + `resume` 恢复闭环。

## 4. 跨语言分阶段验证与归档门禁
- [x] 4.1 TypeScript 原生 SDK 完成 Layer 1 全部模块重构、单元测试（313/313 通过）、真实子进程 `SIGKILL` 崩溃恢复验证、源码外 tarball 消费门禁与独立 Carbon 复审 **`PASS / GO`**（详见 `typescript/openspec/changes/2026-11-28-ts-layer-1-conversation-core/`）。
- [x] 4.2 Python 原生 SDK 对齐 Layer 1 共同契约，通过全量套件（157 passed / 380 subtests，含 [test_layer_1_conversation_core.py](../../../python/tests/test_layer_1_conversation_core.py) 与 [test_crash_recovery_sigkill.py](../../../python/tests/test_crash_recovery_sigkill.py)）、源码外 wheel 消费门禁（`python/scripts/check-package.py`）与 3 轮独立 Carbon 审查 **`PASS / GO`**。
- [x] 4.3 Rust 原生 SDK 对齐 Layer 1 共同契约，通过默认全量（213 passed）与 `--features mcp`（215 passed，含 [layer_1_conversation_core.rs](../../../rust/tests/layer_1_conversation_core.rs)、[adversarial_regressions.rs](../../../rust/tests/adversarial_regressions.rs)、[crash_recovery_sigkill.rs](../../../rust/tests/crash_recovery_sigkill.rs)）、源码外 `.crate` 消费门禁（`rust/scripts/check-package.py`）与 4 轮独立 Carbon 审查 **`PASS / GO`**。
- [x] 4.4 执行根规范合并归档与根 `README.md` 版本映射表正式发布同步（已合入 `openspec/specs/`、`0.4.0` 映射表与 `openspec/changes/archive/`）。
