# Tasks: v0.5.0 多协议、多模态图片、统一 WatchStream、宿主 Inbox 事件投递与运行时加固

## 1. 共同规格与设计文档
- [x] 1.1 创建并更新 `v0-5-0-multimodal-protocols-and-watch` 提案、技术设计与七份根规格增量（`model-catalog`、`session-service`、`tool-conversations`、`async-execution-engine`、`context-compaction`、`conversation-runtime`、`conversation-delegation`）并通过 `openspec validate`
- [x] 1.2 同步更新 `docs/design/runtime/04-storage.md`、`07-models.md`、`12-agent-communication.md`、`15-context.md`、`18-async-tool-scheduling.md` 及三语言 `openspec/specs/native-runtime/spec.md`

## 2. Rust 原生实现与测试（`rust/`）
- [x] 2.1 扩展 `definitions/provider.rs`（`openai-responses`、`anthropic-messages`、`inputModalities`、`thinkingBudgets`）并在 `llm/` 实现无状态 OpenAI Responses、Anthropic Messages（含四断点 `cache_control`、来源 `(provider, model)` 绑定的推理签名回传/跨模型剥离、无签名步 `thinking` 自动降级与总量 `Usage` 归一化）及统一协议分发
- [x] 2.2 实现受检多模态 `image` 块校验、`> 8 KiB` `<session>.artifacts/<sha256>.bin` 原子落盘、`Directive` 图文消息、`ToolOptions.to_model_parts`、视觉 Token 预算估算、当次 `400 modality-not-supported` 预检与历史纯文本模型占位降级
- [x] 2.3 重构 `session/watch.rs` 为有界每订阅者队列（`Option<Result<Value>>` + `503 slow-observer(lastCommitSeq)`），补齐全套 `snapshot`/`delta`/`turn_*`/`conversation_state`/`tool`/`tool_progress`/`interaction`/`compaction_*` 事件及全领域工具 `ToolContext.report_progress`
- [x] 2.4 实现宿主只读 `Conversation.metadata`（`CreateConversationOptions` / `CreateSessionOptions` / `ToolContext.conversation_metadata`，`conversation_spawn` 阻断模型伪造并继承父宿主 `metadata`）、宿主 `post_event`（`artifactRefs` 校验、`coalesceKey` 合并、三态 `wake`、`Paused` 与 `ask_user` 保护、`409 target-closed`）、实时 `context()` / `context_budget()`、单调 `Directive` `allowAskUser` 槽、`compact(Option<CompactOptions>)`（含紧凑 `maxOutputTokens <= 4096` 与 `scope: "replaced_history_only"`）以及 `VolumeLock` `CLOEXEC` + `close()` 排空
- [x] 2.5 新增 `rust/tests/v0_5_0_protocols_multimodal_and_watch.rs` 集成与对抗测试，通过 `cargo test`、`cargo test --all-features` 与 `rust/scripts/check-package.py`

## 3. TypeScript 原生实现与测试（`typescript/`）
- [x] 3.1 扩展 `definitions/provider.ts` 与 `llm/`（`openai-responses`、`anthropic-messages`、来源模型绑定的推理签名回传/剥离、多模态 `image` 块、`> 8 KiB` 附件落盘、工具 `toModelParts`、视觉预算估算与跨模型历史降级）
- [x] 3.2 对齐 `session/watch.ts` 全事件族（实时 `delta`、`turn_*`/`conversation_state`/`tool_progress`/`compaction_*`、全工具 `reportProgress` 与 `503 slow-observer` `lastCommitSeq` 详情）
- [x] 3.3 实现 `Conversation.metadata` + `ToolContext.conversationMetadata`、宿主 `postEvent`（`coalesceKey`、三态 `wake`、`Paused`/`ask_user` 保护、`409 target-closed`）、`compact({ focus?, prompt?, model? })`（含紧凑 `maxOutputTokens <= 4096` 与 `scope: "replaced_history_only"`）及 `VolumeLock` `CLOEXEC` + `close()` 排空（移除同步时代的 `backgroundTool`/`handoffToBackground`）
- [x] 3.4 新增 `typescript/test/v0-5-0-protocols-multimodal-and-watch.test.ts`，通过 `npm test`、`npm run check` 与 `npm run test:package`

## 4. Python 原生实现与测试（`python/`）
- [x] 4.1 扩展 `definitions/provider.py` 与 `llm/`（`openai-responses`、`anthropic-messages`、来源模型绑定的推理签名回传/剥离、多模态 `image` 块、`> 8 KiB` 附件落盘、工具 `to_model_parts`、视觉预算估算与跨模型历史降级）
- [x] 4.2 对齐 `session/watch.py` 有界观察流（`503 slow-observer(lastCommitSeq)`）与全套实时事件及全工具 `report_progress`
- [x] 4.3 实现 `Conversation.metadata` + `ToolContext.conversation_metadata`、宿主 `post_event`（`coalesceKey`、三态 `wake`、`Paused`/`ask_user` 保护、`409 target-closed`）、实时 `context()` / `context_budget()`、`Directive` `allowAskUser` 槽、`compact(focus=..., model=...)`（含紧凑 `maxOutputTokens <= 4096` 与 `scope: "replaced_history_only"`）及 `VolumeLock` `CLOEXEC` + `close()` 排空（移除 `background_tool`/`handoff_to_background`）
- [x] 4.4 新增 `python/tests/test_v0_5_0_protocols_multimodal_and_watch.py`，通过 `pytest` 与 `python/scripts/check-package.py`

## 5. 文档分层同步、归档与 `0.5.0` 版本校验
- [x] 5.1 同步更新受影响源码目录 `README.md`、三语言包 `README.md`、根 `README.md`、`CHANGELOG.md` 及三语言清单与锁文件至 `0.5.0`
- [x] 5.2 归档根变更并更新共同 Schema 版本，执行四目录 `openspec validate --all --strict --no-interactive`、`scripts/check-release.py` 并清理 `rust/target`
