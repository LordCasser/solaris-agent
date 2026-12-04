## 1. OpenSpec 设计与独立架构评审（暂停点：待用户确认后进入编码）
- [x] 1.1 起草 `proposal.md`、`design.md`、5 份根规格增量（`model-catalog@0.9.0`、`sideband-and-collaboration@0.3.0`、`conversation-delegation@0.9.0`、`conversation-runtime@0.9.0`、`tool-conversations@0.13.0`）与 `tasks.md`
- [x] 1.2 通过 `openspec validate --strict` 校验与独立 `software-architect` 规格评审（0 P0 / 0 P1 / 0 P2）
- [x] 1.3 获得用户对 `v0.17.0` 根 OpenSpec 的最终确认

## 2. Rust 修补、去重与验收（`0.17.0`）
- [x] 2.1 修复 `09a0af6c`：`rust/Cargo.toml` 将 `rustls-no-provider` 独立为 opt-in feature，验证 `cargo test --no-default-features` 零 panic，同步 `rust/Cargo.lock`、`rust/README.md`、`rust/src/llm/README.md`、`rust/src/llm/proxy.rs` 与 `rust/openspec/specs/native-runtime/spec.md`
- [x] 2.2 修复 `ed42d6fc` 并去重：抽离共享 `rust/src/llm/projection.rs`，修补 `synthetic_calls.remove` + 真实调用清除（P1-1）、Responses `content` 分支孤立推理守卫（P1-2）与相邻 `user` 合并（同步更新 `openai_responses.rs:1914-1955`）、Chat `pushChatAssistant` 连续 `assistant` 合并（P1-3）、统一 `live_image_part` 与空 `text` 块回退（P2）
- [x] 2.3 修复 `b1306cf6` + `86bff9e9` 全部 5 P0 / 8 P1 / 6 P2：持久化 `session:meta.rootConversationId = "main"` + 兼容旧盘面 `?? "main"` + 拒收 `ephemeral` 根会话；引用计数 `closing_conversations` 关闭屏障（覆盖 `rewind`/`rebind`/`setForeground`/`whenIdle`/`reparent` 双端/`postEvent` `409 target-closed`/`SidebandCommit.recordSyntheticExchange` 跳过）与 `start_turn` 防复活；早退前全子树 `all_subtree_ids` 驱动/压缩静默；结算 `pending` `turn|compaction|recall` `attempt:*`、排队 `inbox:*` 并清空 `stagedBackfills`；`schedule_post_turn_drain` 取消守卫；`"invalid-arguments"` 统一与不 trim；游离 approval monitor 与全写路径 `closed` 守卫（`complete_turn`/`fail_turn` 同检 `turn.status == "running"`）+ 取消安全清理；`ephemeral` 自动关闭同步取消排队 `pending-directive` 与 `inbox:*`、清空 `stagedBackfills`、清理 detached 后台任务与重置前台 + `background.rs:217` handle 竞态；`ensure_compatible()`；纯结构化 `details` + 能力感知 `message` 优先截断（`code <= 256` 序列化字节）；`409 cannot-close-root`；`conversation_cancel` 齐平；`delegation != None && (can_spawn || has_any_descendants)` 单调粘性挂载 + 3 档精确同源 Layer 4a 提示词
- [x] 2.4 升级 `rust/Cargo.toml` 至 `0.17.0`，整合测试至 `v0_17_0_*`、更新 `rust/scripts/check-package.py`（纳入 `src/llm/projection.rs` 与 `tests/v0_17_0_*` 并校验 `conversations().close()`/`409 cannot-close-root`）与全部受影响 README，`cargo test`（含 `--no-default-features` 与 `--all-features`）全绿

## 3. TypeScript 实现与验收（`0.17.0`）
- [x] 3.1 升级 `typescript/package.json` & `package-lock.json` 至 `0.17.0`
- [x] 3.2 新增共享 `src/llm/projection.ts`（并补齐 `types.ts` `role: 'tool'` 可选 `name?: string`），在三内置协议落地合成工具对/Layer 7 线层投影、`pushChatAssistant`、Anthropic `lastPureUserIdx`、Responses 双分支孤立推理守卫与相邻 `user` 合并，以及对齐 `hasLiveImagePart` 的 `estimateInputTokens`
- [x] 3.3 新增 `conversation_close`（`RESERVED_TOOL_NAMES`/`COLLABORATION_TOOL_NAMES`、不 `.trim()` 参数校验 `400 invalid-arguments`、修复 `selection.ts` `hasTreePeers`/叶节点 `conversation_cancel` 泄露并落地 `delegation != None && (canSpawn || hasAnyDescendants)` 单调粘性挂载与 3 档 Layer 4a 提示词）、新增 `session.conversations.close(id)` / `handle.close()`（返回 `ConversationRecord`）收敛式子树关闭（引用计数屏障含 `SidebandCommit.recordSyntheticExchange` 跳过、清空 `stagedBackfills`、按伴生 `request:<ref>` 结清孤儿 `pending` `attempt:*` 与 `compaction`/`recall` `sideband:*`、`409 cannot-close-root`、拒收 `ephemeral` 根会话）、修复 `conversation_cancel`/级联 `cancel()` 永不关闭 `persistent` 目标与 `cancel({ closeConversation: true })` 根保护、`ephemeral` 自动关闭同步清排队 `pending-directive` 与 `inbox:*` / 清空 `stagedBackfills` / detached 后台任务 / 前台回退、`acceptsSend`/`closedAt` 及纯结构化 `target-closed` 有界回执
- [x] 3.4 同步更新既有测试（`synthetic-reasoning-wire.test.ts`、`v0-5-0-protocols-multimodal-and-watch.test.ts`、`v0-11-1-openai-responses-reasoning-and-synthetic.test.ts`、`collaboration-ask-send-observe.test.ts`）、新增 `v0-17-0` 全套对抗测试、更新 README 与 `scripts/check-package.mjs`，`npm run check && npm test && npm run test:package` 全绿

## 4. Python 实现与验收（`0.17.0`）
- [x] 4.1 升级 `python/pyproject.toml`、`__init__.py`、`uv.lock` 至 `0.17.0`
- [x] 4.2 新增共享 `llm/projection.py`，在三内置协议落地合成工具对/Layer 7 线层投影（`anthropic_messages.py` 无条件剥离 Layer 7 并同步 `emitted_asst_signed`/`sideband_closed_anchor` 垫片偏移）、`pushChatAssistant`、Anthropic `last_pure_user_idx`、Responses 双分支孤立推理守卫与对齐 `has_live_image_part` 的 `estimate_input_tokens`
- [x] 4.3 新增 `conversation_close`（`RESERVED_TOOL_NAMES`、`COLLABORATION_TOOL_NAMES`、`util/codes.py` `"cannot-close-root": 409`、`delegation is not None and (can_spawn or has_any_descendants)` 单调粘性挂载与 3 档 Layer 4a 提示词）、持久化 `session:meta.rootConversationId = "main"` + 兼容旧盘面 + 拒收 `ephemeral` 根会话、升级 `registry.close` / `handle.close` 为收敛式子树关闭（引用计数屏障含 `SidebandCommit.recordSyntheticExchange` 跳过、全子树静默、孤儿 `pending` `attempt:*` 与排队 `inbox:*` 结算、清空 `stagedBackfills`、`409 cannot-close-root`）、`conversation_cancel` 原子后代与穿透已关闭节点、`ephemeral` 自动关闭同步清排队 `pending-directive` 与 `inbox:*` / 清空 `stagedBackfills` / detached 后台任务 / 前台回退、`acceptsSend`/`closedAt` 及纯结构化 `target-closed` 有界回执
- [x] 4.4 同步更新既有测试（`test_provider_wire_and_lock.py`、`test_v0_5_0_protocols_multimodal_and_watch.py` 等）、新增 `test_v0_17_0` 全套对抗测试、更新 README 与 `scripts/check-package.py`，`pytest -q tests` + `check-package.py` + `uv lock --check` 全绿

## 5. 独立审查、归档与发布门禁
- [x] 5.1 三语言独立 `software-architect` 代码审查均达 0 P0 / 0 P1 / 0 P2
- [x] 5.2 归档 `v0-17-0` change，同步根 `openspec/specs/`、`README.md`、`CHANGELOG.md`、`docs/implementation-matrix.md`、`docs/release.md`
- [x] 5.3 执行 `scripts/check-release.py`、四目录 `openspec validate --all --strict` 与三语言全量测试/源码外打包消费门禁并清理 `rust/target/`
