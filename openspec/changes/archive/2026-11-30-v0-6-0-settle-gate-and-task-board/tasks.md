# Tasks: v0.6.0 通用结算裁决器、可选任务黑板、动态子对话隔离钩子、协议可组合性与原生跨会话分叉

## 1. 共同规格与设计文档
- [x] 1.1 编写 `v0-6-0-settle-gate-and-task-board` 提案、技术设计与五份根规格增量（`conversation-runtime`、`async-execution-engine`、`tool-conversations`、`conversation-delegation`、`session-service`），通过 `openspec validate --all --strict --no-interactive`

## 2. TypeScript 原生实现、测试与独立审查（`typescript/`）
- [x] 2.1 实现 `CompletionPolicy` 全模式 `onBeforeSettle`、`settlePresets`、`maxSettleBounces` 与 `Directive` `settlePolicy` 槽，补齐 `TurnValidationContext.conversationMetadata`
- [x] 2.2 实现可选 `Profile.taskBoard`（默认 `visibility: 'tree'`）、`initialTasks`、第 1 车道 `ImmediateControl` 内置工具 `task_board`（`update | read`）、第 7 层步数过期轻推与跨压缩恢复、`CompletionGate` 防悬空守卫，以及 `conversation_observe`、`WatchStream(task_board)`、`activity()` 与 `taskBoard()` 状态面
- [x] 2.3 实现 `AgentServerOptions.resolveSpawnMetadata` 钩子与存储层原生 `AgentServer.forkSession`
- [x] 2.4 新增 `typescript/test/v0-6-0-settle-gate-task-board-and-fork.test.ts` 对抗测试，更新受影响模块 `README.md` 与 `typescript/openspec/specs/native-runtime/spec.md`，通过 `npm run check`、`npm test`、`npm run test:package` 并完成独立架构师审查

## 3. Python 原生实现、测试与独立审查（`python/`）
- [x] 3.1 公开导出 `DefaultProtocol`，补齐 `ApprovalEvaluationContext`、`TurnValidationContext` 与 `TurnSettleContext` 的 `conversation_metadata` 透传，实现 `resolve_spawn_metadata` 与 `AgentServer.fork_session`
- [x] 3.2 实现全模式 `on_before_settle`、`settle_presets`、`max_settle_bounces`、`Directive` `settlePolicy` 槽以及完整 `TaskBoard`（`task_board` 工具、第 7 层增量投影、跨对话只读与 13 事件 `WatchStream`/`activity`/`task_board` 状态面）
- [x] 3.3 新增 `python/tests/test_v0_6_0_settle_gate_task_board_and_fork.py` 对抗测试，更新受影响模块 `README.md` 与 `python/openspec/specs/native-runtime/spec.md`，通过 `pytest`、`python/scripts/check-package.py` 并完成独立架构师审查

## 4. Rust 原生实现、测试与独立审查（`rust/`）
- [x] 4.1 公开导出 `DefaultProtocol`，补齐 `ApprovalEvaluationContext`、`TurnValidationContext` 与 `TurnSettleContext` 的 `conversation_metadata` 透传，实现 `resolve_spawn_metadata` 与 `AgentServer::fork_session`
- [x] 4.2 实现全模式 `on_before_settle`、`settle_presets`、`max_settle_bounces`、`Directive` `settlePolicy` 槽以及完整 `TaskBoard`（`task_board` 工具、第 7 层增量投影、跨对话只读与 13 事件 `WatchStream`/`activity`/`task_board` 状态面）
- [x] 4.3 新增 `rust/tests/v0_6_0_settle_gate_task_board_and_fork.rs` 对抗测试，更新受影响模块 `README.md` 与 `rust/openspec/specs/native-runtime/spec.md`，通过 `cargo test --all-features`、`rust/scripts/check-package.py`，清理 `rust/target` 并完成独立架构师审查

## 5. 示例升级、归档与 `0.6.0` 发布基线验收
- [x] 5.1 升级三语言包清单与锁文件至 `0.6.0`，升级 `examples/macro-observatory` 消费 `solaris-agent-0.6.0.tgz` 并验证任务黑板动态状态面
- [x] 5.2 归档 `v0-6-0-settle-gate-and-task-board` 并更新共同 Schema 版本与根 `README.md`、`CHANGELOG.md`、`docs/design/`，通过四目录 `openspec validate --all --strict --no-interactive` 与 `scripts/check-release.py --tag v0.6.0`
