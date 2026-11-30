# native-runtime Specification

## Purpose

规定 Solaris Rust SDK 的原生实现约束：crate 公开导出面、Tokio 异步运行时与 `std::sync::Mutex<SessionState>` 短锁提交模型（严格保持 `Session.state -> Session.drivers -> Driver.state` 全局锁序）、统一 `Error` 类型、可选 `mcp` 特性边界、跨平台存储引擎以及 Layers 1–5 各能力在 `rust/src/` 内的模块落点。共同功能、公开语义、幂等、停止、冻结请求、旁路采样、选择性压缩、HITL 交互与崩溃恢复语义由根 OpenSpec 规定；本规格仅说明 Rust 如何兑现它们，链接[根共享规格](../../../../openspec/specs/)，不复制共同行为条款。

本规格按语言分层引用：[multilanguage-sdk](../../../../openspec/specs/multilanguage-sdk/spec.md)、[conversation-runtime](../../../../openspec/specs/conversation-runtime/spec.md)、[async-execution-engine](../../../../openspec/specs/async-execution-engine/spec.md)、[sideband-and-collaboration](../../../../openspec/specs/sideband-and-collaboration/spec.md)、[context-compaction](../../../../openspec/specs/context-compaction/spec.md)、[human-interaction](../../../../openspec/specs/human-interaction/spec.md)、[session-service](../../../../openspec/specs/session-service/spec.md)、[session-configuration](../../../../openspec/specs/session-configuration/spec.md)、[tool-conversations](../../../../openspec/specs/tool-conversations/spec.md)、[timeline-branches](../../../../openspec/specs/timeline-branches/spec.md)、[model-catalog](../../../../openspec/specs/model-catalog/spec.md)、[usage-statistics](../../../../openspec/specs/usage-statistics/spec.md) 与 [conversation-delegation](../../../../openspec/specs/conversation-delegation/spec.md)。

实现位于 `rust/src/`（单 crate `solaris-agent`，edition 2024，`rust-version = "1.89"`），仅交付进程内 SDK；参考 HTTP 入口位于 `rust/examples/http_server.rs`（依赖仅在 `dev-dependencies`）。

## Requirements

### Requirement: Crate 公开导出面与特性边界
Rust SHALL 通过 `src/lib.rs` 仅公开声明定义（含 `ContentPart`、`ToolToModelPartsFn`、`ApprovalEvaluationContext`、`TurnValidationContext`、`TurnSettleContext`、`SettleCandidate`、`SettleDecision`、`SettlePolicyFn`、`SettleProbeOptions`、`SettleProbeResult`、`TaskBoardConfig`、`TaskBoardVisibility`、`CompactOptions`、`PostEventOptions`、`ResolveSpawnMetadataContext`、`ResolveSpawnMetadataFn`、`ForkSessionOptions`）、错误、服务句柄（`AgentServer`、`Session`、`ConversationHandle`、`InteractionChannel`、`WatchStream`）及协议（`Protocol` trait 与无状态 `DefaultProtocol`），将 `mod storage;` 保持 crate 私有而不向外部暴露 `Journal` 或 `VolumeLock`。可选 MCP 客户端实现（`src/core/tool/mcp.rs`）SHALL 仅在启用 `--features mcp` 时编译 `rmcp`，默认构建保持零 MCP 依赖。

#### Scenario: 源码目录外以默认特性消费解包 crate
- **WHEN** 外部 Rust 工程仅依赖解包后的 `solaris-agent` crate（未启用 `mcp` feature）
- **THEN** 可通过 crate 根公开入口装配服务并执行全流程，内部 `storage` 模块不可见

### Requirement: 跨平台存储卷锁与单文件原子日志
Rust SHALL 在私有 `src/storage/`（`lock.rs`、`journal.rs`、`response.rs`、`journal_index.rs`）实现持久化底层：
1. `VolumeLock` 使用 Rust 1.89+ 稳定的跨平台 `std::fs::File::try_lock` 并显式保证锁文件描述符 `FD_CLOEXEC`（不可继承）语义，在进程退出或 `SIGKILL` 后由操作系统内核自动回收，`AgentServer::close()` 完整排空调度器、后台任务与压缩器后释放锁；
2. `Journal` 维护单文件正交键 JSONL 与 `write_all + sync_all` 原子追加（上限 1 MiB），写入失败置 `faulted`；
3. `read_at` 与 `timestamps` 按 `#[cfg(unix)]` / `#[cfg(not(unix))]` 提供跨平台回退，`sync_directory`/`fsync_directory` 与只读已存在文件同步在非 Unix 平台安全跳过，且 `response.rs` 在 `fs::rename` 前显式 `drop(file)` 避免 Windows 共享冲突。

#### Scenario: 跨平台文件句柄生命周期与大响应原子替换
- **WHEN** 存储层持久化超过内联阈值的大模型响应或派生索引文件
- **THEN** 临时文件完成 `write_all` 与 `sync_all` 并显式关闭句柄后才执行同目录 `fs::rename`，非 Unix 目标省略目录 `fsync` 而不产生权限错误

### Requirement: 短锁提交临界区、锁序与无死锁关闭生命周期
Rust SHALL 在 `src/session/session.rs` 中通过 `Session::with_state` 串行化所有状态读写与 `Journal` 提交，并严守以下并发不变量：
1. `with_state` 在锁内禁止执行任何 `.await` 或可能重入 `Session.state` 的回调；`steer`/`interrupt` 采用两阶段提交（锁内 `stage_steer_locked`/`stage_interrupt_locked` 纯内存入队，锁外 `notify_boundary`/`fire_interrupt_signal` 触发中止与 `TurnScheduler::cancel_all_live`）；
2. `with_state` 在 `st.closed || resources_closed` 时立即返回 `503 session-closed`，仅内部关闭清理守卫（如 `SidebandCancelGuard::drop`）在异步收口窗口使用 `with_state_for_shutdown`；
3. `Session::close()` 立即唤醒所有挂起在 `when_idle` 的调用方；`reserve_for_deletion()` 仅置 `st.closed = true` 并关闭 `Journal` 而不提前置 `resources_closed`，确保 `delete_session()` 后续的 `close().await` 完整关闭 `interactions`、`watch_hub` 并从 `open_sessions` 移除条目。

#### Scenario: 排队工具存在时执行 cancel_running_tools 打断无死锁
- **WHEN** `maxConcurrentTools = 2` 且同批有 4 个慢工具（2 运行 + 2 排队）时宿主发起 `directive("interrupt", ..., { cancel_running_tools: true })`
- **THEN** 提交锁在触发 `cancel_all_live()` 前已释放，排队工具零执行并落盘 `not-executed`，会话不发生自死锁并顺利完成转向

### Requirement: 11 相位 Tokio 驱动、五车道调度与有界 MCP 生命周期
Rust SHALL 在 `src/core/execution/turn_driver.rs`、`src/core/execution/quotas.rs`、`src/core/tool/turn_scheduler.rs`、`src/core/tool/scheduling_turn.rs` 与 `src/core/tool/mcp.rs` 实现异步执行与外部工具生命周期：
1. 所有 `tokio::sync::Notify` 等待均在读取谓词前完成 `pin!` + `enable()`，所有 `watch::Receiver<bool>` 区分取消信号（sender 丢弃后挂起不误触发）与完成信号；
2. `ConversationTurnDriver` 实现 11 相位状态机、自适应合并窗口、迟到结果持久化、`CompletionGate` 与三维配额，`execute_directive()` 在对话已提交 `paused`/`idle` 但前驱任务尚在清理时等待 `wait_until_stopped()` 后重试，防止指令搁浅；
3. `--features mcp` 下 `StdioClient::call_tool` 使用 RAII `InflightGuard` 确保 future 被丢弃时必归零 `inflight`，`close()` 有界等待（250 ms）并通过 `watch` 通道立即解除阻塞中的 `call_tool_once`/`list_tools`。

#### Scenario: MCP 工具调用超时丢弃或阻塞时 close 仍按界限返回
- **WHEN** stdio MCP 子进程对 `tools/call` 永不响应，调用方超时丢弃 future 或在途期间直接关闭客户端
- **THEN** `InflightGuard` 立即归零在途计数，或 `close()` 在有界超时后取消会话并唤醒阻塞调用返回错误，不永久挂起

### Requirement: 非侵入 sideband、单飞压缩与持久化 HITL 通道
Rust SHALL 在 `src/core/sideband/`、`src/core/context/`、`src/core/execution/compaction.rs` 与 `src/session/interactions.rs` 落地 Layers 3–5：
1. `run_sideband()` 在单次 `with_state` 锁内捕获闭合快照与 `stagedBackfills`，复用 `lockedTools` 与 `toolChoice: "none"`，`on_complete` 经 `SidebandCommit` 受控 CAS 提交；
2. `ConversationCompactor` 为每次单飞运行分配单调 `run_id`，在 `tx.send` 前按 `run_id` 移除 `in_flight` 槽位，确保 `BlockingCompact` 二次补压必启动新轮而非复用已结束条目；
3. `InteractionChannel::cancel_one` 返回权威已落盘记录（无论新取消或已结算），确保 `ask_user` 在并发 `resolve()` 与 `steer` 竞态中绝不覆写已返回 `200 OK` 的人类回答，并通过真实 OS `SIGKILL` 测试验证冷重开与显式 `recover()`。

#### Scenario: ask_user 并发 resolve 与 steer 竞态保留权威人类回答
- **WHEN** 宿主对挂起中的 `ask_user` 并发发起 `resolve()` 与 `steer(message)` 且 `resolve()` 成功返回
- **THEN** `cancel_one()` 返回权威 `resolved` 记录，对话历史与下一轮模型请求保留该人类回答而非覆写为中断错误

### Requirement: 内置三协议适配器、内容寻址多模态附件与有界 WatchStream
Rust SHALL 在 `src/llm/`、`src/core/tool/image_artifact.rs`、`src/session/watch.rs` 与 `src/session/session.rs` 落地 `v0.5.0` 契约：
1. `src/llm/` 同时内置 `chat_completions.rs`、`openai_responses.rs` 与 `anthropic_messages.rs`，按来源 `<providerId>/<modelId>` 隔离回传不透明推理签名；
2. `image_artifact.rs` 校验 PNG/JPEG/WebP/GIF 魔数与 `20 MiB` 上限，并在提交锁外将 `> 8 KiB` 图像通过临时文件 `sync_all` + `rename` 原子持久化至 `<session>.artifacts/<sha256>.bin`；
3. `WatchStream::next(&mut self)` 返回 `Option<Result<Value>>`（支持 `into_stream()`），每订阅者维护有界队列（128 条 / 1 MiB）与已交付 `last_delivered_seq`，溢出时返回 `Some(Err(Error("slow-observer", 503)))`；`Session::post_event` 经持久化 `Inbox` 物化 `synthetic: true` 成对事件并保护 `Paused` 与挂起中的 `ask_user`。

#### Scenario: WatchStream 慢消费溢出返回带已交付序号的 slow-observer 错误
- **WHEN** Rust 调用方订阅 `WatchStream` 读取首帧 `snapshot` 后暂停拉取，直至待消费事件超出 128 条上限
- **THEN** `watch.next().await` 返回 `Some(Err(err))`（`err.code == "slow-observer"` 且 `details.lastCommitSeq` 等于首帧序号），再次拉取返回 `None`

### Requirement: 公开默认协议装饰器、四回调元数据透传、通用完成门结算策略、可选任务板与存储层会话分叉
Rust SHALL 在 `src/llm.rs`、`src/definitions/`、`src/records/task_board.rs`、`src/core/tool/task_board.rs`、`src/core/execution/turn_driver.rs`、`src/session/session.rs` 与 `src/server/agent_server.rs` 落地 `v0.6.0` 契约：
1. `DefaultProtocol`（`#[derive(Debug, Default, Clone, Copy)]`）实现 `Protocol`，支持消费者通过自定义 `Protocol` 装饰器包装内置 `chat-completions`/`openai-responses`/`anthropic-messages` 流式路由；`ToolContext`、`ApprovalEvaluationContext`、`TurnValidationContext` 与 `TurnSettleContext` 全部携带只读克隆的 `conversation_metadata: Option<Value>`；`Session::spawn_child` 采用两阶段短锁预留（锁内预留 `pending_spawn_ids` 与 `pending_spawn_counts_by_parent`、锁外 `.await` 调用 `resolve_spawn_metadata` 并由 RAII `SpawnReservationGuard` 兜底释放、二次短锁重验父对话活跃轮次未取消）；
2. `ConversationTurnDriver::execute_completion_gate` 先排空异步调度工具与直属活跃子对话/在途 `pending_spawn_counts_by_parent`（Step ②），再对全部三种完成模式统一执行宿主结算策略（`settle_presets` / `on_before_settle`），通过 `SettleCancelGuard` 在 `turnDurationMs` 超时或打断瞬间取消在途 `ctx.probe()`，支持 `Continue`（`completion_settle_feedback` 合成对打回，保持 `active`）、`Pause`（`Paused(host_pause)` + `pauseNote`）与 `Settle`（`normalized_output` 修改文本时省略 `TurnRecord.responseRef` 保障冷开完整性；`Session::close()` 仅对 `active` 对话结算挂起轮次以保护 `Paused` 态 `running` 轮次跨冷重开与配置态 `steer` 无新消息直连重评估）；
3. 可选 `TaskBoard` 以分支作用域键 `conv:<cid>:board` 持久化，Lane 1 `Control` 泳道零槽位执行 `task_board`，尾部追加 `task_board_notice` 合成对（`initial`/`compacted`/`stale`）；`anthropic_messages.rs` 在构造持久消息与计算 `thinking` 签名及第 3 个 `cache_control` 断点前剥离尾部 `task_board_notice` 并折叠至末尾 `user` 消息，确保 Extended Thinking 与前缀缓存 100% 保持；
4. `AgentServer::fork_session` 先校验源会话存在（`404 session-not-found`）再校验目标冲突（`409 session-already-exists`），统一对已打开与已关闭会话执行静默检查（无 `point_id` 时拒绝 `active`/`paused` 返回 `409 session-busy`；显式 `point_id` 支持跨死分支与运行中分叉），通过 `.tmp` + `write_all` + `sync_all` + `drop(file)` + `fs::rename` 原子重写单分支 `.jsonl`（在最后含 `timeline:node` 的提交批保留 `rebind` 绑定与回退后 `limitOverrides`，重映射 `request.owner.snapshotSeq` 而不污染尾部纯计费批），且仅硬链接/复制重写文本实际引用的 64 位十六进制附件。

#### Scenario: Anthropic Extended Thinking 叠加 TaskBoard 通知时保持推理开启与缓存断点稳定
- **WHEN** 启用 `reasoningEfforts` 的 `anthropic-messages` 对话配置 `task_board` 并在带签名 `thinking` 的工具步后触发尾部 `task_board_notice`
- **THEN** 发往上游的请求仍保持 `thinking.type == "enabled"`，无未签名合成 `assistant` 消息，且第 3 个 `cache_control` 断点固定在倒数第二条持久消息上
