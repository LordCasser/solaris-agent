# native-runtime Specification

## Purpose

规定 Solaris Rust SDK 的原生实现约束：crate 公开导出面、Tokio 异步运行时与 `std::sync::Mutex<SessionState>` 短锁提交模型（严格保持 `Session.state -> Session.drivers -> Driver.state` 全局锁序）、统一 `Error` 类型、可选 `mcp` 特性边界、跨平台存储引擎以及 Layers 1–5 各能力在 `rust/src/` 内的模块落点。共同功能、公开语义、幂等、停止、冻结请求、旁路采样、选择性压缩、HITL 交互与崩溃恢复语义由根 OpenSpec 规定；本规格仅说明 Rust 如何兑现它们，链接[根共享规格](../../../../openspec/specs/)，不复制共同行为条款。

本规格按语言分层引用：[multilanguage-sdk](../../../../openspec/specs/multilanguage-sdk/spec.md)、[conversation-runtime](../../../../openspec/specs/conversation-runtime/spec.md)、[async-execution-engine](../../../../openspec/specs/async-execution-engine/spec.md)、[sideband-and-collaboration](../../../../openspec/specs/sideband-and-collaboration/spec.md)、[context-compaction](../../../../openspec/specs/context-compaction/spec.md)、[human-interaction](../../../../openspec/specs/human-interaction/spec.md)、[session-service](../../../../openspec/specs/session-service/spec.md)、[session-configuration](../../../../openspec/specs/session-configuration/spec.md)、[tool-conversations](../../../../openspec/specs/tool-conversations/spec.md)、[timeline-branches](../../../../openspec/specs/timeline-branches/spec.md)、[model-catalog](../../../../openspec/specs/model-catalog/spec.md)、[usage-statistics](../../../../openspec/specs/usage-statistics/spec.md) 与 [conversation-delegation](../../../../openspec/specs/conversation-delegation/spec.md)。

实现位于 `rust/src/`（单 crate `solaris-agent`，edition 2024，`rust-version = "1.89"`），仅交付进程内 SDK；参考 HTTP 入口位于 `rust/examples/http_server.rs`（依赖仅在 `dev-dependencies`）。

## Requirements

### Requirement: Crate 公开导出面与特性边界
Rust SHALL 通过 `src/lib.rs` 仅公开声明定义（含 `SkillDefinition`、`SkillSummary`、`SkillDisclosureMode`、`SkillResourceKind`、`SkillResourceEntry`、`ParsedSkill`、`DiscoveredSkill`、`ParseSkillOptions`、`DiscoverSkillsOptions`、`SkillIdStrategy`、`SkillDuplicatePolicy`、`SkillValidationMode`、`SkillDiscoveryDiagnostic`、`SkillDiagnosticSeverity`、`is_valid_skill_id`、`is_valid_skill_pattern`、`match_skill_pattern`、`parse_skill_markdown`、`parse_skill_dir`、`discover_skills`、`SkillLoader`、`SkillLoaderOptions`、`SkillWatchOptions`、`SkillReloadEvent`、`SkillReloadResult`、`SkillTransformFn`、`SkillReloadCallbackFn`、`InheritSkillsMode`、`MetadataOverride`、`SpawnResolveContext`、`SpawnResolution`、`ResolveSpawnFn`、`ToolOwner`、`ToolDelivery`、`ToolStatus`、`ToolPoolMode`、`ToolDiscoveryMode`、`ToolPoolConfig`、`SidebandToolsMode`、`DEFAULT_TOOL_KIND`、`DEFAULT_TOOL_GROUP`、`LAYER7_NOTICE_NAMES`、`SESSION_SCHEMA_VERSION`、`ToolGroupUpdate`、`UpdateSurfacePatch`、`UpdateSurfaceResult`、`ToolListFilter`、`ServerToolEntry`、`SessionToolEntry`、`ToolOverrideState`、`OverrideScope`、`EffectiveOverrideScope`、`OverridesLayer`、`SessionOverridesPatch`、`SessionOverridesView`、`UpdateMetadataOptions`、`DirectiveBehavior`、`ProbeOptions`、`ContentPart`、`ToolToModelPartsFn`、`ApprovalEvaluationContext`、`TurnValidationContext`、`TurnSettleContext`、`SettleCandidate`、`SettleDecision`、`SettlePolicyFn`、`SettleProbeOptions`、`SettleProbeResult`、`TaskBoardConfig`、`TaskBoardVisibility`、`CompactOptions`、`PostEventOptions`、`ForkSessionOptions`、`StorageOptions`、`StorageLockScope`、`StorageLayout`、`DEFAULT_LOCK_FILE`、`DEFAULT_SESSIONS_DIR`、`DEFAULT_JOURNAL_FILE`、`BranchSummary`、`ReadArtifactOptions`、`ArtifactKind`、`ArtifactSlice`、`MessagesPageQuery`、`MessagesPageOptions`、`MessagesPage`、`ToolFactsByRefsOptions`、`ToolFactsByRefsResult`、`MessageSummariesOptions`、`MessageSummary`、`MessageSummaryPage`、`InspectorSessionView`、`SessionSummary`、`SessionSummaryStatus`）、错误、服务句柄（`AgentServer`、`Session`、`SessionInspector`、`ConversationHandle`、`InteractionChannel`、`WatchStream`）及协议（`Protocol` trait 与无状态 `DefaultProtocol`），将内部层 `mod records;`、`mod storage;`、`mod surface;`、`mod runtime;`、`mod observation;` 保持 crate 私有而不向外部暴露 `Journal` 或 `VolumeLock`。可选 MCP 客户端实现（`src/runtime/tools/mcp.rs`）SHALL 仅在启用 `--features mcp` 时编译 `rmcp`，默认构建保持零 MCP 依赖。

#### Scenario: 源码目录外以默认特性消费解包 crate
- **WHEN** 外部 Rust 工程仅依赖解包后的 `solaris-agent` crate（未启用 `mcp` feature）
- **THEN** 可通过 crate 根公开入口装配服务并执行全流程，内部 `storage` 模块不可见

### Requirement: 跨平台声明式存储布局、双粒度锁与单文件原子日志
Rust SHALL 在私有 `src/storage/`（`layout.rs`、`lock.rs`、`journal.rs` + `journal/{codec,replay}.rs`、`response.rs`、`journal_index.rs`、`fork.rs`）实现持久化底层：
1. `layout.rs` 作为 `is_valid_session_id` 单一事实来源并实现声明式 `StorageOptions`（默认中性锁文件名 `.lock`、`StorageLockScope::Volume`、`StorageLayout::PerSessionDir`、`sessions_dir = "sessions"`、`journal_file = "journal.jsonl"`；兼容 `StorageLayout::Flat` 与 `sessions_dir = ""` / 嵌套路径），并在 `create_agent_server` 创建目录或加锁前执行同步严格校验（UTF-8 字节上限 `lock_file`/`journal_file` 128 字节、`sessions_dir` 256 字节，大小写不敏感保留名/后缀/sidecar 冲突、Windows 非法字符与保留设备名统一返回 `reason: "reserved-device-name"`、空 `sessions_dir` 下防 `is_valid_session_id` 碰撞、`Flat` 下拒绝非默认 `journal_file`、严格小写 `.jsonl` 后缀，违规返回 `400 invalid-server-config` 且零触盘）；同时提供零写入 `detect_storage_layout_mismatch`，在 `create_agent_server` 取得卷锁后探测 `sessions_root` 是否已存在相反布局的历史会话，若冲突立即释放卷锁并以 `409 storage-layout-mismatch`（`details: { constraint: "storage-layout", expectedLayout, detectedLayout }`）拒绝启动；
2. `VolumeLock` 使用 Rust 1.89+ 稳定的跨平台 `std::fs::File::try_lock`（`OpenOptions` 保证 Unix `O_CLOEXEC` / Windows 不可继承；锁文件为 SDK 内部资源，宿主代码不得直接打开/关闭）搭配进程级规范化路径集合 `OWNERS`（`format!("{canonical_dir}\0{lock_file}")`）与 POSIX 加锁后 `(dev, ino)` 核对（过期 inode 立刻放弃并在有界循环内重试，绝不删活锁文件；`create_dir = true` 下遭遇并发删除导致的 `NotFound` 自动重建并重试），支持 `Volume`（冲突 `409 volume-already-open`）与 `Session`（冲突 `409 session-already-open` + `sessionId`）双粒度；打开/删除/分叉既有会话传入 `create_dir = false`，不存在时直接返回 `404 session-not-found` 不复活空目录；删除与回滚在持锁期间先原子 `fs::rename` 移出目录/锁文件再释放锁并清理暂存目录（POSIX 绝不在释放锁后 `remove_file` 活锁路径）；
3. `Journal` 通过 `Journal::open_with(..., JournalOpenOptions)` 支持显式 `session_id`（派生索引 `manifest.session.sessionId` 永不为 `"journal"`）、显式 `response_artifacts_dir`/`index_dir` 与严格零副作用只读快照模式（`read_only: true` + 单次预读 `initial_data`，不建目录、不开写句柄、不修尾、不写索引，支撑 `StorageLockScope::Session` 下跨进程活跃源历史 `point_id` 无锁 `fork_session`）；可写模式保持单行 1 MiB 上限与 `write_all + sync_all` 原子追加；
4. `Session::close()` 与 `AgentServer::close(&self)` 采用单飞关闭（`watch::Sender::send_replace(true)` 唤醒全部并发/重复调用方），`Session::close()` 同步置位并经 `on_closing` 标记 `closing` 后排空驱动、压缩器、后台任务及关闭 `Journal`，最终经 RAII `CloseFinalizeGuard` 必释会话锁；`AgentServer` 通过 `ServerLifecycle`（`active_ops` / `closing` / `exclusive_ops` / `open_by_identity` / `deleting_by_identity`）、RAII `ServerOpGuard`、`DeletingIdentityGuard` 与 `HeldSessionLockGuard` 串行化 `create_session`/`open_session`/`delete_session`/`fork_session`（`delete_session` 在 `lifecycle` 内原子预留删除并接管会话锁，future 取消不泄漏锁且绝不无锁删盘；未成功注册的 `Session` 通过 `registered: AtomicBool` 彻底隔离宿主回调；在大小写不敏感文件系统上通过底层 `FileIdentity`（Unix `(dev, ino)` / 非 Unix 小写规范路径）拦截活会话或删除中会话的大小写别名返回 `409`，并在冷打开/只读删除/冷分叉时校验持久化 `session:meta.sessionId` 失配返回 `404 session-not-found` 且不污染规范会话索引），`AgentServer::close(&self)` 排空全部打开会话与在途操作后再释放 `VolumeLock`；`read_at`/`timestamps`/`sync_directory`/`fsync_directory` 按 `#[cfg(unix)]` / `#[cfg(not(unix))]` 提供跨平台回退，且 `response.rs` 在 `fs::rename` 前显式 `drop(file)` 避免 Windows 共享冲突。

#### Scenario: 跨平台文件句柄生命周期与大响应原子替换
- **WHEN** 存储层持久化超过内联阈值的大模型响应或派生索引文件
- **THEN** 临时文件完成 `write_all` 与 `sync_all` 并显式关闭句柄后才执行同目录 `fs::rename`，非 Unix 目标省略目录 `fsync` 而不产生权限错误

#### Scenario: 会话级排他锁跨进程并发与活跃源历史安全点零锁分叉
- **WHEN** 进程 A 与进程 B 以 `StorageLockScope::Session` 共享同一 `data_dir` 并发操作不同会话，且进程 B 在进程 A 活跃运行 `S1` 第 2 轮时调用 `fork_session("S1", point_id = P1)`
- **THEN** 不同会话零冲突并发推进、同会话争用返回 `409 session-already-open`、历史安全点 `fork_session` 以 `read_only: true` 单次字节快照零副作用截取（不抢源写锁、不截断 torn tail）并验证/硬链接所需附件，待进程 A 关闭或 `SIGKILL` 后进程 B 可立即接管 `S1`

### Requirement: 短锁提交临界区、锁序与无死锁关闭生命周期
Rust SHALL 在 `src/runtime/host.rs`（`SessionState`、`SessionCore`、`WatchEventSink`、`commit_with_timeline`）与 `src/session/session.rs`（`Session` 门面封装与 `ExecutionHost` 实现）中通过 `with_state` 串行化所有状态读写与 `Journal` 提交，并严守以下并发不变量：
1. `with_state` 在锁内禁止执行任何 `.await` 或可能重入 `Session.state` 的回调；`steer`/`interrupt` 采用两阶段提交（锁内 `stage_steer_locked`/`stage_interrupt_locked` 纯内存入队，锁外 `notify_boundary`/`fire_interrupt_signal` 触发中止与 `TurnScheduler::cancel_all_live`）；
2. `with_state` 在 `st.closed || resources_closed` 时立即返回 `503 session-closed`，仅内部关闭清理守卫（如 `SidebandCancelGuard::drop`）在异步收口窗口使用 `with_state_for_shutdown`；
3. `Session::close()` 立即唤醒所有挂起在 `when_idle` 的调用方；`reserve_for_deletion()` 仅置 `st.closed = true` 并关闭 `Journal` 而不提前置 `resources_closed`，确保 `delete_session()` 后续的 `close().await` 完整关闭 `interactions`、`watch_hub` 并从 `open_sessions` 移除条目。

#### Scenario: 排队工具存在时执行 cancel_running_tools 打断无死锁
- **WHEN** `maxConcurrentTools = 2` 且同批有 4 个慢工具（2 运行 + 2 排队）时宿主发起 `directive("interrupt", ..., { cancel_running_tools: true })`
- **THEN** 提交锁在触发 `cancel_all_live()` 前已释放，排队工具零执行并落盘 `not-executed`，会话不发生自死锁并顺利完成转向

### Requirement: 11 相位 Tokio 驱动、五车道调度与有界 MCP 生命周期
Rust SHALL 在 `src/runtime/execution/`（`turn_driver.rs`、`boundary.rs`、`sampling.rs`、`dispatch.rs` + `dispatch/`、`settle.rs`、`recovery.rs` + `recovery/`、`quotas.rs`、`compaction.rs`、`recall.rs`）、`src/llm/attempt.rs`、`src/runtime/scheduler/`（`turn_scheduler.rs`、`scheduling_turn.rs`、`background.rs`）与 `src/runtime/tools/mcp.rs` 实现异步执行与外部工具生命周期：
1. 所有 `tokio::sync::Notify` 等待均在读取谓词前完成 `pin!` + `enable()`，所有 `watch::Receiver<bool>` 区分取消信号（sender 丢弃后挂起不误触发）与完成信号；
2. `ConversationTurnDriver` 实现 11 相位状态机、自适应合并窗口、迟到结果持久化、`CompletionGate` 与三维配额，`execute_directive()` 在对话已提交 `paused`/`idle` 但前驱任务尚在清理时等待 `wait_until_stopped()` 后重试，防止指令搁浅；
3. `--features mcp` 下 `StdioClient::call_tool` 使用 RAII `InflightGuard` 确保 future 被丢弃时必归零 `inflight`，`close()` 有界等待（250 ms）并通过 `watch` 通道立即解除阻塞中的 `call_tool_once`/`list_tools`。

#### Scenario: MCP 工具调用超时丢弃或阻塞时 close 仍按界限返回
- **WHEN** stdio MCP 子进程对 `tools/call` 永不响应，调用方超时丢弃 future 或在途期间直接关闭客户端
- **THEN** `InflightGuard` 立即归零在途计数，或 `close()` 在有界超时后取消会话并唤醒阻塞调用返回错误，不永久挂起

### Requirement: 非侵入 sideband、单飞压缩与持久化 HITL 通道
Rust SHALL 在 `src/runtime/sideband.rs`、`src/runtime/execution/compaction.rs` 与 `src/runtime/interaction.rs` 落地 Layers 3–5：
1. `run_sideband()` 在单次 `with_state` 锁内捕获闭合快照与 `stagedBackfills`，复用 `lockedTools` 与 `toolChoice: "none"`，`on_complete` 经 `SidebandCommit` 受控 CAS 提交；
2. `ConversationCompactor` 为每次单飞运行分配单调 `run_id`，在 `tx.send` 前按 `run_id` 移除 `in_flight` 槽位，确保 `BlockingCompact` 二次补压必启动新轮而非复用已结束条目；
3. `InteractionChannel::cancel_one` 返回权威已落盘记录（无论新取消或已结算），确保 `ask_user` 在并发 `resolve()` 与 `steer` 竞态中绝不覆写已返回 `200 OK` 的人类回答，并通过真实 OS `SIGKILL` 测试验证冷重开与显式 `recover()`。

#### Scenario: ask_user 并发 resolve 与 steer 竞态保留权威人类回答
- **WHEN** 宿主对挂起中的 `ask_user` 并发发起 `resolve()` 与 `steer(message)` 且 `resolve()` 成功返回
- **THEN** `cancel_one()` 返回权威 `resolved` 记录，对话历史与下一轮模型请求保留该人类回答而非覆写为中断错误

### Requirement: 内置三协议适配器、内容寻址多模态附件与有界 WatchStream
Rust SHALL 在 `src/llm/`、`src/runtime/tools/image_artifact.rs`、`src/observation/watch.rs` 与 `src/session/`（`session.rs`、`events.rs`）落地 `v0.5.0` 契约：
1. `src/llm/` 同时内置 `chat_completions.rs`、`openai_responses.rs` 与 `anthropic_messages.rs`，按来源 `<providerId>/<modelId>` 隔离回传不透明推理签名；
2. `image_artifact.rs` 校验 PNG/JPEG/WebP/GIF 魔数与 `20 MiB` 上限，并在提交锁外将 `> 8 KiB` 图像通过临时文件 `sync_all` + `rename` 原子持久化至 `artifacts_dir/<sha256>.bin`（`PerSessionDir` 默认 `<sid>/artifacts/`，`Flat` 为 `<sid>.artifacts/`）；
3. `WatchStream::next(&mut self)` 返回 `Option<Result<Value>>`（支持 `into_stream()`），每订阅者维护有界队列（128 条 / 1 MiB）与已交付 `last_delivered_seq`，溢出时返回 `Some(Err(Error("slow-observer", 503)))`；`Session::post_event` 经持久化 `Inbox` 物化 `synthetic: true` 成对事件并保护 `Paused` 与挂起中的 `ask_user`。

#### Scenario: WatchStream 慢消费溢出返回带已交付序号的 slow-observer 错误
- **WHEN** Rust 调用方订阅 `WatchStream` 读取首帧 `snapshot` 后暂停拉取，直至待消费事件超出 128 条上限
- **THEN** `watch.next().await` 返回 `Some(Err(err))`（`err.code == "slow-observer"` 且 `details.lastCommitSeq` 等于首帧序号），再次拉取返回 `None`

### Requirement: 公开默认协议装饰器、四回调元数据透传、通用完成门结算策略、可选任务板与存储层会话分叉
Rust SHALL 在 `src/llm.rs`、`src/definitions/`、`src/records/task_board.rs`、`src/runtime/taskboard.rs`、`src/runtime/execution/settle.rs`、`src/session/`、`src/storage/fork.rs` 与 `src/server/agent_server.rs` 落地 `v0.6.0` 契约：
1. `DefaultProtocol`（`#[derive(Debug, Default, Clone, Copy)]`）实现 `Protocol`，支持消费者通过自定义 `Protocol` 装饰器包装内置 `chat-completions`/`openai-responses`/`anthropic-messages` 流式路由；`ToolContext`、`ApprovalEvaluationContext`、`TurnValidationContext` 与 `TurnSettleContext` 全部携带只读克隆的 `conversation_metadata: Option<Value>`；`Session::spawn_child` 采用两阶段短锁预留（锁内预留 `pending_spawn_ids`、`pending_spawn_profiles` 与 `pending_spawn_counts_by_parent`、锁外 `.await` 将 `resolve_spawn` 与取消信号竞态并由 RAII `SpawnReservationGuard` 兜底释放、二次短锁重验父对话活跃轮次与实时技能快照）；
2. `ConversationTurnDriver::execute_completion_gate` 先排空异步调度工具与直属活跃子对话/在途 `pending_spawn_counts_by_parent`（Step ②），再对全部三种完成模式统一执行宿主结算策略（`settle_presets` / `on_before_settle`），通过 `SettleCancelGuard` 在 `turnDurationMs` 超时或打断瞬间取消在途 `ctx.probe()`，支持 `Continue`（`completion_settle_feedback` 合成对打回，保持 `active`）、`Pause`（`Paused(host_pause)` + `pauseNote`）与 `Settle`（`normalized_output` 修改文本时省略 `TurnRecord.responseRef` 保障冷开完整性；`Session::close()` 仅对 `active` 对话结算挂起轮次以保护 `Paused` 态 `running` 轮次跨冷重开与配置态 `steer` 无新消息直连重评估）；
3. 可选 `TaskBoard` 以分支作用域键 `conv:<cid>:board` 持久化，Lane 1 `Control` 泳道零槽位执行 `task_board`，尾部追加 `task_board_notice` 合成对（`initial`/`compacted`/`stale`）；`anthropic_messages.rs` 在构造持久消息与计算 `thinking` 签名及第 3 个 `cache_control` 断点前剥离尾部 `task_board_notice` 并折叠至末尾 `user` 消息，确保 Extended Thinking 与前缀缓存 100% 保持；
4. `AgentServer::fork_session` 先校验源会话存在（`404 session-not-found`）再校验目标冲突（`409 session-already-exists`），统一对已打开与已关闭会话执行静默检查（无 `point_id` 时拒绝 `active`/`paused` 返回 `409 session-busy`；显式 `point_id` 支持跨死分支与运行中分叉），通过 `.tmp` + `write_all` + `sync_all` + `drop(file)` + `fs::rename` 原子重写单分支 `.jsonl`（在最后含 `timeline:node` 的提交批保留 `rebind` 绑定与回退后 `limitOverrides`，重映射 `request.owner.snapshotSeq` 而不污染尾部纯计费批），且仅硬链接/复制重写文本实际引用的 64 位十六进制附件。

#### Scenario: Anthropic Extended Thinking 叠加 TaskBoard 通知时保持推理开启与缓存断点稳定
- **WHEN** 启用 `reasoningEfforts` 的 `anthropic-messages` 对话配置 `task_board` 并在带签名 `thinking` 的工具步后触发尾部 `task_board_notice`
- **THEN** 发往上游的请求仍保持 `thinking.type == "enabled"`，无未签名合成 `assistant` 消息，且第 3 个 `cache_control` 断点固定在倒数第二条持久消息上

### Requirement: 不可变版本化 HostSurface、严格锁序热更新、中性 ToolPool 与三层覆盖栈
Rust SHALL 在 `src/surface/`（`snapshot.rs`、`tool_pool.rs`、`skills.rs`、`skill_loader.rs`、`implementation.rs`）、`src/server/`（`agent_server.rs`、`surface_update.rs`、`lifecycle.rs`）、`src/runtime/tools/registry.rs`、`src/runtime/context/`（`request.rs`、`messages.rs`）、`src/llm/anthropic_messages.rs`、`src/runtime/sideband.rs`、`src/runtime/execution/` 与 `src/session/`（`session.rs`、`overrides.rs`、`timeline.rs`）落地 `v0.8.0` 契约：
1. **不可变快照与严格无环锁序**：`AgentServer` 以 `Arc<std::sync::RwLock<Arc<HostSurfaceSnapshot>>>` 持有不可变版本化宿主表面（`generation >= 1`），`AgentServer::update_surface` 严格遵守 `update_mutex (tokio::sync::Mutex) -> ServerLifecycle (surface_updating = true，排空 opening_sessions == 0) -> open_sessions 快照后立即释放 -> 全部打开会话的 Session.state（按 session_id ASCII 升序） -> 短暂 surface.write() 仅替换 Arc 指针（写锁内严禁获取任何会话锁） -> InFlightToolTracker::retire_matching` 无环锁序；`Session::with_state` 装入线程局部 `CommitReentrancyGuard` 并配合 `tokio::task_local!` 守卫 `IN_COMMIT_TASK_LOCAL`，任何在 `commit_mutex` 内重入 `update_surface` 或 `set_overrides` 的调用立即以 `409 reentrant-surface-update` 快速失败；
2. **全分支引用完整性与闭包身份解耦**：`update_surface` 通过 `SecondaryMetaIndex` 支撑的 `Journal::versions_matching` 扫描所有打开会话全分支 `session:meta` 与 `conversation:*`、实时 `pending_spawn_profiles` 与排队 `PendingDirective`（缺 Profile 报 `409 surface-in-use`，缺模型或越界 `models.allowed` 报 `409 model-in-use`）；比较规范描述符与全部可执行回调 `Arc` 堆数据指针身份（规范等价但回调变更时仍原子换快照并返回 `retired` 排空 Future，保持 `changed: false` 与原 `generation`、零 `tools_changed`/`<tool_changes>`）；仅对更新前已 `compatible == true` 的会话在已持有的提交锁内同步追加最新 `BINDING_KEY`（失败记入 `binding_failures`，绝不洗白冷开漂移会话）；
3. **中性 ToolPool、三层覆盖与物理序延迟准入**：`open_session`/`fork_session`/未打开 `delete_session` 在解析任何 `conversation:*` 前先验当前 `SESSION_SCHEMA_VERSION`（`6`，不符返 `409 session-schema-unsupported`）；`evaluate_conversation_tools` 统一兑现三层覆盖栈（`Layer 3 Memory > Layer 2 Session (session:overrides 分支键) > Layer 1 Server`）、6 态 `ToolStatus`、4 段出站工具序及通过 `SecondaryMetaIndex` 支撑的 `Journal::derive_admitted_deferred_order` 按物理 `(commit_seq, change_idx)` 推导已准入延迟工具序（绝不按 `BTreeMap` `call:<random>` 字母序），并在活跃后台任务存续期间保留 `background_task` 挂载；
4. **Layer 7 `<tool_changes>`、3 处派发前原子复核与 `sideband.tools_mode`**：核心快照在 Turn Start 锁定、动态 `tool_groups` 与覆盖层在每次 `BoundaryCommit` 生效；`anthropic_messages::wire_body` 以 `while` 循环剥离末尾全部 `LAYER7_NOTICE_NAMES`（`task_board_notice` + `tool_changes_notice`）合成对后再计算 Breakpoint 3 与 `thinking`，随后按原序折叠回末尾 `user` 消息；`CallRecord.toolFingerprint` 取自 `FrozenRequest.toolFingerprints[name]`，单一原子复核 `check_tool_dispatch_allowed_locked` 把守审批前、普通/审批后写 `dispatchStarted = true` 锁内与崩溃恢复续接写 `dispatchStarted = true` 锁内三处（拦截返回 `tool-disabled`/`tool-changed` 零宿主执行）；`SidebandOptions`/`ProbeOptions`/`SettleProbeOptions`/`CompactionOptions` 支持 `SidebandToolsMode::Inherit | Disabled`（`Disabled` 省略 `tools`/`toolChoice` 并由 `fold_tool_history_to_text` 将工具历史确定性折叠为纯文本块，兼容三协议且 `on_complete` 在 `with_state` 锁外执行）。

#### Scenario: 同 Schema 闭包热替换线性排空旧调用且不产生噪音通知
- **WHEN** 动态工具组 `mcp:github` 存在在途调用时，宿主以相同 Schema 但新 `execute` 闭包调用 `server.update_surface`
- **THEN** 返回 `changed: false` 且 `generation` 不递增、`WatchStream` 不推送 `tools_changed`、`retired` 在旧调用完成后线性 resolve，且后续调用执行新闭包

### Requirement: 独立 Agent Skills 解析与发现、纯内存实时技能加载器、统一 `resolve_spawn`、保 KV Cache `load_skill`、终态 `read_artifact` 与 Schema v6 结构指纹
Rust SHALL 保持零新增 crate 依赖、零 `Arc` 环与 6 层无环 DAG，在以下模块落地 `v0.9.0` + `v0.11.0` 技能与出生契约：
1. **独立 `agentskills.io` 解析与发现（L1 `definitions/skill.rs` + L3 `surface/skill_parser.rs`）**：纯标准库 YAML frontmatter 解析器（剥离 BOM、CRLF 归一化、安全支持缩进含 `---` 的块标量 `|`/`>`、1 级字符串 `metadata` 映射及括号深度感知 `allowed-tools` 切分）、精确大小写敏感 `"SKILL.md"` 检测、零符号链接跟随（`fs::symlink_metadata`）、零资源预读的 4 类资源枚举与上限截断，以及多根目录有界发现与去重策略；`From<DiscoveredSkill> for SkillDefinition` 剥离全部宿主磁盘路径；
2. **统一进程内实时 `SkillLoader` 与 L3 `SkillSurfaceSink` 解耦（L3 `surface/{skill_loader,skills,snapshot}.rs` + L5 `server/{agent_server,surface_update,lifecycle}.rs`）**：
   - `SkillLoader` 位于 L3，通过 L3 `SkillSurfaceSink` trait 与 L5 `AgentServer`（经 `Weak<SurfaceCoordinator>` 实现 `ServerSkillSink`）解耦，保证 0 向上导入、0 `Arc` 环；彻底移除 `.skill-blobs/`、`skills.json`、`LoadedSkillSnapshot`、`refresh_open_session_skills` 与 `409 skill-in-use`（冷开旧会话静默忽略残留 `skills.json`，`delete_session` 尽力清理 `<sid>/skills.json` 与 `<sid>.skills.json`）；
   - `SkillLoader::new` 支持多根 + `transform` + `static_skills` 合并、`Lenient`/`Strict`、`watch` 防抖 `lstat` 轮询监听（覆盖目录项、`SKILL.md` 与附属资源文件，在 Tokio 运行时外调用 `watch.enabled = true` 必须零 panic 返回 `400 invalid-server-config { reason: "tokio-runtime-required" }`）、合并单飞 `reload()`（关闭后报 `503 loader-closed`）与无锁 `on_reload` 派发；
   - `AgentServerOptions` 互斥接受 `skills` 或 `skill_loader`（重复/已绑定/已关闭报 `400 invalid-server-config`），全部启动校验通过后原子 `bind(sink)` 并采用绑定时刻实时快照（零 TOCTOU）；绑定期间宿主直调 `update_surface({ skills: Some(...) })` 返回 `409 skill-loader-managed`（非技能补丁放行）；`AgentServer::close` 先解绑停听并排空在途 `reload()`（吸收 `503 server-closed`）再关闭会话并释放卷锁；
   - `Profile.knowledge.{default_skills, allowed_skills}` 仅作语法校验；任意产生规范变更的 `update_surface`（覆盖 `skills` 与 `profiles`）向所有受影响的未关闭对话（含 `ephemeral`）广播第 15 类 `WatchStream` 事件 `skills_changed`（按完整规范描述符 ASCII 排序对比）；
3. **统一 `resolve_spawn`、对称出生入口与规范 `ActiveBinding`（L1 `definitions/profile.rs` + L5 `session/{conversation,registry,directive}.rs` + L4 `runtime/host.rs`）**：彻底移除 `resolve_spawn_metadata` / `ResolveSpawnMetadataFn`；`SpawnResolution` 以 `MetadataOverride::{Inherit, Clear, Set}` 精确区分省略与清空；`TurnDriver` 在 Turn Start 与恢复待决交互时锁定不可变内存 `Arc<HostSurfaceSnapshot>`（零磁盘技能文件读取）；出生不再将 `profile.instructions` 拷贝固化至 `activeBinding.instructions`，改为实时解析 `instructionPreset` / `profile.instructions`，并以 `activeBinding.loadedSkills` 作为 Layer 3 固定技能唯一事实源（渲染期严格按 `pinned_core.skills ∩ effective_allowed_skill_ids` 平滑跳过缺失/撤权技能，绝不改写 `journal.jsonl`）；
4. **保 KV Cache `load_skill({ id })`、非静默渐进披露与终态自封顶 `read_artifact({ artifactRef })`（L4 `runtime/tools/{evidence,projection,builtin_catalog,registry}.rs` + `runtime/execution/dispatch/builtins.rs` + `runtime/collaboration/send.rs` + L5 `session/events.rs`）**：`load_skill({ id })` 严格校验 `id ∈ pinned_core.skills ∩ effective_allowed_skill_ids`（绝不与 `loadedSkills` 做并集），绝不改写 `activeBinding.loadedSkills` 且不写 8 KiB `call.schedule.content`（`<= 32 KiB` 内联尾部回执，`> 32 KiB` 经 `address_display` 转存原始 UTF-8 `body` 返回 `<= 8192` 字节 `p1.` 预览并在剩余预算 `< 512` 字节时截断 `resources`）；按需目录超预算或 `SearchOnly` 时渲染 `<available_skills mode="search" total="N">` 并首轮恒定同挂 `search_skills` + `load_skill`；`read_artifact` 移除 `callRef` 统一按字面 `call.continuation.p1` 匹配、对 `limit > 8192` 限幅并经 `encode_artifact_page` 二分硬限完整 JSON 回执 `<= 8192` UTF-8 字节且终态绕过零二次产物；`fork_session` 强制校验 `continuation.digest + ".json"`（缺失报 `503 artifact-unavailable`）且 `options.metadata` 仅覆写新会话 `session:meta.metadata` 绝不覆写 `conversation:main.metadata`；
5. **纯结构 `implementation_hash`（Descriptor v6）与 `SESSION_SCHEMA_VERSION = 6`（L1 `records/conversation.rs` + L3 `surface/implementation.rs` + L4 `runtime/host.rs` + L5 `session/timeline.rs`）**：旧日志 `schemaVersion != 6`（含 v5）早检返回 `409 session-schema-unsupported`（`{ found, supported: 6 }`）；指纹仅覆盖活动分支 `seedProfileIds` + `boundModels` 的结构不变量，新增 Profile 出生、任意 `activeBinding.model` 切换（`M1 -> M2` 与 `M2 -> M1`）及 `rewind` 同批原子对账 `BINDING_KEY`（`rewind` 前验目标分支结构与引用完整性），`rebind()` 精确返回 `404 profile-not-found` / `400 invalid-model` / `400 invalid-instruction-preset` / `400 invalid-settle-preset`。

#### Scenario: `SkillLoader` 热监听附属资源变更、广播 `skills_changed` 且保 KV Cache 加载与跨会话分叉续读
- **WHEN** 宿主创建启用 `watch` 的 `SkillLoader` 并绑定至 `AgentServer`，在磁盘编辑技能附属 `references/` 资源触发热重载后，对话按需调用 48 KiB 技能触发 `p1.` 预览并随后 `fork_session`
- **THEN** 绑定期间直改 `update_surface({ skills })` 返 `409 skill-loader-managed`，重载广播 `skills_changed` 且零 `.skill-blobs/`/`skills.json` 写盘，全轮 `system[0]` 逐字节不变且 `activeBinding.loadedSkills` 零变更，新分叉会话按字面 `p1.` 通过 `read_artifact` 逐页拼出与原 UTF-8 `body` 逐字节一致的正文

### Requirement: v7 派生索引、统一 `SecondaryMetaIndex`、浅水合、无锁只读检视、可变会话元数据与完整轨迹读闭环
Rust SHALL 保持零新增 crate 依赖、零 `UnsafeCell` 未定义行为、零编译器告警与严格 6 层无环 DAG，在以下模块落地 `v0.10.0` + `v0.11.0` 契约：
1. **v7 派生索引与统一内存 `SecondaryMetaIndex`（L1 `records/summary.rs` + L2 `storage/{journal_index.rs, journal.rs, journal/replay.rs}`）**：
   - `index/manifest.json`（`indexVersion = 7`，`family = "journal-v7"`；冷开旧 v6 索引自动失效重建）携带统一 `session`（无 `channel` 字段）、跨平台 `frontier`（非 Unix 使用 `metadata.modified()` 填充 `mtimeNs` 且仅比对当前平台可用时间戳）及 O(1) `summary` 头（含 `conversationMessageCounts` 与逻辑 ISO-8601 `updatedAt`）；`index/g/<sha256>.idx` 保留有序 `ids` 二元组、`RowMeta`（`messages` 仅采集外置 `artifactRef` 严禁混入 `<= 8 KiB` 内联图片 `sha256`、`attempts`、`calls` 含 `prepared_artifact_ref`、`requests` 含预水合捕获 `result_body_artifact_ref`、`turns`）与经摘要核验的 `workingSet` 尾行；`cleanup_generations` 保留最新 2 代 `.idx` 文件；
   - `Journal` 维护有界 `working_set` 与统一 `SecondaryMetaIndex`（按 `seq` 索引 `RequestMeta` 并以时间线区间规则 `resolve_branch_requests_meta` 判定无节点计费提交的分支可见性；暖/冷/实时一致且绝不因 `rewind` `null` 墓碑丢弃早期历史版本）；日常 `is_point_ready_with_overlay`、`project_usage`、`compute_summary`、`derive_admitted_deferred_order`、`versions_matching`、`find_last_committed_turn_announced_pool_json` 与冷 `delete_session` 均零历史全表 `pread`；
   - 索引严格作为可丢弃副产物：`read_record_at_seq` 先核验 `journal.jsonl` 原始行 SHA-256（中段篡改立即报 `503 corrupt-session` 绝不退化）；若原始行完整且浅水合成功但暖索引 `g/<gen>.idx` 中 `value_digest` 漂移，自动触发 `fallback_to_dense()` 从权威 `journal.jsonl` 流式重建完整状态并重试（可写句柄在 `close()` 时强制发布自愈 `index/`，只读句柄零改盘）；
   - **键序无关规范 JSON 序列化（L0 `util/json.rs`）**：全部确定性摘要与指纹（`journal_index::{value_digest, Manifest::to_bytes, serialize_generation}`、`tool_fingerprint`、`model_binding_hash`、`canonical_directive_fingerprint`、`post_event` 幂等指纹、`update_metadata` 零写短路、`implementation_hash` 与 CAS 附件序列化）均通过递归按键排序的 `util::canonical_json_bytes` 计算，不依赖 `serde_json::Map` 底层为 `BTreeMap`，确保下游启用 `serde_json/preserve_order` 时逐字节一致；
2. **O(1) 浅水合 `read_request_result` 与钉死单句柄只读快照 `open_pinned_readonly`（L2 `storage/{response.rs, journal/replay.rs}`）**：
   - 懒读取带 `responseRef` 的助手消息、终态轮次或尝试时走 `read_request_result` 浅水合路径（至多 1 条请求日志行 + 1 个外置 `resultBody` 产物，绝不递归展开 `request.messages`）；
   - `Journal::open_pinned_readonly` 绑定已打开的共享只读 `File` 句柄（Windows `share_mode(7)`）与钉死的 `snapshot_limit_offset = last_nl`，静默忽略未换行半尾行，遇 `RejectReason::GenerationMissing` 最多有界重试 1 次，永不重开路径、永不修尾、永不写或删 `index/`；
3. **可变会话元数据与标准 `rewind` `forkNode`（L5 `session/{overrides.rs, timeline.rs}` + `observation/views.rs`）**：
   - `Session::update_metadata(&self, patch: Value, options: UpdateMetadataOptions) -> Result<Option<Value>>` 执行顶层 Merge-Patch（顶层 `null` 删除键、嵌套 `null` 完整保留、空对象省略 `session:meta.metadata` 返回 `Ok(None)`、`<= 16_384` 紧凑 UTF-8 字节校验、规范相等且 `!touch_updated_at` 零写短路），走标准时间线提交路径（不发新安全点、不发 `WatchStream` 事件、允许活跃轮与漂移态调用、绝不触碰 `conversation:<cid>.metadata`）；`Session::view()` 补齐 `metadata` 与派生 `updatedAt`；
   - `rewind_to_safe_point` 在 `next_seq` 写入显式 `forkNode`（`parent = target_node_id`，不发新安全点，满足 `head != base_head` 且 `head_seq == created_seq > base_seq`）并在该原子批次内保留实时 `session:meta.{metadata, updatedAt, limitOverrides}`、恢复目标 `foregroundConversationId` 并对账 `BINDING_KEY`；
4. **完整分支感知索引化读路径与无锁只读面（L5 `observation/indexed.rs` + `session/{session.rs, inspector.rs}` + `server/readonly.rs`）**：
   - `observation/indexed.rs` 提供 `messages_page`、`message_summaries`、`tool_facts_by_refs`、`branches()`（零正文 `pread`，按 `(created_seq ASC, branch_id ASC)` 排序）、`turns_in_branch()` / `SessionInspector::turns()`（省略 `conversation_id` 解析目标分支 `foregroundConversationId`）、`tool_facts_in_branch()`（省略 `conversation_id` 返回目标分支全部对话工具事实）、受控验签 `read_artifact(artifact_ref, ReadArtifactOptions) -> Result<ArtifactSlice>`（覆盖 6 类已提交产物并按 `(a)->(b)->(c)->(d)` 固定优先级解析 `<64-hex>`，排除内联图片 `sha256` 与排队 `pending-directive` 图片，无论 `offset >= total_bytes` 均先做非符号链接检查与整文件 SHA-256 验签后再切片）、11 字段 `InspectorSessionView` 与 `SessionSummary`；
   - `server/readonly.rs` 提供 100% 无锁零改盘的 `AgentServer::list_session_summaries` 与 `AgentServer::inspect_session`（返回同步只读 `SessionInspector`，幂等 `close()` 后全方法返回 `503 session-closed`）；
5. **非阻塞 `spawn_blocking` 与取消安全 RAII 生命周期（L5 `server/{agent_server.rs, lifecycle.rs}` + `session/session.rs`）**：
   - `open_session`、`fork_session`、`delete_session`、`inspect_session` 与 `list_session_summaries` 的全部磁盘扫描、首行校验、索引验证、重放与清理均运行于 `tokio::task::spawn_blocking`，严禁在 `ServerLifecycle` 或 `SessionCore.state` 锁内执行磁盘 I/O；`PendingOpenGuard`、`CancelOnDrop`、`ServerOpGuard` 与 `ForkReaderGuard` 保证任意取消点原子回滚且零锁泄漏。

#### Scenario: 多分支回退保留元数据、冷开 v6 升 v7 与跨分支产物验签隔离
- **WHEN** 宿主对含内联/外置图片、大参数 `prepared`、大证据 `p1.` 及无节点 `probe()` `resultBody` 的多分支会话执行 `update_metadata`、`rewind`、冷开旧 v6 索引并分别通过 `Session` 与 `SessionInspector` 调用 `branches()`、`turns`、`tool_facts_in_branch` 与 `read_artifact`
- **THEN** `rewind` 创建 `forkNode` 保留 `metadata`/`updatedAt`/`limitOverrides` 且头部 `fork_session` 继承之；v6 索引自动重建为 v7（`journal-v7`）；`Session` 与 `SessionInspector` 对所有活动/冻结分支返回一致结果，跨分支/内联图片/排队图片返回 `404 artifact-not-found`，篡改或符号链接即使 `offset >= total_bytes` 仍返回 `503 artifact-unavailable`
