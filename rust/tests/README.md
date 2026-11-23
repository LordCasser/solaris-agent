# `tests/` — Rust 集成与边界回归测试套件

本目录包含 `solaris-agent` Rust crate 的集成测试、跨模块契约测试与对抗性恢复测试。每个 `.rs` 文件作为独立测试 crate 编译，仅通过 `solaris_agent` 根公开导出面调用 SDK（需要访问 `pub(crate)` 内部结构的单元测试则以内联 `#[cfg(test)]` 形式放置在 `src/` 对应源码模块内）。

## 运行方式

```sh
cd rust
cargo test
cargo test --features mcp
```

若需单独运行某一个集成测试目标：

```sh
cd rust
cargo test --test <test_name>
```

测试结束后可清理 `rust/target/` 目录以释放磁盘空间（保留 `Cargo.lock`）。

## 测试文件分类索引

### 1. 基础骨架、声明校验与服务管理

| 文件 | 覆盖范围 |
|---|---|
| [skeleton.rs](skeleton.rs) | crate 公开导出面、基础通道声明与最小装配冒烟测试 |
| [provider_baseurl.rs](provider_baseurl.rs) | Provider `baseUrl` 严格 HTTP/HTTPS 格式校验、非法字符拒绝与端点地址拼接 |
| [host_parse_rejection.rs](host_parse_rejection.rs) | 宿主回调与声明参数非法输入的边界拒绝测试 |
| [session_management.rs](session_management.rs) | `create_session`（含 `metadata`）、`open_session`、`list_sessions` 分页授权过滤与静止会话 `delete_session` |
| [session_rebind.rs](session_rebind.rs) | 每通道 `implementationHash` 校验、实现漂移阻断恢复以及 `interactive` 空闲安全边界显式 `rebind_session` |
| [session_close.rs](session_close.rs)、[closed_record_guards.rs](closed_record_guards.rs) | `Session::close` / `AgentServer::close` 并发调用、在途任务结算等待与关闭后拒绝追加守卫 |

### 2. 存储、恢复、三态授权与会话配置

| 文件 | 覆盖范围 |
|---|---|
| [recovery.rs](recovery.rs)、[recover_failure_replay.rs](recover_failure_replay.rs)、[p0_regressions.rs](p0_regressions.rs) | JSONL 冷重放、残缺尾行修复与完整尾批保留、中间坏行 `corrupt-session` 拒绝、旧裸 64-hex `read_artifact` 冷开复核回归、卷锁互斥（`volume-already-open`）与两阶段显式 `recover` |
| [gateway_binding.rs](gateway_binding.rs) | 通过公开 SDK 验证跨 Provider 选择使用对应执行授权、凭证和派发目标，拒绝时凭证与派发调用均为零。通过冷打开与显式恢复验证网关漂移拒绝，覆盖主模型、命名配置与委派目标，以及同一凭证引用轮换和传统指纹兼容。 |
| [model_binding_recover.rs](model_binding_recover.rs) | 通过公开 SDK 冷开恢复，验证通道指纹兼容时的请求级 URL 或凭证引用漂移、旧 blocked 主轮的原 Provider 与 wire 校验、可重试摘要、委派子对话确定收尾后恢复父等待、停止与到期优先级、已完成历史的读取和同一引用的凭证轮换 |
| [auth_surface.rs](auth_surface.rs)、[blocked_resume.rs](blocked_resume.rs)、[input_replay_authority.rs](input_replay_authority.rs) | 全入口三态授权（`Allow`/`Deny`/`Unknown`）、新输入统一前置 `submit` 门、`blocked` 检查点保持与显式恢复续行、幂等重提 `read` 权限复核 |
| [session_configuration.rs](session_configuration.rs)、[admission_configuration.rs](admission_configuration.rs)、[skills.rs](skills.rs)、[knowledge_prefix_sources.rs](knowledge_prefix_sources.rs)、[content_version_snapshot.rs](content_version_snapshot.rs) | `channel.configuration` 读取与 `configure` 替换、输入接纳时配置 `selection` 与 `skill:<id>` 冻结、技能目录扫描与路径安全校验 |
| [session_find_input.rs](session_find_input.rs)、[session_list_inputs.rs](session_list_inputs.rs)、[request_id_length.rs](request_id_length.rs) | `requestId` 长度（1..128）校验、单条与分页输入查询、跨分支可见性及原始输入材料来源授权 |

### 3. 四类通道执行、队列控制与停止优先级

| 文件 | 覆盖范围 |
|---|---|
| [generation.rs](generation.rs)、[generation_reauthorize.rs](generation_reauthorize.rs) | `generation` 单次无工具生成、唯一输入约束、`read_output` 校验及 `pending` attempt 登记后二次 `execute` 复核 |
| [cancel.rs](cancel.rs)、[cancel_queue_order.rs](cancel_queue_order.rs)、[cancel_deferred_messages.rs](cancel_deferred_messages.rs)、[s1.rs](s1.rs)、[s2.rs](s2.rs)、[interrupt_admission.rs](interrupt_admission.rs)、[parallel_attempt_stop.rs](parallel_attempt_stop.rs) | 取消决定优先、`turn` 级与会话级取消、`queue`（`Discard`/`Preserve`）策略、`interrupt_and_send` 原子停止当前轮并入队新输入 |
| [interactive.rs](interactive.rs)、[queue_expiry.rs](queue_expiry.rs)、[stop_explanation.rs](stop_explanation.rs)、[submitter_admission.rs](submitter_admission.rs) | `interactive` 多轮对话、FIFO 队列容量与过期队首丢弃、紧邻已取消 `Turn` 的系统停止说明投影，以及 followUp 可信提交者的接纳、冲突与恢复 |
| [steer_admission.rs](steer_admission.rs)、[steer_consumption.rs](steer_consumption.rs)、[steer_terminal.rs](steer_terminal.rs)、[interrupt_in_turn.rs](interrupt_in_turn.rs) | `steer` 同轮补充接纳、主步边界认领（收紧 `deadlineAt`）、未认领即遇 `Turn` 终态自动退回 `next-turn` 队列，以及 `interrupt` 同轮原位打断主链（裁决优先序、单次采样局部取消与 64 条排空折入、物理序合并认领、共享树额度、submitter 置空、存活 child 来信与收紧期限传播、子进程硬退出与全断点含 `argumentsMarker` 零重采样恢复）；源码外 `.crate` 消费复用存活 child 与硬退出用例 |
| [workflow.rs](workflow.rs)、[unique_direct_request.rs](unique_direct_request.rs)、[workflow_deadline.rs](workflow_deadline.rs)、[workflow_phase_gate.rs](workflow_phase_gate.rs)、[workflow_invocation.rs](workflow_invocation.rs)、[parallel_investigations.rs](parallel_investigations.rs)、[progress_declaration.rs](progress_declaration.rs)、[progress_initial.rs](progress_initial.rs)、[progress_save.rs](progress_save.rs)、[checkpoint_input_ref.rs](checkpoint_input_ref.rs)、[investigation_recovery_budget.rs](investigation_recovery_budget.rs)、[correction_response_workflow.rs](correction_response_workflow.rs) | `workflow` 阶段检查点推進、直接请求同 `key` 在途唯一、通道级 `deadline_ms`、同步 `progress(checkpoint)` 求值、同阶段多 `key` 并行调查、调用期 `Qualification` 撤销门与遗漏 `end` 纠正 |
| [loop.rs](loop.rs)、[loop_stop_before_first.rs](loop_stop_before_first.rs)、[loop_stop_race.rs](loop_stop_race.rs) | `loop` 固定节拍计算、漏点跳过、轮次独立上下文、`Session` vs `CurrentTurn` 双粒度取消、首次接纳前停止及定时触发与取消的并发竞态 |

### 4. 工具执行、受监督委派与同树通信

| 文件 | 覆盖范围 |
|---|---|
| [tools.rs](tools.rs)、[artifact_continuation.rs](artifact_continuation.rs)、[discover_deferred_tools.rs](discover_deferred_tools.rs)、[discover_deferred_admission.rs](discover_deferred_admission.rs)、[discover_load_skills.rs](discover_load_skills.rs)、[tool_declaration_layers.rs](tool_declaration_layers.rs)、[tool_context.rs](tool_context.rs)、[tool_replay_tier.rs](tool_replay_tier.rs)、[tool_concurrency_limit.rs](tool_concurrency_limit.rs)、[parallel_tools.rs](parallel_tools.rs)、[tool_response_message.rs](tool_response_message.rs)、[tool_error_details.rs](tool_error_details.rs)、[artifact_history.rs](artifact_history.rs)、[f5_regressions.rs](f5_regressions.rs) | 工具三级过滤、`Safe`/`Unsafe` 重放登记时机、串行与按 `max_concurrent_tools` 分组并发执行、大参数与证据附件、截断展示的续读标记与 `continuation` 同批提交、`p1.` 双约束页编码与双门/损坏/协调恢复续读及父消费子来源复核、`read_artifact`（含 `producerCallRef` 跨对话/损坏拒绝）、延迟工具发现第 1 段（`deferred_tools` 声明与装配校验、指纹与配置隔离、首轮隐藏与 `search_tools` 注入、无工具表面零注入、有界快照目录检索与撤权复核）、延迟工具发现第 2 段（同批候选原子替换与归属/清空边界、完整 Schema 按 `P < B` 试放与状态说明、定义漂移与进程内钉、W-05 replacement 继承与超预算拒绝、原名派发与 `steer` 拆分提交者、超额混合批/最后一次采样收尾、历史同名业务工具识别及冷开/证据补完/期限优先/unsafe `result-unknown` 恢复）、按需技能发现第 1/2 段（目录声明与私有版本化快照、大小目录双预算披露与精确加载、8192 字节门控与 `skill-too-large` 来源传播、W-05 replacement 继承、已提交精确证据一次性恢复配对、无证据 `result-unknown`/停止/取消/到期优先级、历史同名普通工具隔离、技能串行屏障与 unsafe 组取消形状、重绑/冷开零重扫零采样及全局保留名拒绝）及 `end` 独占批次 |
| [submitter_mcp.rs](submitter_mcp.rs) | 同一 interactive session 上 A/B followUp 经真实 stdio MCP `register` 各自落登记；模型 payload 与公开回执不含身份。默认不跑，需 `SOLARIS_SUBMITTER_STDIO=1 cargo test --features mcp --test submitter_mcp` |
| [delegation.rs](delegation.rs)、[delegation_birth_tools.rs](delegation_birth_tools.rs)、[workflow_delegation.rs](workflow_delegation.rs)、[workflow_delegation_decl.rs](workflow_delegation_decl.rs)、[child_close_join.rs](child_close_join.rs)、[child_recovery_edges.rs](child_recovery_edges.rs)、[correction_response_child.rs](correction_response_child.rs)、[tree_limits.rs](tree_limits.rs)、[conversation_model_quota.rs](conversation_model_quota.rs)、[wait_graph_release.rs](wait_graph_release.rs)、[observe_message_wake.rs](observe_message_wake.rs)、[send_source_closure.rs](send_source_closure.rs)、[ask_material_snapshot.rs](ask_material_snapshot.rs)、[child_material_snapshot.rs](child_material_snapshot.rs)、[hand_off_artifacts.rs](hand_off_artifacts.rs) | 受监督父子对话创建（`birthTools` 冻结、代数与容量上限）、输入树共享配额与单对话模型配额、`observe(wait=true)` 有向图防死锁与消息唤醒、`ask`/`send` 材料来源闭包，以及同树附件显式交接（E0 单资源 `prepared` 撤权在消费/完成/摘要/召回/历史/事实入口零交付、旧记录纯 `sources[]` 语义与已消费记录矛盾形状的 `corrupt-session` 判据；E1 `artifactRef` 形状合同与零问询不可达拒绝、跨卷引用不可达、旧输入树材料不中转、两道读门顺序与 `artifact-unavailable`、workflow 调查事实面；冷恢复的半行原子、pending/首页续读、blocked 与拒绝重检） |

### 5. 上下文压缩、时间线分支、模型协议与表面观测

| 文件 | 覆盖范围 |
|---|---|
| [compaction_trigger.rs](compaction_trigger.rs)、[compaction_triggers.rs](compaction_triggers.rs)、[manual_idle_compaction.rs](manual_idle_compaction.rs)、[summary_material.rs](summary_material.rs)、[summary_resume.rs](summary_resume.rs)、[recall_compacted_history.rs](recall_compacted_history.rs)、[summary_recall_filter.rs](summary_recall_filter.rs) | 闭合步（Closed Step）阻塞上下文压缩触发、单份摘要材料、替换请求原子提交、`interactive` 空闲边界手动压缩（能力位、准入与配置冻结、在途互斥与 `operationId` 取消隔离、回调重入串行、滚动演进与分支安全点继承、已存候选五断点恢复与准备资源复核）、混合批与 `p1.` 页压缩冷开后续读及再授权、中断后摘要恢复续行、已压缩历史确定性召回与辅助合成五态恢复，以及版本化摘要系统 `recall` 过滤、旧摘要精确重放、版本矛盾 `corrupt-session`、未引用候选撤权跨历史/事实/冷开/委派中转零交付与仅预选技能正文展开 |
| [timeline_safe_points.rs](timeline_safe_points.rs)、[safe_point_fields.rs](safe_point_fields.rs)、[safe_point_pages.rs](safe_point_pages.rs)、[timeline_rewind.rs](timeline_rewind.rs)、[timeline_business.rs](timeline_business.rs)、[rewind_id.rs](rewind_id.rs)、[rewind_authority.rs](rewind_authority.rs)、[branch_admission.rs](branch_admission.rs)、[branch_cancel.rs](branch_cancel.rs)、[branch_interrupt.rs](branch_interrupt.rs)、[branch_history.rs](branch_history.rs)、[branch_view.rs](branch_view.rs)、[branch_artifact.rs](branch_artifact.rs)、[workflow_continuation.rs](workflow_continuation.rs)、[interrupt_in_turn_views.rs](interrupt_in_turn_views.rs) | 同文件分支时间线、`safe_points` 分页、`when_idle` 停稳等待、空闲原子 `rewind`、按分支隔离的输入/取消/历史读取（含 `p1.` 两道门顺序、零 `preparedRef` I/O 与兄弟 `producerCallRef` 损坏拒绝）、`workflow` 显式续行（`continue_workflow`），以及同轮打断的公开能力位与授权重入后 `rewind-busy` 优先于同分支 head 漂移 |
| [gateway_chat_wire.rs](gateway_chat_wire.rs) | 经公开 `AgentServer` 向本地网关发送真实 POST，验收精确路径、查询编码、租户头、单凭证头、`baseUrl` 后缀、重定向拒绝与 SSE 完成 |
| [real_provider.rs](real_provider.rs) | 可选的真实 Chat Completions 验收（S1–S6：续读、延迟工具、技能、手动压缩与召回、同轮打断、子对话附件交接）。未设置 `SOLARIS_REAL_PROVIDER` 时跳过且不联网；观察序列化请求正文，不记录请求头或凭证。S6 失败属已知披露缺口（delegation target discoverability），已登记为后续 change 候选，不视为适配缺陷 |
| [output_stream_limits.rs](output_stream_limits.rs)、[stream_error_frame.rs](stream_error_frame.rs)、[non_sse_response.rs](non_sse_response.rs)、[normalize_stop_tool_calls.rs](normalize_stop_tool_calls.rs)、[failure_diagnostics.rs](failure_diagnostics.rs)、[transport_diagnostics.rs](transport_diagnostics.rs) | Chat Completions 语义与传输流双字节上限（含同一 wire 名的两个目录别名各自使用自身 `streamByteLimit`）、流内 `error` 帧与 2xx 非 SSE 错误分类、普通 `stop` 携带完整工具调用归一化及上游诊断脱敏过滤 |
| [attempt_response_blocks.rs](attempt_response_blocks.rs)、[main_plain_response.rs](main_plain_response.rs)、[response_adoption.rs](response_adoption.rs)、[response_close_adoption.rs](response_close_adoption.rs)、[response_cache_producer.rs](response_cache_producer.rs)、[history_response_metadata.rs](history_response_metadata.rs)、[history_source_closure.rs](history_source_closure.rs)、[request_material_snapshot.rs](request_material_snapshot.rs)、[source_window_final.rs](source_window_final.rs) | 模型响应有序 `text`/`reasoning` blocks、去重 `responseRef` 采用与缓存继承、历史来源快照与派发前最终权限复核 |
| [modelobs.rs](modelobs.rs)、[direct_attempt_accounting.rs](direct_attempt_accounting.rs)、[request_attribution.rs](request_attribution.rs)、[request_budget_snapshot.rs](request_budget_snapshot.rs)、[skill_context_budget.rs](skill_context_budget.rs)、[session_context.rs](session_context.rs)、[session_response.rs](session_response.rs)、[session_usage.rs](session_usage.rs) | 流式增量与累计用量观察、请求三轴归属、`Session::context` 预算快照、技能快照正文计入同一发送投影（4096 窗口与约 25 KiB 正文超预算零发送、冷恢复沿用快照、已判定直接请求不因重新估值另开请求）、`Session::response` 完整响应读取与 `Session::usage` 多范围统计 |
| [session_activity.rs](session_activity.rs)、[session_tool_facts.rs](session_tool_facts.rs)、[session_tool_value.rs](session_tool_value.rs)、[workflow_fact_access.rs](workflow_fact_access.rs)、[undeclared_call_facts.rs](undeclared_call_facts.rs)、[session_watch_input.rs](session_watch_input.rs)、[session_watch_activity.rs](session_watch_activity.rs)、[session_watch_preview.rs](session_watch_preview.rs)、[watch_watermark.rs](watch_watermark.rs) | 会话 `activity` 快照、`tool_facts` / `read_tool_value` 分页与字节切片（含 `read_artifact` 第一道门冻结来源、`producerCallRef` 损坏拒绝与零 `preparedRef` I/O）、输入范围与会话范围的有界 `watch` 观察流（32 条 / 1 MiB 上限与流式预览） |
