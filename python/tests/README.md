# `tests/` — Python 测试套件

本目录包含 `solaris-agent` Python 包的单元测试、跨模块契约测试、对抗性边界测试与真实子进程 `SIGKILL` 崩溃恢复测试，基于 `pytest` 构建。

## 运行方式

```sh
cd python
.venv/bin/python -m pytest -q tests
```

若需单独运行某一个测试文件：

```sh
cd python
.venv/bin/python -m pytest -q tests/test_<name>.py
```

测试默认通过注入可控的内存模型协议与可注入虚拟时钟（`use_clock`）运行，不依赖外部网络或真实 LLM 密钥。`test_real_provider.py` 是例外：仅当 `SOLARIS_REAL_PROVIDER` 非空时才连接真实 Chat Completions 网关，否则整文件跳过。

## 测试文件分类索引

### 1. 基础骨架、声明校验与服务管理

| 文件 | 覆盖范围 |
|---|---|
| [test_skeleton.py](test_skeleton.py) | 包根 `__all__` 导出面、基础通道声明与最小装配检查 |
| [test_public_surface.py](test_public_surface.py) | 验证 `Session`、`Submission`、`WorkflowContext` 公开方法与单下划线内部方法的严格隔离 |
| [test_assembly_freeze.py](test_assembly_freeze.py) | 验证通道、工具、采样与限额声明在装配后深拷贝冻结，宿主修改外部字典/列表不影响运行时 |
| [test_prompt_assets.py](test_prompt_assets.py) | 验证内置提示词资产（`baseline.md`、`guard.md`、`summary.md`）加载及文件缺失时的失败边界 |
| [test_provider_baseurl.py](test_provider_baseurl.py) | Provider `baseUrl` 严格 HTTP/HTTPS URL 格式校验与非法字符拒绝 |
| [test_provider_gateway.py](test_provider_gateway.py) | Provider 网关地址、UTF-8 查询、自定义认证头和静态头校验，覆盖深拷贝、结构化错误及装配拒绝的副作用检查 |
| [test_session_management.py](test_session_management.py) | `create_session`（含 `metadata`）、`open_session`、`list_sessions` 分页授权过滤与静止会话 `delete_session` |
| [test_session_rebind.py](test_session_rebind.py) | 每通道 `implementationHash` 稳定性、实现漂移阻断恢复以及 `interactive` 空闲边界显式 `rebind` |
| [test_gateway_binding.py](test_gateway_binding.py) | 公开 SDK 冷打开和显式恢复中的主模型、命名配置及委派目标网关漂移，验证 409 且零派发、同引用密钥轮换可恢复、传统 Provider 指纹保持 |
| [test_model_binding_hash.py](test_model_binding_hash.py)、[test_model_binding_recover.py](test_model_binding_recover.py) | 验证冻结路由指纹、旧式地址与认证引用发生变化时的冷恢复门，以及停止、期限和凭证轮换 |
| [test_model_route.py](test_model_route.py) | 验证跨 Provider 选择使用对应授权、凭证和派发，当前执行权限被撤销时零发送 |
| [test_skill_context_budget.py](test_skill_context_budget.py) | 验证选中技能正文计入冻结估值，超限时零发送或按原机会压缩，以及恢复使用原技能快照 |

### 2. 存储、卷锁、响应去重与派生读索引

| 文件 | 覆盖范围 |
|---|---|
| [test_volume_lock.py](test_volume_lock.py)、[test_recovery.py](test_recovery.py)、[test_recover_failure_replay.py](test_recover_failure_replay.py)、[test_p0_regressions.py](test_p0_regressions.py)、[test_p1_fixes.py](test_p1_fixes.py)、[test_p0b.py](test_p0b.py)、[test_p1b.py](test_p1b.py)、[test_p0c.py](test_p0c.py) | 数据卷 OS 锁（同目录第二服务 `409`、`close` 后重开、子进程活锁拒绝与强杀后重开；非 Windows 上 stub `msvcrt` 与缺 `fcntl` 仍可导入）、JSONL 冷重放、残缺尾行修复与完整尾批保留、中间坏行 `corrupt-session` 拒绝、卷锁不随 GC 释放与两阶段显式 `recover` |
| [test_journal_read_index.py](test_journal_read_index.py)、[test_journal_snapshot.py](test_journal_snapshot.py)、[test_journal_versions.py](test_journal_versions.py)、[test_snapshot_key_identity.py](test_snapshot_key_identity.py) | Journal 内存已解析版本索引、`snapshot(seqs, until_seq)` 与 `versions(id)` 的一致性与副本隔离 |
| [test_journal_hydrate.py](test_journal_hydrate.py)、[test_rewind_publication.py](test_rewind_publication.py)、[test_journal_index_io.py](test_journal_index_io.py) | `<stem>.index/` 派生读索引发布、`loop`/`generation` 冷打开按需水合（hydrate）、失配整体回退、`rewind` 同代强制发布，以及索引二进制区间读与 Windows 形态下省略目录 fsync |
| [test_response_codec.py](test_response_codec.py)、[test_response_payload_codec.py](test_response_payload_codec.py)、[test_response_message_codec.py](test_response_message_codec.py)、[test_response_terminal_codec.py](test_response_terminal_codec.py)、[test_response_cache_codec.py](test_response_cache_codec.py)、[test_response_cache_producer.py](test_response_cache_producer.py)、[test_response_adoption.py](test_response_adoption.py)、[test_response_main_plain.py](test_response_main_plain.py)、[test_response_json_identity.py](test_response_json_identity.py)、[test_round_response_handoff.py](test_round_response_handoff.py) | 模型响应 `blocks` 内联与 `.artifacts/<sha256>.json` 去重编码、消息/终态/冻结请求/workflow 直接请求缓存的 `responseRef` 引用还原与损坏检测 |

### 3. 三态授权、配置选择与输入查询

| 文件 | 覆盖范围 |
|---|---|
| [test_auth_surface.py](test_auth_surface.py)、[test_dispatch_material_window.py](test_dispatch_material_window.py)、[test_blocked_resume.py](test_blocked_resume.py) | 全入口三态授权（`True`/`False`/未知）、新输入统一前置 `submit` 门、派发前最终材料复核与 `blocked` 检查点显式恢复 |
| [test_session_configuration.py](test_session_configuration.py)、[test_admission_configuration.py](test_admission_configuration.py)、[test_configuration_tool_intersection.py](test_configuration_tool_intersection.py)、[test_skills.py](test_skills.py)、[test_knowledge_prefix_sources.py](test_knowledge_prefix_sources.py) | `channel.configuration` 候选集声明、`configure` 显式层替换、输入接纳时 `selection` 与 `skill:<id>` 冻结及技能目录安全校验 |
| [test_discover_load_skills.py](test_discover_load_skills.py) | 按需技能发现（对齐 TS 已验收用例面）：`discoverableSkills` 声明与扫描拒绝、knowledge 与发现的并集快照与公开面隐藏、输入冻结两份选择、小目录列全+精确 `load_skill`、大目录 `search_skills` 先搜后加载（同批猜测不可、空命中清空）、8192 字节回执边界、拒绝/未知 ID 同一授权结果与零部分视图、冷开保留快照与损坏目录不修复、压缩替换继承 search 模式、失权零交付不改写旧回执、generation 无技能工具与保留名拒绝；恢复段覆盖已提交搜索/加载证据只按原 callRef 补一次配对（搜索写回 `skillHits`、加载只留 `{id,body}`）、无证据按结果未知收束零采样零重扫零读快照、到期保留 deadline 码、历史同名普通工具不走系统身份、技能屏障与 unsafe 组的停止形状、重绑与只读查询零重扫零采样 |
| [test_session_find_input.py](test_session_find_input.py)、[test_session_list_inputs.py](test_session_list_inputs.py)、[test_request_id_length.py](test_request_id_length.py)、[test_request_id_admission.py](test_request_id_admission.py) | `requestId` 长度边界（1..128）、单条与分页输入查询、跨分支可见性及原始输入材料来源授权 |
| [test_submitter_admission.py](test_submitter_admission.py)、[test_submitter_turn_slot.py](test_submitter_turn_slot.py) | interactive `followUp` 可信 `submitter` 的形状、能力、授权快照、同批私有绑定、重试冲突、重入与冷打开保留；公开视图与模型请求不含该字段。不同 `requestId` 在 staging 时钟内重入时只保留内层一个 running turn，外层改为 queued |

### 4. 四类通道执行、队列控制与停止优先级

| 文件 | 覆盖范围 |
|---|---|
| [test_generation.py](test_generation.py)、[test_generation_reauthorize.py](test_generation_reauthorize.py) | `generation` 单次生成、唯一输入约束、`read_output` 校验及 `pending` attempt 登记后二次 `execute` 复核 |
| [test_cancel.py](test_cancel.py)、[test_cancel_queue_order.py](test_cancel_queue_order.py)、[test_cancel_sibling_isolation.py](test_cancel_sibling_isolation.py)、[test_s1.py](test_s1.py)、[test_s2.py](test_s2.py)、[test_interrupt_admission.py](test_interrupt_admission.py)、[test_parallel_attempt_stop.py](test_parallel_attempt_stop.py)、[test_local_cancel_late_tool.py](test_local_cancel_late_tool.py) | 取消决定优先、`turn` 级与会话级取消、`queue`（`discard`/`preserve`）策略、`interrupt_and_send` 原子停止当前轮并入队新输入 |
| [test_interactive.py](test_interactive.py)、[test_queue_expiry.py](test_queue_expiry.py)、[test_stop_explanation.py](test_stop_explanation.py)、[test_stop_note_sources.py](test_stop_note_sources.py) | `interactive` 多轮对话、FIFO 队列容量与过期队首丢弃、紧邻已取消 `Turn` 的系统停止说明投影与来源还原 |
| [test_interrupt_milestone.py](test_interrupt_milestone.py) | 通过公开 SDK 对拍存活子调查、已计量的旧采样、固定消息页与冷恢复；wheel 消费复用此测试 |
| [test_interrupt_in_turn.py](test_interrupt_in_turn.py) | 精确主 answer 打断、生效批、排空与迟到输出隔离、共享限额及真实 JSONL 前缀恢复；`test_interactive.py` 另用子进程在七处硬退出后重开 |
| [test_steer_admission.py](test_steer_admission.py)、[test_steer_consumption.py](test_steer_consumption.py)、[test_steer_terminal.py](test_steer_terminal.py) | `steer` 同轮补充接纳、主步边界认领（收紧 `deadlineAt`）以及未认领即遇 `Turn` 终态时自动退回 `next-turn` 队列 |
| [test_workflow.py](test_workflow.py)、[test_direct_request_uniqueness.py](test_direct_request_uniqueness.py)、[test_direct_attempt_accounting.py](test_direct_attempt_accounting.py)、[test_workflow_deadline.py](test_workflow_deadline.py)、[test_workflow_phase_gate.py](test_workflow_phase_gate.py)、[test_workflow_invocation.py](test_workflow_invocation.py)、[test_workflow_closed_pending.py](test_workflow_closed_pending.py)、[test_parallel_investigations.py](test_parallel_investigations.py)、[test_progress_declaration.py](test_progress_declaration.py)、[test_progress_initial.py](test_progress_initial.py)、[test_progress_save.py](test_progress_save.py)、[test_read_output_state.py](test_read_output_state.py)、[test_checkpoint_input_ref.py](test_checkpoint_input_ref.py)、[test_investigation_recovery_budget.py](test_investigation_recovery_budget.py)、[test_investigation_deferred_message.py](test_investigation_deferred_message.py)、[test_response_correction_workflow.py](test_response_correction_workflow.py) | `workflow` 阶段检查点推进、直接请求同 `key` 在途唯一、通道级 `timeoutMs`、同步 `progress(checkpoint)` 求值、同阶段多 `key` 并行调查、调用期撤销门与遗漏 `end` 纠正 |
| [test_loop.py](test_loop.py)、[test_loop_stop_before_first.py](test_loop_stop_before_first.py)、[test_loop_admission_reentry.py](test_loop_admission_reentry.py)、[test_loop_next_birth.py](test_loop_next_birth.py) | `loop` 固定节拍计算、漏点跳过、轮次独立上下文、`session` vs `current-turn` 双粒度取消与首次接纳前停止 |

### 5. 工具执行、MCP、受监督委派与同树通信

| 文件 | 覆盖范围 |
|---|---|
| [test_tools.py](test_tools.py)、[test_tool_declaration_layers.py](test_tool_declaration_layers.py)、[test_tool_context.py](test_tool_context.py)、[test_tool_replay_tier.py](test_tool_replay_tier.py)、[test_tool_concurrency_limit.py](test_tool_concurrency_limit.py)、[test_parallel_tools.py](test_parallel_tools.py)、[test_tool_response_message.py](test_tool_response_message.py)、[test_tool_failure_receipt.py](test_tool_failure_receipt.py)、[test_tool_error_details.py](test_tool_error_details.py)、[test_stop_with_tool_calls.py](test_stop_with_tool_calls.py)、[test_arguments_marker_shape.py](test_arguments_marker_shape.py) | 工具三级过滤、`safe`/`unsafe` 重放登记时机、串行与按 `maxConcurrentTools` 分组并发执行、大参数与证据附件、`read_artifact` 及 `end` 独占批次 |
| [test_hand_off_artifacts.py](test_hand_off_artifacts.py) | 同树 send 的原生产者谱系、单批接纳和消费、多跳交接、分支与输入隔离、双读门、撤权与冷恢复。 |
| [test_artifact_continuation.py](test_artifact_continuation.py) | 截断成功回执的续读协议：`p1.` 定位符推导与确定性、`continuation` 与 `producerCallRef` 的严格持久形状校验、两种 `kind` 的逐字节标记断言（多字节/引号/反斜线/BOM 边界、offset=前缀字节数、总长 ≤8192）、展示字节复用证据附件或按摘要另存、`to_model` 恰一次求值、回执与 `call:` 记录同批提交、成功页按 `nextOffset` 重组目标字节、同批前项可读、授权后文件缺失或长度不符为 `artifact-unavailable`，以及放得下/失败回执回归 |
| [test_mcp_tools.py](test_mcp_tools.py) | stdio `McpToolSource` 连接握手、Schema 子集校验、工具调用与 `refresh_mcp_tools` 热刷新；`search_skills`/`load_skill` 保留名（含前缀映射）在发现关闭时同样拒绝装配与刷新，失败刷新保留旧工具面与实现哈希 |
| [test_mcp_submitter_attestation.py](test_mcp_submitter_attestation.py) | MCP 提交者断言的声明冻结、缺身份与签发失败零出站、签发后的期限门、`_meta` 扩展键、结果投影与默认 wire |
| [test_submitter_mcp_stdio.py](test_submitter_mcp_stdio.py) | 同一 interactive 会话 A/B `followUp` 经真实 stdio fixture 登记两笔；模型请求与投影不含提交者或断言；缺提交者或参数签错时零追加。未安装可选 `mcp` 时跳过 |
| [test_submitter_mcp_recovery.py](test_submitter_mcp_recovery.py) | 受保护 stdio `register` 已提交后丢失成功回执：冷恢复把 A 收成 `result-unknown` 且不重签发、不重派发；随后的 B 用自己的身份再登记一行。未安装可选 `mcp` 时跳过 |
| [test_delegation.py](test_delegation.py)、[test_delegation_birth_tools.py](test_delegation_birth_tools.py)、[test_child_recovery_edges.py](test_child_recovery_edges.py)、[test_recovery_child_preflight.py](test_recovery_child_preflight.py)、[test_response_correction_child.py](test_response_correction_child.py)、[test_tree_limits.py](test_tree_limits.py)、[test_conversation_model_quota.py](test_conversation_model_quota.py)、[test_wait_graph_release.py](test_wait_graph_release.py)、[test_observe_message_wake.py](test_observe_message_wake.py)、[test_send_source_closure.py](test_send_source_closure.py)、[test_send_material_sources.py](test_send_material_sources.py)、[test_ask_material_snapshot.py](test_ask_material_snapshot.py)、[test_ask_turn_quota.py](test_ask_turn_quota.py)、[test_ask_deadline_attempt.py](test_ask_deadline_attempt.py)、[test_child_skill_snapshot.py](test_child_skill_snapshot.py) | 受监督子对话创建（`birthTools` 冻结、代数与容量上限）、输入树共享配额与单对话模型配额、`observe(wait=true)` 有向图防死锁与消息唤醒、`ask`/`send` 材料来源闭包 |

### 6. 上下文压缩、时间线分支、模型协议与表面观测

| 文件 | 覆盖范围 |
|---|---|
| [test_manual_idle_compaction.py](test_manual_idle_compaction.py) | 空闲手动压缩的互斥、操作归属、取消与下一输入、五个恢复断点，以及摘要发送和采用时对来源与具体 prepared 资源的再次授权 |
| [test_compaction_rules.py](test_compaction_rules.py)、[test_compaction_trigger.py](test_compaction_trigger.py)、[test_step_closure.py](test_step_closure.py)、[test_summary_material.py](test_summary_material.py)、[test_summary_scope.py](test_summary_scope.py)、[test_summary_continuation.py](test_summary_continuation.py)、[test_summary_continuation_child.py](test_summary_continuation_child.py)、[test_summary_resume.py](test_summary_resume.py)、[test_summary_recall_filter.py](test_summary_recall_filter.py) | 闭合步（Closed Step）识别、阻塞上下文压缩触发、五节摘要结构校验、替换请求原子提交与中断后摘要恢复续行。摘要过滤版本 1 去掉同批系统 `recall` 对并保留普通工具；旧摘要精确重放；撤掉未引用候选后历史、事实、冷打开和中转都不交付 |
| [test_timeline_records.py](test_timeline_records.py)、[test_timeline_commands.py](test_timeline_commands.py)、[test_timeline_business.py](test_timeline_business.py)、[test_safe_points_fields.py](test_safe_points_fields.py)、[test_safe_point_pages.py](test_safe_point_pages.py)、[test_rewind_id.py](test_rewind_id.py)、[test_rewind_authority.py](test_rewind_authority.py)、[test_branch_admission.py](test_branch_admission.py)、[test_branch_cancel.py](test_branch_cancel.py)、[test_branch_interrupt.py](test_branch_interrupt.py)、[test_branch_history.py](test_branch_history.py)、[test_branch_view.py](test_branch_view.py)、[test_branch_artifact.py](test_branch_artifact.py)、[test_workflow_continuation.py](test_workflow_continuation.py) | 同文件分支时间线、`safe_points` 分页、`when_idle` 停稳等待、空闲原子 `rewind`、按分支隔离的输入/取消/历史读取、兄弟分支上不可寻址的 `p1.` 续读，及 `workflow` 显式续行（`continue_workflow`） |
| [test_output_stream_limits.py](test_output_stream_limits.py)、[test_stream_error_frame.py](test_stream_error_frame.py)、[test_non_sse_response.py](test_non_sse_response.py)、[test_missing_transport_dependency.py](test_missing_transport_dependency.py)、[test_failure_diagnostics.py](test_failure_diagnostics.py)、[test_transport_diagnostics.py](test_transport_diagnostics.py)、[test_retryable_table.py](test_retryable_table.py) | Chat Completions 语义与传输流双字节上限（同一 Provider 下共用 wire 名时按完整目录 key 取各自上限）、流内 `error` 帧与 2xx 非 SSE 错误分类、缺失 `aiohttp` 诊断及上游诊断脱敏过滤 |
| [test_gateway_chat_wire.py](test_gateway_chat_wire.py) | 经 `create_agent_server` 的内置协议向回环 SSE 网关发送一次真实 POST，验证精确路径、UTF-8 query 解码、租户头、唯一的自定义原值认证头、模型与采样上限及正常输出。缺少可选 `aiohttp` 时跳过 |
| [test_real_provider.py](test_real_provider.py) | 真实模型验收（默认跳过）：可读续读、延迟工具发现、技能加载、手动压缩后召回、同轮打断、同树附件交接。需要 `SOLARIS_REAL_PROVIDER` 与端点、模型环境变量；不改模型可见的 SDK 文案。S6 失败属已知披露缺口（delegation target discoverability），已登记为后续 change 候选，不视为适配缺陷 |
| [test_attempt_final_fields.py](test_attempt_final_fields.py)、[test_attempt_failed_usage.py](test_attempt_failed_usage.py)、[test_attempt_response_blocks.py](test_attempt_response_blocks.py)、[test_stopped_attempt_usage.py](test_stopped_attempt_usage.py)、[test_request_attribution.py](test_request_attribution.py)、[test_request_budget_snapshot.py](test_request_budget_snapshot.py)、[test_session_context.py](test_session_context.py)、[test_session_response.py](test_session_response.py)、[test_response_view.py](test_response_view.py)、[test_session_usage.py](test_session_usage.py)、[test_surface_projections.py](test_surface_projections.py)、[test_surface_message_page.py](test_surface_message_page.py)、[test_history_source_closure.py](test_history_source_closure.py)、[test_request_material_snapshot.py](test_request_material_snapshot.py)、[test_read_sources_snapshot.py](test_read_sources_snapshot.py)、[test_source_window_final.py](test_source_window_final.py) | 流式增量与累计用量观察、请求三轴归属、`Session.context` 预算快照、`Session.response` 完整响应读取与 `Session.usage` 多范围统计 |
| [test_session_activity.py](test_session_activity.py)、[test_tool_activity_liveness.py](test_tool_activity_liveness.py)、[test_tool_event_projection.py](test_tool_event_projection.py)、[test_session_tool_facts.py](test_session_tool_facts.py)、[test_session_tool_value.py](test_session_tool_value.py)、[test_undeclared_call_facts.py](test_undeclared_call_facts.py)、[test_session_watch_inputs.py](test_session_watch_inputs.py)、[test_session_watch_messages.py](test_session_watch_messages.py)、[test_session_watch_activity.py](test_session_watch_activity.py)、[test_session_watch_tools.py](test_session_watch_tools.py)、[test_watch_preview.py](test_watch_preview.py)、[test_watch_resubscribe.py](test_watch_resubscribe.py) | 会话 `activity` 快照、`tool_facts` / `read_tool_value` 分页与字节切片、输入范围与会话范围的有界 `watch` 观察流（32 条 / 1 MiB 上限与流式预览） |
