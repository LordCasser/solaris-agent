# `tests/` 测试套件

基于 `pytest` 的单元、契约、对抗回归与真实子进程 `SIGKILL` 故障恢复测试套件。

## 运行方式

```sh
cd python
.venv/bin/python -m pytest -q tests
```

## 文件说明

- `helpers.py`：共享 `MockProtocol` 与 `DEFAULT_PROVIDER` 测试夹具。
- `test_v0_7_0_storage_layout_and_session_locks.py`：`v0.7.0` 完整验收与对抗回归套件，覆盖包根导出 `StorageOptions`、默认中性 `.lock` + 内聚 `'per-session-dir'` 布局与统一 `artifacts/` + 显式 `manifest.session.sessionId`、自定义 `sessions_dir`（`""` 与嵌套）/`lock_file`/`journal_file` 与 `'flat'` 兼容布局、同步零触盘非法 `storage` 配置校验矩阵（含 UTF-8 字节长度上限、大小写不敏感保留名/复合后缀/SQLite sidecar、Windows 保留设备名/非法字符、C0/DEL/C1 控制字符、`sessions_dir=""` 根锁与 `sessionId` 形状防冲突及重复 snake/camel 拼写拒绝）、启动期 `409 storage-layout-mismatch` 错配探测与释锁、大小写不敏感文件系统活跃/已关闭别名防护（`409`/`404`）、未打开崩溃活跃会话 `delete_session` 拒绝（`409 session-busy`）与 `open → recover → close → delete` 闭环、`Journal(..., read_only=True)` 零副作用快照、POSIX 过期 inode 防脑裂与禁止解锁后删除原锁路径、真实 `subprocess.Popen` 多进程 `lock_scope="session"` 并发与同会话 `409 session-already-open` 拦截、不存在会话 `404` 零孤儿目录/锁、跨进程活跃源会话历史 `point_id` 无锁 `fork_session` 与残尾零截断、跨 `await` 重验、持锁原子 `delete_session` + 同 ID 重建、`SIGKILL` 锁回收、符号链接别名争用、Schema 槽位必选附件校验与 opaque payload 零误报、单飞 `Session.close()`/`AgentServer.close()` 及失败路径零锁泄漏验证。
- `test_v0_6_0_settle_gate_task_board_and_fork.py`：`v0.6.0` 完整功能与对抗回归套件，覆盖包根导出 `DefaultProtocol`、全模式 `onBeforeSettle` + `ctx.probe()` 轮内自检弹回（零伪造 `user`、零提前唤醒 `observe(wait=True)`）、`normalizedOutput` 字符串/对象冷重放兼容、`Directive` `settlePolicy` 预设与 `preset=None` 停用、`Paused(host_pause)` + `pauseNote`、`[P2-1]` `strict` 无重调恢复、`[P2-R2-1]` 取消清理 `pauseNote` 与 `conversation_state` 观察推送、`[P1-3]` `turnDurationMs` 超时立即中止 `ctx.signal` 与在途 `probe()`、渐进式 `TaskBoard`（禁用零开销与 `[P2-2]` 非空 `initial_tasks` 400 拦截、`initial + stale` 合并通知、零槽位并批、100% KV 前缀稳定、`requireCleanOnSettle`、`compact()` 恢复、`WatchStream` `task_board` 事件、`rewind` 分支回退、`tree | ancestors | self` 拓扑可见性与 `conversation_observe` 零采样摘要）、`[P0-1]` Anthropic Extended Thinking 与 Breakpoint #3 保护、四回调 `conversation_metadata` 对齐、`[P1-1]` `resolve_spawn_metadata` 并发预占防竞态与取消防孤儿守卫，以及 `[P1-2]` `fork_session` 静默性校验、活跃会话历史安全点分叉、回退死分支与无关 `<sha256>` 产物过滤及冷重放独立演进。
- `test_v0_5_0_protocols_multimodal_and_watch.py`：`v0.5.0` 端到端与 Round-2 对抗回归套件，覆盖 `ChatCompletions` 工具含图回执原位占位无伪造 `user`、`OpenAIResponses` 与 `AnthropicMessages` 真实本地 SSE 流（无状态 `encrypted_content`、`messages[0].role == "user"` 兜底、四断点 `cache_control`、含 `max` 的统一 `thinking.budget_tokens` 钳位、三场景尾部无签名 `assistant` 自动省略 `thinking` 与后续真实 `user` 恢复、严格非空同源签名校验、五维/总量 `Usage` 归一化）、多模态唯一规范形态与 `0x0` 尺寸拒绝、`> 8 KiB` `.bin` 落盘、有界 `to_model_parts`、`watch` 12 类全事件族与 `503 slow-observer(lastCommitSeq)`、`conversation_spawn` 阻断伪造 `metadata` 并只读继承父宿主 `metadata`、`allowAskUser` 单调守卫、`post_event` 统一回执、`artifactRefs` 校验/交接读取与 `wake="never"` 不误唤醒 `observe(wait=True)`、`compact(focus=...)` 抢占与 `4096` 紧凑预算锚定以及 `VolumeLock` `CLOEXEC` 存活子进程句柄隔离。
- `test_layer_1_conversation_core.py`：Layer 1 统一 Profile、`birthTools` 交集、`maxActiveChildren`、`strict` 合成纠偏、`stop: "length"`、`reparent` 单调深度、`implementationHash`/`rebind` CAS/`delete_session`、安全点分页与 `rewind` CAS/幂等、三维配额、Layer 4a/4b 提示词门控与延迟发现。
- `test_layer_2_scheduler_and_directives.py`：Layer 2 五车道重叠调度、零 Schema 污染、`tool_scheduling_results` 历史保留、`followUp` 跨轮隔离、并发相同 `requestId` 单飞原子提交、`interrupt(cancel_running_tools=True)` 全车道无死锁取消、`Paused -> cancel()` 与漂移会话通用取消。
- `test_layer_3_sideband_and_collaboration.py`：Layer 3 `sideband`/`probe` 100% KV 前缀一致性、`toolChoice` 空工具省略、`conversation_ask` 只读已关闭子对话、`conversation_send` 收件箱唤醒、`read_artifact` 归属隔离与 3 节点 `DependencyWaitGraph` 死锁检测。
- `test_layer_4_selective_compaction.py`：Layer 4 双代选择性压缩（`u_<N>` / `c_<N>` 命名空间隔离、零中间 `role: "system"`）、物理序 `recall_context` 0 调用原文快速返回、分支 `rewind` 视图继承、后台故障隔离与阻塞压缩优雅降级。
- `test_layer_5_hitl_interactions.py`：Layer 5 同步 `on_interaction` 决议、`ask_user` 零槽位并发与暂停 `turnDurationMs`、超时默认降级、`tool_approval` 槽位释放与无过早 `queued` ACK、Profile 级审批继承与单批原子 `cancel()`。
- `test_crash_recovery_sigkill.py`：真实操作系统 `os.kill(pid, signal.SIGKILL)` 子进程崩溃恢复测试。
- `test_carbon_r1_regressions.py`：独立审查 Round-1 对抗性回归套件。
- `test_provider_wire_and_lock.py`：`VolumeLock` 卷争用与 `ChatCompletions._wire_input` 合成消息/协议字段编码验证。
- `test_journal_*.py`、`test_timeline_records.py`、`test_model_binding_hash.py`、`test_non_sse_response.py`、`test_response_*_codec.py`：底层存储、二进制派生索引、时间线记录、SSE 容错与响应正文去重编解码单元测试。
