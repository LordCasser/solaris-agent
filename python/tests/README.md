# `tests/` 测试套件

基于 `pytest` 的单元、契约、对抗回归与真实子进程 `SIGKILL` 故障恢复测试套件。

## 运行方式

```sh
cd python
.venv/bin/python -m pytest -q tests
```

## 文件说明

- `helpers.py`：共享 `MockProtocol` 与 `DEFAULT_PROVIDER` 测试夹具。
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
