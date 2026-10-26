# Rust / Python 对抗性审查（2026-10-26）

基线为 `accc107`。本轮按共享 OpenSpec 逐项对照 TypeScript，使用可控授权等待、模型流、进程关闭与日志提交边界复现偏差，再补测试修复。首次交付时的基础回归没有覆盖下列竞争路径，不能据此推导三种实现完全等价。

| 共享规格 | 发现与修复 | 回归证据 |
|---|---|---|
| session-service：当前授权 | generation 的创建、普通读取与执行检查遗漏默认 model；补齐锁定模型，保持 IAM 回调与 TypeScript 合同一致。 | Python `test_runtime_audit.py`；Rust `audit_runtime.rs` |
| session-service：恢复与原期限 | Python 关闭后仍复用旧 resume task；恢复内部处理到期又被自身 epoch 变化阻断。旧任务不再清除新句柄；一次恢复即可收尾旧输入并继续有效的交互或 loop。 | 两种语言的 lifecycle/runtime audit |
| session-service：停止与有限收尾 | Rust 取消已完成旧 turn 会向当前 worker 发送停止信号并重发模型；取消目标选择、停止提交和原 worker 取出改为同一锁边界。Python 空 turn ID 不再被解释成整体取消。 | Rust `cancelling_a_completed_old_turn_does_not_drop_the_current_stream`；Python `test_runtime_audit.py` |
| generation-channel：预算与完整结果 | Rust 默认 headroom 改为 TypeScript/Python 的 `max(1024, ceil(contextTokens × 5%))`；保留冻结请求、原额度与正常结束校验。 | Rust `audit_workflow.rs`；既有 runtime/recovery 测试 |
| workflow-channel：稳定调用与阶段推进 | 原生实现在授权等待前读取 active slot，之后可能并发创建两个调用。Rust 将 active/revision/settled 检查与提交合并，Python 在无 await 的提交边界复查；finish 后上下文失效，不能再创建孤立工作。 | 两种语言的 runtime/workflow audit；TypeScript `native-parity-audit.test.ts` |
| interactive-channel：队列与正文事件 | Rust 观察流用最新状态重建通知，可能跳过已提交消息；现于提交边界捕获视图、消息和 commitSeq，逐项重新授权交付。queued 纳入、停止回执也沿相同发布入口。原生输入的 accepted/queued/conversation/validating 阶段与 TypeScript 对齐。 | 两种语言的 events audit；既有 HTTP、快照与旧 turn 测试 |
| loop-channel：固定节拍与原子接纳 | ready loop 重复 resume 不再推进 nextAt；Rust timer 接纳、queued 纳入/到期、恢复启用与取消在锁内重查资格。到期收尾不清除授权阻塞；首次时间点溢出在接纳前拒绝。 | 两种语言的 runtime/lifecycle audit |
| tool-conversations：闭合前缀与来源 | 修复 note 插入导致摘要 source 起点偏移；原文与来源说明保留。receipt 必须匹配 conversation 和选区内 `(turnId, providerId)`，同 turn 后半段证据不会被登记为合法引用。 | Python `test_history_audit.py`；Rust `audit_history.rs`；TypeScript note 偏移回归 |
| tool-conversations：候选采用 | 补齐投影范围、notes 顺序与边界检查，收紧 Rust 五节结构解析；摘要不可重试错误或两次额度耗尽统一以 context-budget 收尾。 | 两种语言的 history/workflow audit；既有压缩在途、保存后恢复与取消测试 |
| 定义、工具与模型协议 | Python 暴露已有 `to_model` 能力并拒绝不支持的配置；generation 明确拒绝 tools 字段。对齐 usage 空对象、provider error 与无效 UTF-8 的协议处理。 | 两种语言的 definition audit；既有 schema/MCP/协议测试 |
| HTTP 与持久校验 | Python 按原始路径分段再严格解码，并校验可信认证主体；首事件前失权返回 JSON 错误，断连释放观察器。Python 持久不变量不再依赖会被 `-O` 移除的 assert。 | `test_http_audit.py`、`test_optimized_replay_audit.py`；Rust `audit_http.rs` |

其中 note 偏移和 finish 后仍可调用上下文是 TypeScript 也存在的共同问题，已同步修复并增加 TypeScript 回归，避免把旧实现的错误作为新语言合同。

验证结果：

- TypeScript：`npm test --prefix typescript`，182 项通过。
- Python：`python/.venv/bin/python -m pytest -q python/tests`，76 项通过。
- Rust：`cargo test --manifest-path rust/Cargo.toml --locked --all-features`，64 项通过；`cargo check --locked --examples` 通过。
- `openspec validate --all --strict --no-interactive`，7 项规格通过。

上述为本地受控故障与行为验证；没有扩大到真实 BYOK、IAM 或 Docker 运行验收。

单独记录的架构债务：Rust 的 `Stored::records()` 会深拷贝整个记录表，包含历史正文。本轮没有改动该读取接口；后续容量工作应独立量化读取放大，再决定如何缩小快照范围，不能混入这次语义修复。
