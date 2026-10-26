# 跨语言实施与验收

基线为 `9253eaf`（W-05），目录迁移提交为 `3731b8a`，原生 SDK 实现提交为 `7a9d851`。历史归档任务保留原记录；新增语言按共享 spec 验收，初始化 package/crate 或编译通过不代表整个 change 完成。

| Change / 共享合同 | TypeScript | Python | Rust |
|---|---|---|---|
| build-durable-generation / session-service、generation-channel | 179 项全量回归基线通过 | 已实现；回归通过 | 已实现；回归通过 |
| add-tool-workflows / workflow-channel、tool-conversations | 同上 | 已实现；回归通过 | 已实现；回归通过 |
| add-interactive-channel / interactive-channel | 同上 | 已实现；回归通过 | 已实现；回归通过 |
| add-loop-channel / loop-channel | 同上 | 已实现；回归通过 | 已实现；回归通过 |
| add-blocking-compaction / tool-conversations 增量 | 同上 | 已实现；回归通过 | 已实现；回归通过 |

每列完成须核对 SDK/HTTP、当前权限、持久接纳和原 ID 去重、冻结请求及原期限/额度恢复、取消与关闭竞争、工具结果未知及证据持久化、历史与工具配对、消息分页/SSE、预算与压缩采用。测试、示例和构建命令见各语言 README。

真实 BYOK 联调仅在 TypeScript 的限定 BigModel endpoint 通过。其他语言的受控模型、HTTP 和 MCP fixture 不应表述为真实 provider 联调。

## 本次验证（2026-10-26）

- TypeScript：`cd typescript && npm test`，179 项通过；SDK exports 自引用导入通过，`npm pack --dry-run` 包含可导入代码与类型声明。
- Python：`python/.venv/bin/python -m pytest -q python/tests`，45 项通过；受控 generation 示例通过；`uv build --project python --out-dir /tmp/solaris-python-dist` 成功生成 wheel/sdist。
- Rust：`cargo test --manifest-path rust/Cargo.toml --locked --all-features`，37 项通过；`cargo check --locked --examples` 与受控 generation 示例通过，MCP 为可选 feature。

Python 的 [运行时](../python/tests/test_runtime.py)、[停止/授权/恢复边界](../python/tests/test_boundaries.py)、[压缩恢复](../python/tests/test_compaction_recovery.py)、[读取快照](../python/tests/test_read_snapshot.py)、[HTTP/SSE](../python/tests/test_http.py)、[日志](../python/tests/test_journal.py)、[模型协议](../python/tests/test_protocol.py) 和 [MCP](../python/tests/test_mcp.py) 测试分别覆盖上述合同。

Rust 的 [运行时](../rust/tests/runtime.rs)、[压缩与工具恢复](../rust/tests/recovery.rs)、[读取快照](../rust/tests/read_snapshot.rs)、[HTTP/SSE](../rust/tests/http_sessions.rs)、[HTTP 错误](../rust/tests/http.rs)、[日志](../rust/tests/journal.rs)、[模型协议](../rust/tests/protocol.rs) 和 [MCP](../rust/tests/mcp.rs) 测试分别覆盖上述合同。

新增语言的 Dockerfile 提供部署配方，本次未构建或运行这两个镜像。验证范围不包含真实 provider、IAM 接入、跨语言数据卷互开或容量承诺。

## 后续对抗性审查

基于 `accc107` 的逐项审查发现了首次回归未覆盖的取消、恢复、workflow 并发、正文事件与摘要来源偏差，已修复并补齐回归。当前验证为 TypeScript 182 项、Python 76 项、Rust 64 项，7 项 OpenSpec 规格校验通过。具体问题、对应规格与测试见[审查记录](native-sdk-audit.md)。本轮按既有规格修正实现，不新增共享能力。
