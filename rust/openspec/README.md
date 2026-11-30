# Rust 实现规格（`rust/openspec/`）

本目录维护 Solaris Agent 在 Rust / Tokio 运行时下的实现约束规格与语言内部变更提案。

## 分层职责

| 层级 | 目录位置 | 职责范围 |
|---|---|---|
| 根规格层 | [`openspec/`](../../openspec/README.md) | 定义三语言共同的功能范围、公开 API 语义、数据 Schema 与可观察执行边界 |
| 语言实现层 | `rust/openspec/`（本目录） | 定义 Rust 特有的类型签名、所有权与锁边界、存储编码、特性开关（`mcp`）及模块落点，通过链接引用根规格而不复制共同行为条款 |

当语言层描述与根规格发生冲突时，始终以根规格为准并修正本层文档。凡涉及公开接口、共同 Schema、授权、停止或恢复语义的变更，必须先在根 `openspec/changes/` 立项并安排三语言同步验收；本目录的 `changes/` 仅记录只改变 Rust 内部结构或性能、不改变外部可观察语义的变更。

## 目录内容

- [specs/native-runtime/spec.md](specs/native-runtime/spec.md)：Rust 原生运行时规格，涵盖：
  - crate 根导出面（`src/lib.rs`）与内部 `pub(crate)` 模块隔离；
  - `AgentServer::close(&self)` 单飞共享引用关闭生命周期与 `std::fs::File::try_lock` 双粒度（`Volume`/`Session`）独占锁；
  - `SessionState` 短锁临界区与锁外异步宿主回调/模型流等待纪律；
  - JSONL `Journal` 的 `write_all` + `sync_all` 原子追加、响应正文去重编码与派生发布索引（`PerSessionDir` 默认 `<sid>/index/`、`Flat` 为 `<stem>.index/`）及按需水合（hydrate）；
  - 每通道 `implementationHash` 计算、会话绑定与显式 `rebind` / `recover`；
  - 受监督父子对话委派、调用期资格守卫（`Qualification`）、同树 `observe(wait=true)` 有向图防环与 `ask`/`send` 来源闭包；
  - Chat Completions 流式解码、语义与传输字节双上限、五项 Token 用量确认与表面纯函数投影；
  - 可选 `mcp` 特性开关（`rmcp` stdio 客户端）与 `.crate` 打包文件白名单边界。
- `changes/`：Rust 内部存储与诊断变更记录（`journal-publication`、`transport-attribution-diagnostics`）。

## 验证命令

运行时测试与打包边界验证命令见 [Rust 包 README](../README.md)：

```sh
cd rust && cargo test
cd rust && cargo test --features mcp
python3 rust/scripts/check-package.py
```
