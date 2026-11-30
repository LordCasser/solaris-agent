# `scripts/` — Rust Crate 打包产物与独立消费检查

本目录存放发布前的 `.crate` 产物自检脚本，用于在**脱离仓库源码树的独立临时目录**中解压并消费 `cargo package` 生成的实际分发归档，验证 `solaris-agent` Rust crate 的文件白名单、内嵌提示词资产、Cargo 元数据完整性与外部消费闭环。本目录不随 crate 分发（`Cargo.toml` 的 `include` 白名单不包含 `scripts/`）。

## 运行方式

需确保 `cargo` 与 `python3`（仅使用标准库）在 `PATH` 中可用：

```sh
python3 rust/scripts/check-package.py
```

脚本全程在 `tempfile.mkdtemp()` 创建的临时目录中工作，不污染仓库内的 `rust/target/` 或 `Cargo.lock`，并在退出前自动清理临时构建产物。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [check-package.py](check-package.py) | 执行 4 项打包验收：(1) 在独立临时 `CARGO_TARGET_DIR` 中运行 `cargo package --locked --allow-dirty`；(2) 核验 `.crate` 仅含 `Cargo.toml` 白名单条目、包含全部 8 份 `src/core/prompts/**.md` 资产且 `LICENSE` 与源码一致；(3) 核验 `cargo metadata --offline` 发布元数据；(4) 在独立目录构建 consumer crate，仅通过 `solaris_agent` 根导出跑通 Layers 1–5 + v0.6.0 + v0.7.0（`DefaultProtocol`、`define_tool`、`define_profile` 严格输出与 `on_before_settle`、`TaskBoardConfig` + `initial_tasks`、`ask_user`、`probe()`、`fork_session`、默认中性 `.lock` 与 `PerSessionDir` 布局验证、`StorageOptions` + `StorageLockScope::Session` 多服务并发与同会话 `409 session-already-open` 互斥、关闭后冷重开及原 `requestId` 零模型调用幂等重放） |
| `README.md` | 本目录打包验证流程与脚本说明 |
