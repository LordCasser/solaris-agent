## 1. Architecture review and shared contract

- [x] 1.1 完成架构评审并定案 **Option B（`TurnRecord.partialOutput`）**：严守 `conv:<cid>:msg:*` 仅承载模型可见规范历史，在 `conv:<cid>:turn:<turnId>` 上落盘展示专用有界 `partialOutput`，移除 `skip_specs: true`，补齐 `async-execution-engine@1.2.0` 与 `session-service@1.4.0` 根 delta 规格并通过 `openspec validate --all --strict`。

## 2. Four-language native SDK implementation (`v1.5.0`)

- [x] 2.1 **TypeScript (`typescript/`)**：在 L1 `src/records/partialOutput.ts` 实现 `PartialOutputBuffer` 与常量（`64 KiB` text / `32 KiB` reasoning / `64` blocks，严格前缀单调与 UTF-8/代理对安全），扩展 `TurnRecord` / `TurnResultView` / `src/index.ts` 导出；在 `AttemptObservation` / `sampling.ts` / `settle.ts` / `subtreeStop.ts` / `turnDriver.ts` 接入采集与取消/终止落盘；补齐 `test/v1-5-0-cancelled-turn-partial-output.test.ts` 全场景回归测试及模块 README。
- [x] 2.2 **Python (`python/`)**：在 L1 `src/solaris_agent/records/partial_output.py` 实现 `PartialOutputBuffer` 与常量并在包顶层导出常量；在 `sampling.py` / `settle.py` / `turn_driver.py` / `stop_settlement.py` 接入采集与取消/终止落盘，确保 `turns()` 深拷贝隔离返回；补齐 `tests/test_v1_5_0_cancelled_turn_partial_output.py` 全场景回归测试及模块 README。
- [x] 2.3 **Rust (`rust/`)**：在 L1 `src/records/partial_output.rs` 实现 `PartialOutputBuffer`、`PartialOutputBlock`、`TurnPartialOutput` 与常量并在 crate 根导出；在 `sampling.rs` / `turn_driver.rs` / `settle.rs` / `directive/stop.rs` 接入采集与取消/终止落盘；补齐 `tests/v1_5_0_cancelled_turn_partial_output.rs` 全场景回归测试（含 `Send` 与 `tokio::spawn` 证明）及模块 README。
- [x] 2.4 **Go (`go/`)**：在 L1 `internal/records/partial_output.go` 实现 `PartialOutputBuffer`、`PartialOutputBlock`、`TurnPartialOutput` 与常量，扩展 `records.TurnRecord` 并在根包 `definitions.go` 导出（更新 `export_audit_test.go`）；在 `sampling.go` / `settle.go` / `turn_driver.go` / `collaboration/cancel.go` 接入采集与取消/终止落盘；补齐 `v1_5_0_cancelled_turn_partial_output_test.go` 全场景 `-race` 回归测试及模块 README。

## 3. Adversarial review, version alignment, archive, and verification

- [x] 3.1 委派独立 `software-architect` 子代理对四语言实现与根规格开展跨语言对抗审查，清零全部 P0/P1/P2 发现并达到 `APPROVED (0 P0 / 0 P1 / 0 P2)`。
- [x] 3.2 同步合入根规格（`async-execution-engine@1.2.0`、`session-service@1.4.0`），将根基线与四语言包/锁文件/双语 README/`CHANGELOG.md`/`docs/implementation-matrix.md` 对齐至 **`1.5.0`**，并归档本 change。
- [x] 3.3 全量运行四语言测试套件、源码外消费包校验（TS `npm run test:package`、Python `check-package.py` & `--mcp` + `uv lock --check`、Rust `check-package.py` + 清理 `rust/target/`、Go `check-package.py --mcp` + Linux/Windows 交叉编译）、`scripts/check-release.py --tag v1.5.0` 与五目录 `openspec validate --all --strict`。
