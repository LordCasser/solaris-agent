# `storage/journal/` — `Journal` 行编解码、冷重放与测试子模块（L2）

本目录承载 [../journal.rs](../journal.rs) 的内部子模块，将单行 JSONL 编解码/校验、冷重放/尾修/惰性前缀与派生发布以及单元测试解耦，保证生产代码职责清晰。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [codec.rs](codec.rs) | 单行 1 MiB 限制、变更批校验与合法 ID 规则、`encode_line`/`decode`、底层 `Sink` 写入抽象、v6 首行资格判断 `fast_eligible_first_line` 及 v6 响应编解码引用闭包提取 `collect_codec_refs` |
| [replay.rs](replay.rs) | 零整文件读入的 64 KiB 分块流式冷/尾重放（含预水合 `resultBody.artifactRef`、`estimatedInputTokens` 与 `modelBindingHash` 捕获）、不完整尾行修复与截断、真暖前缀（仅加载 v8 `g/<gen>.idx` + 尾部与有界工作集）、钉死 `(File, snapshot_limit_offset)` 只读快照与 1 次 `GenerationMissing` 重试、浅水合 `read_request_result` 与按需单行 SHA-256 核验 `read_record_at_seq`（中段日志篡改即报 `503 corrupt-session`，完好日志遇暖索引 `value_digest` 漂移自动触发 `fallback_to_dense()` 密重放并在可写 `close()` 时自愈；零 `panic!`、零 `UnsafeCell` UB），以及派生索引发布与崩溃测试 seam |
| [tests.rs](tests.rs) | `#[cfg(test)]` 单元测试套件：验证原子追加、故障熔断、撕裂尾行修复、惰性前缀回退、中段篡改 `503 corrupt-session` 与跨进程崩溃一致性 |
