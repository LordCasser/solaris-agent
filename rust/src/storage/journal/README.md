# `storage/journal/` — `Journal` 行编解码、冷重放与测试子模块（L2）

本目录承载 [../journal.rs](../journal.rs) 的内部子模块，将单行 JSONL 编解码/校验、冷重放/尾修/惰性前缀与派生发布以及单元测试解耦，保证生产代码职责清晰。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [codec.rs](codec.rs) | 单行 1 MiB 限制、变更批校验与合法 ID 规则、`encode_line`/`decode`、底层 `Sink` 写入抽象、`read_exact_at` 跨平台偏移读及物理批/编解码引用闭包提取 |
| [replay.rs](replay.rs) | `Journal` 冷加载与全量/区域重放、不完整尾行修复与截断、基于 `journal_index` 的惰性前缀装载与按需物化、以及派生索引阈值发布与崩溃测试 seam |
| [tests.rs](tests.rs) | `#[cfg(test)]` 单元测试套件：验证原子追加、故障熔断、撕裂尾行修复、惰性前缀回退与跨进程崩溃一致性 |
