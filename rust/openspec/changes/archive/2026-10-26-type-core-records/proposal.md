# 模型 attempt 记录闭环类型化

## Why

模型 attempt 的登记、累计 usage、重试和结果采用集中在同一采样循环，却通过动态字段判断 error/result 及其错误字段。该闭环同时服务 generation、workflow 请求、conversation 和摘要，适合用最小的 Rust 类型替换实际分支。

## What Changes

引入私有 `Attempt` 和 `AttemptOutcome`，必需字段由 struct 表达，未终结为 `None`，终结为互斥的 `Result` 或带 code/retryable/retryAt 的 `Error`。采样、恢复和摘要剩余额度使用该工作类型；serde 在通用 JSON journal 的读写边界转换，不保留 typed cache 或平行账本。

usage 与未知顶层扩展字段保留 JSON，缺失计量不补零或 null。提交和重放验证增加 attempt 必需字段、终态字段及 key/ref/number 一致性检查。

## Impact

合法既有 JSONL 的字段、冻结请求、HTTP 投影及共同执行语义不变；缺字段、非法 outcome、错误字段组合或 key 不一致的损坏 attempt 现在明确拒绝。这是持久损坏边界的加强，不宣称历史上所有非法记录的处理完全不变。

本次仅闭合模型 attempt，input、request、conversation、tool call、compaction 和业务正文仍使用现有 JSON 表达。不增加依赖或修改共享 schema。
