# D-J03：固定摘要候选与采用记录

## Why

基线 `3975c40` 的 Python 完整/热校验都允许改写已采用 `compaction:`。generation/loop 的无 head 请求随后会读取新摘要，旧 Records 仍保留原值，独立 cold 也接受变化；冻结请求因此失去原来源。根审查先在 Rust 复现，随后确认 Python 存在同一机制，不能仅依赖 timeline head 间接隔离。

## What Changes

在原记录校验层固定候选的基础内容，只允许一次为未采用候选补入字符串 replacement；采用后只接受整条 JSON 同值重复。full、hot 和逐批 cold 共用该规则，使用已有 `digest()` 的标准 JSON 编码比较，区分数值和布尔值，不另建摘要状态表。

## Impact

只改变 Python 内部改写约束，不增公共 API、日志字段、依赖或开关。首次候选仍沿原来源/范围验证，不新增通用 schema 检查。正常候选保存、摘要结果、首次采用、重开与明确恢复保持原路径；版本仍为 `0.1.0`。跨语言汇总与归档由父级维护，详细证据见 [validation](../../../../docs/validation.md)。
