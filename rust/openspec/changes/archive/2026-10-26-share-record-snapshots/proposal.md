# 共享不可变记录快照

## Why

`Stored::records()` 和 `Journal` 的候选表目前克隆 `BTreeMap<String, Value>`，连同历史正文一起复制。授权等待需要独立快照，但不需要重复拥有不变正文。本 change 只处理 Rust 已登记的快照复制债务，沿用根 `session-service` 与 `tool-conversations` 的行为合同。

## What Changes

- 以标准库 `Arc` 共享记录表快照及不可变记录，快照读取不复制索引或正文。
- 候选修改只复制索引键与记录引用，替换记录不改变旧快照，仍在写入成功后发布。
- 保留外部 `Value`、HTTP 字段、JSONL 格式与提交/授权/停止顺序。
- 用长历史引用身份、旧快照隔离、日志失败和权限/取消竞争验证机制与行为。

不做同步 I/O 隔离、动态 JSON 全面类型化、数据库/持久集合替换或容量承诺。TypeScript/Python 无共享行为变化，无需同步实现 Rust 所有权机制。

## Impact

涉及 `journal` 的 `Records`、`history` 的记录读取和 `core` 中按需读取记录的代码。内部公开记录辅助类型由 map alias 变为封装，不保留旧 map 可变访问的兼容层；业务 SDK 返回值不变。
