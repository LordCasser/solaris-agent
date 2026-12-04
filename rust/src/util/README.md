# `util/` — 共享无状态基础函数

`util/` 存放不依赖任何会话状态、持久化记录或业务策略的横切基础函数：严格 RFC 4648 Base64 编解码、UUID v4 引用生成、与 `serde_json/preserve_order` 无关的递归按键排序规范 JSON 序列化，以及可注入的全局时钟抽象。

## 架构位置与职责边界

本目录的父模块声明位于 [../util.rs](../util.rs)。本模块处于依赖树的最底层叶子位置，被全 crate 各模块直接调用：

- **零业务归属**：仅提供编码、标识符生成与时间换算，任何涉及权限裁决、状态提交或恢复资格的逻辑均保留在各自的状态所有者模块中。
- **可注入时钟（`Clock`）**：作为全 crate 唯一的时间与延时唤醒来源，默认绑定系统墙钟与 Tokio 定时器；通过公开导出的 `use_clock` 支持在测试中注入确定性虚拟时钟，精确验证超时与截止时间竞争。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../util.rs](../util.rs) | 父模块声明，连接 `base64`、`ids`、`json` 与 `time` |
| [base64.rs](base64.rs) | 零外部依赖的严格 RFC 4648 标准 Base64 编码器（`encode`）与填充/尾位校验解码器（`decode_strict`） |
| [ids.rs](ids.rs) | 提供 `new_ref()`（生成小写 UUID v4 字符串）与 `is_valid_request_id()`（严格校验 `^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`，供 `directive`/`rewind` 请求与操作标识校验） |
| [json.rs](json.rs) | 零克隆递归按键排序的规范 JSON 序列化（`canonical_json_bytes`，测试辅助 `canonical_json_string`），确保即使下游工作区经 Cargo 特性统一启用 `serde_json/preserve_order` 时哈希与摘要仍完全确定 |
| [time.rs](time.rs) | 定义并导出 `Clock`、`Timer` 与 `use_clock`，提供 `now()`、`iso_at`、`epoch_ms`、`deadline_after`、`remaining`、`expired` 及可撤销延时唤醒 `call_later` |
