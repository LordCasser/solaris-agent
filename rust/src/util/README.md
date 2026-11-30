# `util/` — 共享无状态基础函数

`util/` 存放不依赖任何会话状态、持久化记录或业务策略的横切基础函数：JSON 深拷贝、UUID 生成与格式校验，以及可注入的全局时钟抽象。

## 架构位置与职责边界

本目录的父模块声明位于 [../util.rs](../util.rs)。本模块处于依赖树的最底层叶子位置，被全 crate 各模块直接调用：

- **零业务归属**：仅提供值克隆、标识符格式检查与时间换算，任何涉及权限裁决、状态提交或恢复资格的逻辑均保留在各自的状态所有者模块中。
- **可注入时钟（`Clock`）**：作为全 crate 唯一的时间与延时唤醒来源，默认绑定系统墙钟与 Tokio 定时器；通过公开导出的 `use_clock` 支持在测试中注入确定性虚拟时钟，精确验证超时与截止时间竞争。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../util.rs](../util.rs) | 父模块声明，连接 `base64`、`ids`、`json_copy` 与 `time` |
| [base64.rs](base64.rs) | 零外部依赖的严格 RFC 4648 标准 Base64 编码器（`encode`）与填充/尾位校验解码器（`decode_strict`） |
| [json_copy.rs](json_copy.rs) | 提供 `clone(&Value) -> Value` 独立深拷贝辅助函数 |
| [ids.rs](ids.rs) | 提供 `new_ref()`（生成小写 UUID v4 字符串）与 `is_uuid(&str)`（校验标准小写 UUID 格式） |
| [time.rs](time.rs) | 定义并导出 `Clock`、`Timer` 与 `use_clock`，提供 `now()`、`iso_at`、`epoch_ms`、`deadline_after`、`remaining`、`expired` 及可撤销延时唤醒 `call_later` |
