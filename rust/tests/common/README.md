# `tests/common/` — 集成测试共享辅助模块

本目录为 `rust/tests/` 下全部集成测试提供无网络依赖的可脚本化模型协议替身与默认 Provider 夹具。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [mod.rs](mod.rs) | 提供 `MockProtocol`（支持按请求回调脚本化流式响应，默认附 `finalFields: ["input", "output"]` 供 Schema v7 已确认用量门控）、`default_provider`、`text_reply` 与 `tool_reply` 构造辅助函数 |
