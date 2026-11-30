# `storage/response/` — 模型响应去重编解码测试套件（L2）

本目录收录挂接在 [../response.rs](../response.rs) 下的全部 `#[cfg(test)]` 模块内单元测试，保持 `storage/` 顶层目录整洁。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [tests.rs](tests.rs) | 主响应正文去重编解码、内联/外置 8 KiB 阈值、大 Unicode 正文落盘、故障注入与损坏拒绝核心单元测试 |
| [tests_cache.rs](tests_cache.rs) | 直接请求引用缓存、派生读索引与响应正文外置协同校验测试 |
| [tests_message.rs](tests_message.rs) | 助手消息 `responseRef` 引用剥离与冷重放还原一致性测试 |
| [tests_payload.rs](tests_payload.rs) | 冻结请求 `messages` 历史载荷 `responseRef` 去重与跨分支还原测试 |
| [tests_terminal.rs](tests_terminal.rs) | 主 `Turn` 终态记录与 `responseRef` 关联及异常损坏检测测试 |
