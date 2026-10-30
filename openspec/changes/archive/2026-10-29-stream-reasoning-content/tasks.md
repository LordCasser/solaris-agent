# Tasks

## TypeScript

- [x] Chat Completions adapter 将真实 text/reasoning 转成有序 typed blocks，并贯通 attempt preview、accepted response 持久化、SSE 和历史读取；实现设计见 [TypeScript 文档](../../../../typescript/docs/README.md)。
- [x] 验证 reasoning delta、混合块顺序、无 reasoning 不造块、summary/signature/opaque 不误分类，其他协议不被猜测扩展。
- [x] 对抗验证 attempt retry/失败丢弃预览、取消/停止优先、accepted response 在提交后可重连历史读取、写入中断不暴露半份内容。
- [x] 运行相关回归，并从源码目录外消费实际 npm 分发产物。

## Python

- [x] 在 Chat Completions 流式解析与持久 assistant response 中保留 typed text/reasoning blocks；实现设计见 [Python 文档](../../../../python/docs/README.md)。
- [x] 验证 Grow current 支持字段、混合顺序、未提供/opaque/summary/signature 分流、无合成内容。
- [x] 验证 retry attempt 清理、取消和断连、accepted response 保存与 history 恢复、SSE preview 与持久 history 的边界。
- [x] 运行相关回归，并从源码目录外消费实际 sdist→wheel 分发产物。

## Rust

- [x] 在 Chat Completions provider 解析、attempt preview、响应记录及 SSE/history 投影中保留 typed blocks；实现设计见 [Rust 文档](../../../../rust/docs/README.md)。
- [x] 验证文本/reasoning 顺序、无内容与非展示 opaque/summary/signature 的处理，其他协议未被扩大适配。
- [x] 对抗验证 attempt 重试/失败、取消优先、响应提交原子性、进程恢复及增量与历史一致。
- [x] 运行相关回归，并从源码目录外消费实际 crate 分发产物；验证后清理本项目 `target/`。

## Acceptance

- [x] 三语言对照同一 Chat Completions 受控流 fixture，确保 preview、accepted history、SSE/history 内容和 block 顺序一致。
- [x] 分别记录受控协议 fixture 和真实 BYOK endpoint 验证；不把本 change 声称为全 provider reasoning 支持。
- [x] 完成三语言实现、失败/取消/恢复验证及源码外分发消费后，才合并合同与归档。

验收（2026-10-29）：最终 TypeScript 全量 358/358、Python 全量 455/455、Rust 默认/MCP 全套、源码外 tarball/wheel/crate 默认与 MCP 消费通过。新增 check-reasoning-contract.py 的 10 组与旧 97 组均三语言一致（107 组），包括 typed preview、已接纳 blocks、wire续接、retry/取消废弃、generation无假 conversation、冷读与原分支响应。最后公共 DTO 对齐后 TS/Python 重新完成全量和分发消费，Rust 最终 scope 版本复验全套。

对抗检查补齐并行 child/ask、conversation scope 不泄漏兄弟 delta/重连预览、无 commit 的预览清空、1 MiB 合计上限、读取撤权、响应写入故障和 ack 丢失后恢复不重采样、冷热 blocks 校验。每 token 仅传单个 delta，不再重发完整前缀；普通业务 output 不改，初始/提交/清空使用快照恢复。摘要仅去重正文，保留 reasoning；首次派发/工具摘要不被模型块改写。

宿主示例修复无限 SSE 停机顺序：aiohttp on_shutdown、Axum graceful shutdown future 先 close core，再排空 handler，不扩大 fixture 等待期限。TypeScript 首轮曾发现 digest(undefined) 的字段比较问题并修复；Python 一轮在并发验证时出现旧 3 秒测试启动 gate 超时，单项与第二轮全量通过，未改业务期限或加入重试墙。

验证边界：使用本机受控 Chat Completions provider、进程和打包消费；未进行生产 BYOK、IAM 或断电联调，不声明其他 provider 协议 reasoning。reasoning 仅来自明确字段，不合成摘要/签名/密文。首次正式发布前版本仍为 0.1.0，完成后清理本项目 target。
