# `core/prompts/scheduling/` — 异步工具调度提示词

本目录存放 Layer 2 异步工具调度协议的系统提示词，由 [../../prompts.rs](../../prompts.rs) 编译期内嵌，在 Profile 启用 `toolScheduling` 时注入系统消息。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [base.md](base.md) | 说明并发/串行泳道、紧凑 ACK（`running`/`queued`）、迟到结果注入与完成门语义 |
