# `core/prompts/foundation/` — 基础护栏提示词

本目录存放所有对话共享的基础系统提示词与边界护栏，由 [../../prompts.rs](../../prompts.rs) 编译期内嵌，并由 [../../context/messages.rs](../../context/messages.rs) 拼装到每条对话的系统消息头部。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [baseline.md](baseline.md) | 对话核心执行约束与工具交互基础准则 |
| [guard.md](guard.md) | 非法角色伪造、证据边界与安全输出护栏说明 |
