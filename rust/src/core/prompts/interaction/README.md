# `core/prompts/interaction/` — 人机交互提示词

本目录存放 Layer 5 人机交互能力的系统提示词，由 [../../prompts.rs](../../prompts.rs) 编译期内嵌，仅在 Profile 开启 `humanInteraction.allowAskUser` 时装配进系统消息。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [ask-user.md](ask-user.md) | 说明何时调用 `ask_user` 挂起向人类提问、选项约束及超时恢复语义 |
