# `runtime/prompts/interaction/` — Layer 5 HITL 人类交互提示词

本叶子目录存放由 [messages.ts](../../context/messages.ts) 与 [selection.ts](../../context/selection.ts) 在 Layer 4a 按 `allowAskUser` 开关条件挂载的人机交互指导提示词资产（`allowAskUser` 关闭时零文本残留）。

## 文件说明

| 文件 | 用途 |
|---|---|
| [ask-user.md](ask-user.md) | 仅在对话启用 `ask_user` 时挂载：指导模型仅在必要澄清/确认时提问，并优雅处理超时降级回执 |
