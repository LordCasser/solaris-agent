# `runtime/prompts/runtime/` — 运行时能力提示词

本目录包含按对话能力按需挂载的运行时内置能力提示词，由 [../../prompts.rs](../../prompts.rs) 内嵌加载。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [delegation.md](delegation.md) | 启用跨对话委派/通信能力时挂载的多对话协作指南（含 `conversation_terminate`、`conversation_delegate` 与 `conversation_send` 正交分工及原生运行事件说明） |
| [submit-output.md](submit-output.md) | `CompletionPolicy::Strict` 下引导使用 `submit_turn_output` 的结构化输出指南 |
| [task-board.md](task-board.md) | 启用 `profile.task_board` 时挂载的结构化任务板（`task_board` `update`/`read`）使用指南 |
