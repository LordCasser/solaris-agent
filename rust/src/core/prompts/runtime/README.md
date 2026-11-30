# `core/prompts/runtime/` — 运行时能力提示词

本目录存放与多对话协作及严格结构化完成相关的系统提示词，由 [../../prompts.rs](../../prompts.rs) 编译期内嵌，按 Profile 声明的条件按需注入。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [delegation.md](delegation.md) | 多对话委派与协作工具（`conversation_spawn` / `observe` / `ask` / `send` / `cancel`）语义说明 |
| [submit-output.md](submit-output.md) | `strict` 完成模式下独占调用 `submit_turn_output` 的约束说明 |
| [task-board.md](task-board.md) | 仅在 `profile.task_board` 启用时挂载的结构化任务板（`task_board` `update`/`read`）使用指南 |
