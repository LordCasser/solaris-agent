# `runtime/prompts/runtime/`

运行时内置能力提示词目录（Layer 4a 能力门控装配源）。

## 文件说明

- `submit-output.md`：`strict` / `collaborative` 完成模式下挂载的 `submit_turn_output` 使用说明。
- `delegation.md`：具备 `can_spawn` 权限时（Layer 4a Tier 1）挂载的完整协作工具说明（含 `conversation_spawn(prompt?)`、`conversation_delegate`、`conversation_send`、`conversation_observe`、`conversation_ask`、`conversation_cancel`、`conversation_terminate`、`acceptsSend`/`closedAt` 与 `target-closed`/`target-paused` 处置指引）；仅具备管理或通信权限的 Tier 2/Tier 3 由 `runtime/context/messages.py` 同源按能力裁切。
- `task-board.md`：启用 `Profile.task_board` 时按需挂载的 `<task_board_guidance>` 结构化进度板使用指引（禁用时零挂载）。
