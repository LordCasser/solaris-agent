# `runtime/prompts/runtime/`

运行时内置能力提示词目录（Layer 4a 能力门控装配源）。

## 文件说明

- `submit-output.md`：`strict` / `collaborative` 完成模式下挂载的 `submit_turn_output` 使用说明。
- `delegation.md`：具备 `can_spawn` 权限时（Layer 4a Tier 1）挂载的完整 6 工具 `conversation_*`（含 `conversation_close`、`acceptsSend`/`closedAt` 与 `target-closed` 处置指引）协作说明；仅具备管理或通信权限的 Tier 2/Tier 3 由 `runtime/context/messages.py` 同源按能力裁切。
- `task-board.md`：启用 `Profile.task_board` 时按需挂载的 `<task_board_guidance>` 结构化进度板使用指引（禁用时零挂载）。
