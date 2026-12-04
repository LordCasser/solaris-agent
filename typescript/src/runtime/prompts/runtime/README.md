# `runtime/prompts/runtime/` — Layer 1/3 运行时能力提示词

本叶子目录存放由 [messages.ts](../../context/messages.ts) 与 [selection.ts](../../context/selection.ts) 在 Layer 4a 按 `CompletionPolicy`、`TaskBoard` 与委派/协作开关动态挂载的运行时内置能力提示词资产。

## 文件说明

| 文件 | 用途 |
|---|---|
| [submit-output.md](submit-output.md) | 仅在 `completion.mode` 为 `'strict'` 或 `'collaborative'` 时挂载：说明独占批次调用 `submit_turn_output` 及校验拒绝反馈后的修正流程 |
| [delegation.md](delegation.md) | 仅在 `canSpawn` 为真时于 Layer 4a 挂载：说明 `conversation_spawn`（可选 `prompt`）、`conversation_cancel`、`conversation_terminate`、`conversation_observe`、`conversation_ask`、`conversation_delegate`（`1 delegation = 1 dedicated Turn`）与 `conversation_send` 的协作与生命周期语义（`!canSpawn && canManageChildren` 与 `!canManageChildren && canCommunicate` 两级收窄提示词以及 `canConfigure` 时紧随 `conversation_spawn` 注入的 `conversation_configure` 说明均由 [selection.ts](../../context/selection.ts) 同源生成，绝不提及未挂载工具） |
| [task-board.md](task-board.md) | 仅在 `Profile.taskBoard` 启用时挂载：说明零槽位同批调用 `task_board` 维护结构化进展及收口 `in_progress` 项的纪律 |
