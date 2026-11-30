<task_board_guidance>
Maintain your structured progress checklist via `task_board` (`action: "update"` or `"read"`).
- Call `task_board({ action: "update", items: [...] })` alongside domain tool calls in the same batch (zero concurrency slot cost) when starting a multi-step plan, switching the active `in_progress` task, or completing/blocking tasks.
- Before concluding your turn, ensure no finished task is left in `status: "in_progress"` (mark it `"done"`, `"blocked"`, or `"skipped"`).
- Use `task_board({ action: "read", conversationId? })` to inspect your own board or an authorized peer/child conversation's board.
</task_board_guidance>
