# `runtime/execution/recovery/` — 驱动侧未过期 HITL 恢复续接（L4）

本目录承载 [../recovery.rs](../recovery.rs) 在显式 `recover()` 第二阶段启动驱动后的未过期交互续接逻辑。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [interactions.rs](interactions.rs) | `ConversationTurnDriver::resume_recovered_interactions`、`commit_recovered_call_terminal` 与 `commit_recovered_call_terminal_full`：等待冷重开后仍未过期的 `ask_user` 与 `tool_approval` 交互结算（全写盘点守卫 `closed || closing`，并结合 `resolve_binding_with_fallback(Execution)` 解析有效模型绑定），在审批通过续接域工具前执行 Point 3 `toolFingerprint` 原子复核、发射含 512 字符 `summary` 与 `progress` 的 `tool_progress` 事件，并按活跃模型上下文动态 `effective_limit`（第 4 处域投影点）投影回执，确保零越权或漂移执行 |
