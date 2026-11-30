# `core/sideband/` — 共享前缀只读旁路与原子提交原语（Layer 3）

本目录实现 Solaris Agent 的一等旁路执行原语 `sideband()` 与无写回探针 `probe()`/`probe_with()`，支持可配置双模式 `SidebandToolsMode`：默认 `Inherit` 复用主对话经统一三层覆盖栈解析的有效 `tools` 与 `toolChoice: "none"`（共享 KV 前缀）；`Disabled` 彻底省略 `tools`/`toolChoice` 并将历史工具调用/回执确定性折叠为纯文本块以兼容三协议。旁路绝不携带 Layer 7 瞬态通知、绝不推进 `<tool_changes>` 基线；所有计费记录（`request:*`、`attempt:*`）通过纯计费通道落盘而不推进 `timeline:current.head`；`on_complete` 在提交锁外执行（支持安全调用 `update_surface`/`set_overrides`）后经四重 CAS 校验原子提交。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [commit.rs](commit.rs) | 定义 `SidebandCommit` 受控提交句柄，支持 `stage_backfill`、`set_compaction_view`、`set_conversation_meta` 及 `append_records`，所有写操作在校验分支/代次/消息上界未漂移后批量提交 |
| [sideband.rs](sideband.rs) | 实现 `SidebandOptions`（含 `tools_mode: SidebandToolsMode` 与可选 `cancel` 监听）、`run_sideband` 与 RAII `SidebandCancelGuard`（任务中途取消时补写 `"cancelled"` 终态 attempt），支持结构化 `output_schema` 校验与锁外 `on_complete` 四重 CAS 原子提交 |
