# `core/sideband/` — 共享前缀只读旁路与原子提交原语（Layer 3）

本目录实现 Solaris Agent 的一等旁路执行原语 `sideband()` 与无写回探针 `probe()`：与主对话复用完全一致的 KV 前缀（系统消息、历史消息及相同的 `tools` 声明列表），并强制 `toolChoice: "none"`（在工具集非空时）确保旁路单次采样零工具副作用；所有计费记录（`request:*`、`attempt:*`）通过纯计费通道落盘而不推进 `timeline:current.head`；`on_complete` 仅允许在分支、活跃分支、压缩代次与历史界线四重 CAS 校验全部通过后原子提交变更。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [commit.rs](commit.rs) | 定义 `SidebandCommit` 受控提交句柄，支持 `stage_backfill`、`set_compaction_view`、`set_conversation_meta` 及 `append_records`，所有写操作在校验分支/代次/消息上界未漂移后批量提交 |
| [sideband.rs](sideband.rs) | 实现 `SidebandOptions`（支持可选 `cancel` 监听以在 `TurnSettleContext::probe` 超时/打断时立即中止流）、`run_sideband` 与 RAII `SidebandCancelGuard`（任务中途取消时补写 `"cancelled"` 终态 attempt），支持结构化 `output_schema` 校验与 `on_complete` 原子提交 |
