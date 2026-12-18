# `storage/journal/` — `Journal` 编解码、二级索引、查询、冷重放与测试子模块（L2）

本目录承载 [../journal.rs](../journal.rs) 的内部子模块，将单行 JSONL 编解码/校验、统一内存二级元数据与 O(turn delegations) 委派索引、只读查询投影、冷重放/尾修/惰性前缀与派生发布以及单元测试解耦，保证 L2 纯存储职责清晰（零上层业务策略常量）。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [codec.rs](codec.rs) | 单行 1 MiB 限制、变更批校验与合法 ID 规则、`encode_line`/`decode`、底层 `Sink` 写入抽象、v8 首行资格判断 `fast_eligible_first_line` 及 v8 响应编解码引用闭包提取 `collect_codec_refs` |
| [meta_index.rs](meta_index.rs) | 统一内存 `SecondaryMetaIndex`、纯存储 `CalibrationSlot` 与 `MsgSlot`：维护按 `seq` 索引的 `MessageMeta`/`CallMeta`/`RequestMeta`/`TurnMeta`/`AttemptMeta`、`request_freeze_seq`/`active_compaction_commit_seq`、每 `(branch_id, conversation_id)` 纯存储 `CalibrationSlot`（其单调写入与分支重建方法 `update_calibration_slot_for_attempt_o1` 与 `rebuild_calibration_slots_for_active_branch` 位于 [../journal.rs](../journal.rs)，仅过滤 `"input" ∈ final_fields`、`actual_input > 0`、`!malformed`、`purpose == "turn"`，不含 `4_096` 或压缩屏障业务阈值），以及每 `(parent_cid, parent_turn_id)` 精确 O(turn delegations) `active_delegations_by_turn: HashMap<(String, String), BTreeSet<String>>`（实时追加、墓碑/`null` 移除、`rewind` 重建与暖开安装全覆盖，零索引磁盘升版） |
| [queries.rs](queries.rs) | `Journal` 只读投影与查询实现：O(turn delegations) `load_turn_delegations(cid, turn_id)`（彻底替代 `working_set` 全量扫描）、Schema v8 数组 `unitRanges` 活跃窗口加载 `load_conversation_active_window_messages`、O(1) `latest_confirmed_turn_attempt_sample(cid)` 与 `active_compaction_commit_seq(cid)`（供 L4 `runtime/context/selection.rs` 执行校准策略）、按 `(commitSeq ASC, requestRef ASCII ASC)` 排序的时间线区间分支可见性 `resolve_branch_requests_meta`、冻结分支 `branch_seqs` 确定性解析、零克隆叠加 `is_point_ready_with_overlay`（同时拦截活跃 `subtree-close:*` 与 `subtree-reparent:*` 屏障）、零 `pread` `latest_attempt_status`/`project_usage_query`/`project_usage`（`usage-statistics@2.0.0`）/`confirmed_session_tokens_lower_bound`/`compute_summary`/`find_last_committed_turn_announced_pool_json` |
| [replay.rs](replay.rs) | 零整文件读入的 64 KiB 分块流式冷/尾重放（含预水合 `resultBody.artifactRef`、`estimatedInputTokens` 与 `modelBindingHash` 捕获、纯存储 `CalibrationSlot` 单调状态同步与 `active_delegations_by_turn` 同步）、不完整尾行修复与截断、真暖前缀（仅加载 v10 `g/<gen>.idx` + 尾部与有界工作集并在安装暖前缀及 `rewind` 切分支时重建活动分支 `CalibrationSlot` 与 `active_delegations_by_turn`，保证暖/冷结果逐字节一致）、钉死 `(File, snapshot_limit_offset)` 只读快照与 1 次 `GenerationMissing` 重试、浅水合 `read_request_result` 与按需单行 SHA-256 核验 `read_record_at_seq`（中段日志篡改即报 `503 corrupt-session`，完好日志遇暖索引 `value_digest` 漂移自动触发 `fallback_to_dense()` 密重放并在可写 `close()` 时自愈；零 `panic!`、零 `UnsafeCell` UB），以及派生索引发布与崩溃测试 seam |
| [tests.rs](tests.rs) | `#[cfg(test)]` 单元测试套件：验证原子追加、故障熔断、撕裂尾行修复、惰性前缀回退、中段篡改 `503 corrupt-session` 与跨进程崩溃一致性 |
