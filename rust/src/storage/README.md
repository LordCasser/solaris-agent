# `storage/` — 声明式存储布局、物理日志、存储层分叉与双粒度排他锁（L2）

本目录位于 L2 存储层（父模块 [../storage.rs](../storage.rs)，crate 私有），仅依赖 L0/L1（`errors`、`util`、`records`），且内部文件构成严格无环图（`lock`, `journal_index`, `response` ← `layout`, `journal` ← `fork`）。物理句柄 `Journal` 与 `VolumeLock` 保持 crate 私有，仅在 `lib.rs`/`server` 公开声明式配置类型 `StorageOptions`/`StorageLockScope`/`StorageLayout` 及默认常量。

## 子目录说明

- [journal/](journal/README.md)：`Journal` 行编解码/校验（`codec.rs`）、冷重放/尾修/惰性前缀与派生发布（`replay.rs`）及 `#[cfg(test)]` 单元测试（`tests.rs`）
- [response/](response/README.md)：模型响应物理去重编解码 `#[cfg(test)]` 测试套件

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../storage.rs](../storage.rs) | 父模块声明，重导出公开 `StorageOptions`/`StorageLockScope`/`StorageLayout`、默认常量与 crate 私有 `Journal`/`MsgSlot`/`VolumeLock`/`fork` 接口 |
| [lock.rs](lock.rs) | 叶子锁模块：定义 `DEFAULT_LOCK_FILE`（`".lock"`）与 `VolumeLock`（Rust 1.89+ `File::try_lock`、`O_CLOEXEC`、进程级规范路径集合 `OWNERS`、POSIX `(dev, ino)` 防脑裂校验与并发 `NotFound` 重试） |
| [layout.rs](layout.rs) | 声明式 `StorageOptions`/`StorageLockScope`/`StorageLayout`、`SessionPaths`、`is_valid_session_id`、零写入 `detect_storage_layout_mismatch`、底层 `FileIdentity`、有界首行预检（`verify_readonly_meta_from_path`/`verify_readonly_meta_from_file`/`inspect_first_line_for_summary`）与持锁原子目录清理（含遗留 `skills.json`/`<sid>.skills.json` 尽力清理，复用 `lock::DEFAULT_LOCK_FILE`） |
| [journal.rs](journal.rs) | `Journal` 与 `JournalOpenOptions` 门面：有界 `working_set`、统一内存 `SecondaryMetaIndex`（暖/冷/实时一致、按 `seq` 索引 `RequestMeta` 与 `AttemptMeta`、维护 `request_freeze_seq`/`active_compaction_commit_seq` 与每 `(branch_id, conversation_id)` `CalibrationSlot` 实现严格 O(1) 追加 `update_calibration_slot_for_attempt_o1` 与严格 O(1) 查询 `resolve_input_token_calibration_ratio`［要求 `"input" ∈ final_fields`、`usage.input > 0`、`!malformed`、`request_freeze_seq > max(coveredThroughSeq, compactionViewCommitSeq)`、`raw_est >= 4_096` 与单调 `(request_commit_seq, attempt_number)` 序，预压缩迟到尝试零污染］、按 `(commitSeq ASC, requestRef ASCII ASC)` 排序的时间线区间分支可见性 `resolve_branch_requests_meta`、保留墓碑前历史版本与零 `pread` `latest_attempt_status`）、每对话数值消息索引、冻结分支按 `branch_seqs` 确定性去随机解析、零克隆叠加 `is_point_ready_with_overlay`（核验 `stagedEvents.is_empty()`、无未结案 `delegation:*` 且无 `status == "closing"` 持久 `subtree-close:*` 意图）、零 `pread` `project_usage_query`/`project_usage`（`usage-statistics@0.4.0`）/`confirmed_session_tokens_lower_bound`/`compute_summary`/`find_last_committed_turn_announced_pool_json`、`append`（`write_all + sync_all`）、`open_pinned_readonly` 与 `close`，委托 [journal/](journal/README.md) |
| [journal_index.rs](journal_index.rs) | v9 统一可重建派生读索引（`INDEX_VERSION = 9`，`family = "journal-v9"`）：`manifest.json`（含 `session`、`frontier`、非 Unix `metadata.modified()` 时间戳校验与 O(1) `summary` 含 `conversationMessageCounts`）、`g/<sha256>.idx`（有序 `ids`、含 `MessageMeta.event`、`AttemptMeta` 5 维 `Option<u64>` + `final_fields`/`malformed`/`digest`、`prepared_artifact_ref`/`result_body_artifact_ref`/`estimated_input_tokens`/`model_binding_hash` 的四类轻量逻辑二级元数据与工作集快照；`write_generation_file` 核验既有文件摘要并对受损生成原子临时文件替换自愈；冷开旧 v8 索引自动失效重建）、保留最近 2 代索引文件防活读轮换竞态、跨平台共享只读句柄 `open_readonly_shared`（Windows `share_mode(7)`）与 `read_exact_at_full` |
| [response.rs](response.rs) | 模型响应权威 `blocks` 内联/内容寻址落盘（`type: "reasoning"` 白名单允许非空 `signature`/`redactedData`/`encryptedContent`/`reasoningId`/`reasoningSummary` 与 `"content" \| "summary"` 枚举 `reasoningFormat`，Schema v7）、面向正交 `conv:<cid>:msg:<index>`/`conv:<cid>:turn:<tid>`/冻结 `request:` 的 `responseRef` 去重编码，以及零 `request.messages` 级联的单条浅结果水合原语（`decode_request_result_shallow`/`hydrate_single_{message,turn,attempt}_shallow`） |
| [fork.rs](fork.rs) | 存储层会话分叉核心：基于工作集与 `is_point_ready` 的懒切点解析 `resolve_fork_cut`、`read_file_prefix` `[0..snapshot_offset]` 有界前缀读取、单分支与纯计费行重映射重写（`options.metadata` 仅覆写新会话 `session:meta.metadata` 绝不覆写 `conversation:main.metadata`）、必填 `continuation.digest + ".json"` 校验与引用附件硬链/复制原子落盘 |
