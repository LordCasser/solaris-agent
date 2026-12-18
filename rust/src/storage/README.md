# `storage/` — 声明式存储布局、物理日志、存储层分叉与双粒度排他锁（L2）

本目录位于 L2 存储层（父模块 [../storage.rs](../storage.rs)，crate 私有），仅依赖 L0/L1（`errors`、`util`、`records`），且内部文件构成严格无环图（`lock`, `journal_index`, `response` ← `layout`, `journal` ← `fork`）。物理句柄 `Journal` 与 `VolumeLock` 保持 crate 私有，仅在 `lib.rs`/`server` 公开声明式配置类型 `StorageOptions`/`StorageLockScope`/`StorageLayout` 及默认常量。

## 子目录说明

- [journal/](journal/README.md)：`Journal` 内部子模块——行编解码/校验（`codec.rs`）、内存二级元数据与 O(turn delegations) 委派索引（`meta_index.rs`）、无副作用分支/用量/校准样本查询（`queries.rs`）、冷重放/尾修/惰性前缀与派生发布（`replay.rs`）及 `#[cfg(test)]` 单元测试（`tests.rs`）
- [response/](response/README.md)：模型响应物理去重编解码 `#[cfg(test)]` 测试套件

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../storage.rs](../storage.rs) | 父模块声明，重导出公开 `StorageOptions`/`StorageLockScope`/`StorageLayout`、默认常量与 crate 私有 `Journal`/`MAX_RECORD_BYTES`/`MsgSlot`/`VolumeLock`/`fork` 接口 |
| [lock.rs](lock.rs) | 叶子锁模块：定义 `DEFAULT_LOCK_FILE`（`".lock"`）与 `VolumeLock`（Rust 1.89+ `File::try_lock`、`O_CLOEXEC`、释锁/过期回滚前显式 `File::unlock` 防止并发 `fork..execve` `flock` 残留、进程级规范路径集合 `OWNERS`、POSIX `(dev, ino)` 防脑裂校验与并发 `NotFound` 重试） |
| [layout.rs](layout.rs) | 声明式 `StorageOptions`/`StorageLockScope`/`StorageLayout`、`SessionPaths`、`is_valid_session_id`、零写入 `detect_storage_layout_mismatch`、底层 `FileIdentity`、有界首行预检（`verify_readonly_meta_from_path`/`verify_readonly_meta_from_file`/`inspect_first_line_for_summary`）与持锁原子目录清理 `locked_cleanup_session_paths(..., ignore_errors) -> Result<()>`（支持 `delete_session` 透传非 `NotFound` 删盘失败 `503 storage-failed` 且恒保先释锁、回滚路径按尽力清理忽略错误，含遗留 `skills.json`/`<sid>.skills.json` 清理，复用 `lock::DEFAULT_LOCK_FILE`） |
| [journal.rs](journal.rs) | `Journal` 与 `JournalOpenOptions` 门面：有界 `working_set`、持有 [journal/meta_index.rs](journal/meta_index.rs) `SecondaryMetaIndex`（含每 `(parent_cid, parent_turn_id)` 精确 O(turn delegations) `active_delegations_by_turn` 索引与零业务阈值的纯存储 `CalibrationSlot` 样本槽位［校准策略常量与比率计算已上移至 L4 `runtime/context/selection.rs`］）、每对话数值消息索引、零克隆叠加 `is_point_ready_with_overlay`（核验 `stagedEvents.is_empty()`、无未结案 `delegation:*`、无 `status == "closing"` 持久 `subtree-close:*` 意图且无 `status == "reparenting"` 持久 `subtree-reparent:*` 屏障）、`append`（`write_all + sync_all`）、`open_pinned_readonly` 与 `close`，具体查询与重放分别委托 [journal/queries.rs](journal/queries.rs) 与 [journal/replay.rs](journal/replay.rs) |
| [journal_index.rs](journal_index.rs) | v10 统一可重建派生读索引（`INDEX_VERSION = 10`，`family = "journal-v10"`）：`manifest.json`（含 `session`、`frontier`、非 Unix `metadata.modified()` 时间戳校验与 O(1) `summary` 含 `conversationMessageCounts`）、`g/<sha256>.idx`（有序 `ids`、含 `MessageMeta.event`、`CallMeta.{continuation_bytes, arguments_bytes, arguments_oversized}`、`AttemptMeta` 5 维 `Option<u64>` + `final_fields`/`malformed`/`digest`、`prepared_artifact_ref`/`result_body_artifact_ref`/`estimated_input_tokens`/`model_binding_hash` 的四类轻量逻辑二级元数据与工作集快照；`write_generation_file` 核验既有文件摘要并对受损生成原子临时文件替换自愈；冷开旧 v9 索引自动失效重建）、保留最近 2 代索引文件防活读轮换竞态、跨平台共享只读句柄 `open_readonly_shared`（Windows `share_mode(7)`）与 `read_exact_at_full` |
| [response.rs](response.rs) | 模型响应权威 `blocks` 内联/内容寻址落盘（`type: "reasoning"` 白名单允许非空 `signature`/`redactedData`/`encryptedContent`/`reasoningId`/`reasoningSummary` 与 `"content" \| "summary"` 枚举 `reasoningFormat`，Schema v8）、面向正交 `conv:<cid>:msg:<index>`/`conv:<cid>:turn:<tid>`/冻结 `request:` 的 `responseRef` 去重编码，以及零 `request.messages` 级联的单条浅结果水合原语（`decode_request_result_shallow`/`hydrate_single_{message,turn,attempt}_shallow`） |
| [fork.rs](fork.rs) | 存储层会话分叉核心：基于工作集与 `is_point_ready` 的懒切点解析 `resolve_fork_cut`、`read_file_prefix` `[0..snapshot_offset]` 有界前缀读取、单分支与纯计费行重映射重写（跳过已完结瞬态 `subtree-reparent:*` 屏障记录；`options.metadata` 仅覆写新会话 `session:meta.metadata` 绝不覆写 `conversation:main.metadata`）、必填 `continuation.digest + ".json"` 校验与引用附件硬链/复制原子落盘 |
