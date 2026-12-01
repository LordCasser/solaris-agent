# `storage/` — 声明式存储布局、物理日志、存储层分叉与双粒度排他锁（L2）

本目录位于 L2 存储层（父模块 [../storage.rs](../storage.rs)，crate 私有），仅依赖 L0/L1（`errors`、`util`、`records`），且内部文件构成严格无环图（`lock`, `journal_index`, `response` ← `layout`, `journal` ← `fork`）。物理句柄 `Journal` 与 `VolumeLock` 保持 crate 私有，仅在 `lib.rs`/`server` 公开声明式配置类型 `StorageOptions`/`StorageLockScope`/`StorageLayout` 及默认常量。

## 子目录说明

- [journal/](journal/README.md)：`Journal` 行编解码/校验（`codec.rs`）、冷重放/尾修/惰性前缀与派生发布（`replay.rs`）及 `#[cfg(test)]` 单元测试（`tests.rs`）
- [response/](response/README.md)：模型响应物理去重编解码 `#[cfg(test)]` 测试套件

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../storage.rs](../storage.rs) | 父模块声明，重导出公开 `StorageOptions`/`StorageLockScope`/`StorageLayout`、默认常量与 crate 私有 `Journal`/`VolumeLock`/`fork` 接口 |
| [lock.rs](lock.rs) | 叶子锁模块：定义 `DEFAULT_LOCK_FILE`（`".lock"`）与 `VolumeLock`（Rust 1.89+ `File::try_lock`、`O_CLOEXEC`、进程级规范路径集合 `OWNERS`、POSIX `(dev, ino)` 防脑裂校验与并发 `NotFound` 重试） |
| [layout.rs](layout.rs) | 声明式 `StorageOptions`/`StorageLockScope`/`StorageLayout`、`SKILL_BLOBS_DIR`（`".skill-blobs"`）与碰撞守卫、`SessionPaths`、`is_valid_session_id`、零写入 `detect_storage_layout_mismatch`、底层 `FileIdentity`、只读 Schema v6 校验与持锁原子目录清理（复用 `lock::DEFAULT_LOCK_FILE`） |
| [journal.rs](journal.rs) | `Journal` 与 `JournalOpenOptions` 门面：`.jsonl` 内存投影、`append`（`write_all + sync_all`）、`snapshot`、`for_each_batch_change`、`first_matching_commit_order` 与 `close`，委托 [journal/](journal/README.md) |
| [journal_index.rs](journal_index.rs) | 显式目录与 `sessionId` 的可重建派生读索引、`manifest.json` 校验与原子发布/删除 |
| [response.rs](response.rs) | 模型响应权威 `blocks` 内联/内容寻址落盘、面向正交 `conv:<cid>:msg:<index>`/`conv:<cid>:turn:<tid>`/冻结 `request:` 的 `responseRef` 去重编码与冷重放还原校验 |
| [fork.rs](fork.rs) | 存储层会话分叉核心：静默/历史 `pointId` 切点解析、单分支与纯计费行重映射重写、必填 `continuation.digest + ".json"` 校验与引用附件硬链/复制、轻量 `skills.json` 复制原子落盘 |
