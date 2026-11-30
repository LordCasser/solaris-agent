//! 物理存储:声明式存储布局、单 session 追加式 JSONL 日志与卷/会话级所有权锁。
//!
//! storage 负责声明式路径解析与校验、把已校验的变更批次落盘、打开时重放既有事实、
//! 修复不完整尾行（可写模式）或零副作用只读快照读取，并保证整卷或单会话同时只有
//! 一个可写宿主进程；业务语义、记录解释与恢复裁决归 session。

mod journal;
mod journal_index;
mod layout;
mod lock;
mod response;

pub use journal::{Journal, JournalOpenOptions};
pub(crate) use journal_index::remove_index_directory_at;
pub(crate) use layout::{
    SessionPaths, detect_storage_layout_mismatch, is_valid_session_id, list_stored_session_ids,
    session_paths_of, sessions_root_of, validate_storage_options,
};
pub use layout::{
    DEFAULT_JOURNAL_FILE, DEFAULT_LOCK_FILE, DEFAULT_SESSIONS_DIR, StorageLayout,
    StorageLockScope, StorageOptions,
};
pub(crate) use lock::cleanup_lock_file;
pub use lock::VolumeLock;
