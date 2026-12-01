//! 物理存储:声明式存储布局、单 session 追加式 JSONL 日志、存储层分叉与卷/会话级所有权锁。
//!
//! storage 负责声明式路径解析与校验、把已校验的变更批次落盘、打开时重放既有事实、
//! 修复不完整尾行（可写模式）或零副作用只读快照读取、单分支 JSONL 分叉重写，并保证整卷
//! 或单会话同时只有一个可写宿主进程；业务语义、记录解释与恢复裁决归 runtime / session。

pub(crate) mod fork;
mod journal;
pub(crate) mod journal_index;
mod layout;
mod lock;
mod response;

pub(crate) use journal::MsgSlot;
pub use journal::{Journal, JournalOpenOptions};
pub(crate) use layout::{
    FileIdentity, FirstLineSummaryCheck, SessionPaths, detect_storage_layout_mismatch,
    file_identity, inspect_first_line_for_summary, is_valid_session_id, list_stored_session_ids,
    locked_cleanup_session_paths, session_paths_of, sessions_root_of, skill_blobs_dir_of,
    validate_storage_options, verify_readonly_meta_from_file, verify_readonly_meta_from_path,
};
pub use layout::{
    DEFAULT_JOURNAL_FILE, DEFAULT_LOCK_FILE, DEFAULT_SESSIONS_DIR, StorageLayout,
    StorageLockScope, StorageOptions,
};
pub(crate) use lock::cleanup_lock_file;
pub use lock::VolumeLock;
