//! 物理存储:单 session 的追加式 JSONL 日志与数据卷所有权锁。
//!
//! storage 负责把已校验的变更批次落盘、打开时重放既有事实、修复不完整
//! 尾行,并保证一个可写卷同时只有一个宿主进程;业务语义、记录解释与恢复
//! 裁决归 session。

mod journal;
mod journal_index;
mod lock;
mod response;

pub use journal::Journal;
pub(crate) use journal_index::{remove_index_directory, value_digest};
pub use lock::VolumeLock;
