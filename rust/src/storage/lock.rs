//! 数据卷所有权锁:一个可写卷同时只允许一个宿主进程。

use std::fs::{File, OpenOptions, TryLockError};
use std::path::Path;

use serde_json::json;

use crate::errors::{Error, Result};

const LOCK_NAME: &str = ".solaris-agent.lock";

/// 覆盖服务生命周期的卷独占锁:持有期间锁住 `<dataDir>/.solaris-agent.lock`。
///
/// 用 `std::fs::File::try_lock`(Rust 1.89 起稳定,Unix 上是 `flock`):
/// 所有权属于打开的文件描述,由 `VolumeLock` 自己的生存期界定——显式
/// [`close`](Self::close)、持有方被 drop 或进程异常退出都释放,因此锁文件
/// 保留、不需要按 PID 或超时猜测失效,也没有离开作用域却仍占着卷的状态。
/// 锁只约束协作进程,不构成跨主机或分布式锁承诺。
pub struct VolumeLock {
    /// 文件描述关闭即释放;`None` 表示所有权已显式释放。
    handle: Option<File>,
}

impl VolumeLock {
    /// 取得数据卷独占所有权;已被其他进程持有时拒绝成为 owner。
    pub fn acquire(directory: &Path) -> Result<Self> {
        let path = directory.join(LOCK_NAME);
        let handle = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|_| storage_failed())?;
        match handle.try_lock() {
            Ok(()) => Ok(Self {
                handle: Some(handle),
            }),
            Err(TryLockError::WouldBlock) => Err(Error::new("volume-already-open", 409)
                .with_details(json!({"constraint": "storage-owner"}))),
            Err(TryLockError::Error(_)) => Err(storage_failed()),
        }
    }

    /// 释放卷所有权,之后其他进程可成为 owner;锁文件本身保留。
    pub fn close(&mut self) {
        self.handle = None;
    }
}

/// 锁文件的读写失败:不是所有权冲突,也不是可修复的卷内容问题。
fn storage_failed() -> Error {
    Error::new("storage-failed", 503)
}
