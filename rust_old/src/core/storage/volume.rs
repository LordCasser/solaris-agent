use std::{
    fs::{File, OpenOptions, TryLockError},
    path::Path,
};

use serde_json::json;

use crate::{Error, Result};

pub(crate) struct VolumeOwner {
    _file: File,
}

impl VolumeOwner {
    pub(crate) fn acquire(data_dir: &Path) -> Result<Self> {
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(data_dir.join(".solaris-agent.lock"))
            .map_err(|_| Error::new("storage-failed", 503))?;
        match file.try_lock() {
            Ok(()) => Ok(Self { _file: file }),
            Err(TryLockError::WouldBlock) => Err(Error::new("volume-already-open", 409)
                .with_details(json!({"constraint":"storage-owner"}))),
            Err(TryLockError::Error(_)) => Err(Error::new("storage-failed", 503)),
        }
    }
}
