//! 新 session 扫描一次 skills 目录,正文只留在 journal 旁的私有快照。
//!
//! 声明期只记下目录与 `ids` 是否省略。这里不跟随符号链接:链接本身不进目录,
//! 也不进入它指向的树。根目录上的普通 `SKILL.md`、同名非文件、非 UTF-8 正文
//! 都拒绝这次初始化。`open`/`recover`/`rebind` 只读已经写好的快照。

use std::collections::BTreeMap;
use std::fs::FileType;
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::errors::{Error, Result};

const SKILL_FILE: &str = "SKILL.md";

/// 读目录下的普通 `SKILL.md`。
///
/// `required` 为 `None` 时目录是发现到的全部 id(排序),正文是全部。
/// 一份列表必须逐项存在,目录不扩入未列出的文件,正文也只留这些 id。
pub(crate) fn scan_skills(
    directory: &str,
    required: Option<&[String]>,
) -> Result<(Vec<String>, BTreeMap<String, String>)> {
    let root = Path::new(directory);
    let info = std::fs::symlink_metadata(root).map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            invalid()
        } else {
            storage_failed()
        }
    })?;
    if info.file_type().is_symlink() || !info.is_dir() {
        return Err(invalid());
    }
    let mut found = BTreeMap::new();
    collect(root, root, &mut found)?;
    let Some(required) = required else {
        let catalog = found.keys().cloned().collect();
        return Ok((catalog, found));
    };
    let mut bodies = BTreeMap::new();
    for id in required {
        let Some(body) = found.remove(id) else {
            return Err(invalid());
        };
        bodies.insert(id.clone(), body);
    }
    Ok((required.to_vec(), bodies))
}

/// journal 旁的 `<sessionId>.skills`。
pub(crate) fn snapshot_path(journal_path: &Path) -> PathBuf {
    let stem = journal_path
        .file_stem()
        .map(|stem| stem.to_string_lossy().into_owned())
        .unwrap_or_default();
    journal_path.with_file_name(format!("{stem}.skills"))
}

/// 原子替换这份快照。不碰 journal。
pub(crate) fn write_snapshot(
    journal_path: &Path,
    bodies: &BTreeMap<String, String>,
) -> Result<()> {
    let target = snapshot_path(journal_path);
    let temporary = target.with_file_name(format!(
        "{}.tmp",
        target
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_else(|| "skills".to_owned())
    ));
    let payload = serde_json::to_vec(bodies).map_err(|_| storage_failed())?;
    let write = (|| {
        std::fs::write(&temporary, &payload)?;
        std::fs::rename(&temporary, &target)
    })();
    if write.is_err() {
        let _ = std::fs::remove_file(&temporary);
        return Err(storage_failed());
    }
    Ok(())
}

/// 读这份 journal 对应的快照。文件不存在就是没有 skills。
pub(crate) fn load_snapshot(journal_path: &Path) -> Result<BTreeMap<String, String>> {
    let raw = match std::fs::read(snapshot_path(journal_path)) {
        Ok(raw) => raw,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(BTreeMap::new());
        }
        Err(_) => return Err(storage_failed()),
    };
    let text = std::str::from_utf8(&raw).map_err(|_| corrupt())?;
    let value: Value = serde_json::from_str(text).map_err(|_| corrupt())?;
    let Some(entries) = value.as_object() else {
        return Err(corrupt());
    };
    let mut bodies = BTreeMap::new();
    for (id, body) in entries {
        let Some(body) = body.as_str() else {
            return Err(corrupt());
        };
        bodies.insert(id.clone(), body.to_owned());
    }
    Ok(bodies)
}

/// 删掉私有快照。已经不在就不算失败。
pub(crate) fn remove_snapshot(journal_path: &Path) -> Result<()> {
    match std::fs::remove_file(snapshot_path(journal_path)) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(storage_failed()),
    }
}

fn collect(root: &Path, directory: &Path, found: &mut BTreeMap<String, String>) -> Result<()> {
    let entries = std::fs::read_dir(directory).map_err(|_| storage_failed())?;
    for entry in entries {
        let entry = entry.map_err(|_| storage_failed())?;
        let file_type = entry.file_type().map_err(|_| storage_failed())?;
        if file_type.is_symlink() {
            continue;
        }
        if entry.file_name() == SKILL_FILE {
            read_skill(root, &entry.path(), &file_type, found)?;
            continue;
        }
        if file_type.is_dir() {
            collect(root, &entry.path(), found)?;
        }
    }
    Ok(())
}

fn read_skill(
    root: &Path,
    path: &Path,
    file_type: &FileType,
    found: &mut BTreeMap<String, String>,
) -> Result<()> {
    if !file_type.is_file() {
        return Err(invalid());
    }
    let Some(parent) = path.parent() else {
        return Err(invalid());
    };
    if parent == root {
        return Err(invalid());
    }
    let raw = std::fs::read(path).map_err(|_| storage_failed())?;
    let text = String::from_utf8(raw).map_err(|_| invalid())?;
    found.insert(relative_id(root, parent)?, text);
    Ok(())
}

fn relative_id(root: &Path, parent: &Path) -> Result<String> {
    let relative = parent.strip_prefix(root).map_err(|_| invalid())?;
    let mut id = String::new();
    for component in relative.components() {
        let std::path::Component::Normal(part) = component else {
            return Err(invalid());
        };
        let part = part.to_str().ok_or_else(invalid)?;
        if !id.is_empty() {
            id.push('/');
        }
        id.push_str(part);
    }
    if id.is_empty() {
        return Err(invalid());
    }
    Ok(id)
}

fn invalid() -> Error {
    Error::new("invalid-configuration", 400)
}

fn storage_failed() -> Error {
    Error::new("storage-failed", 503)
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}
