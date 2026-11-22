//! 新 session 扫描一次 skills 目录,正文只留在 journal 旁的私有快照。
//!
//! 声明期只记下目录与 `ids` 是否省略。这里不跟随符号链接:链接本身不进目录,
//! 也不进入它指向的树。根目录上的普通 `SKILL.md`、同名非文件、非 UTF-8 正文
//! 都拒绝这次初始化。`open`/`recover`/`rebind` 只读已经写好的快照。

use std::collections::{BTreeMap, HashSet};
use std::fs::FileType;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use crate::definitions::DiscoverableSkillEntry;
use crate::definitions::provider::SAFE_INTEGER;
use crate::errors::{Error, Result};

const SKILL_FILE: &str = "SKILL.md";
const SNAPSHOT_VERSION: u64 = 1;
const CATALOG_KEYS: [&str; 4] = ["version", "catalogBudgetTokens", "bodies", "discoverable"];
const ENTRY_KEYS: [&str; 3] = ["id", "description", "whenToUse"];

/// 一个 session 冻结的私有可发现技能目录。空表表示关闭发现。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct SkillCatalog {
    pub entries: Vec<DiscoverableSkillEntry>,
    pub catalog_budget_tokens: u64,
}

/// 从 `<sessionId>.skills` 加载出的全部私有技能事实。
#[derive(Clone, Debug, Default)]
pub(crate) struct LoadedSkills {
    pub bodies: BTreeMap<String, String>,
    pub catalog: SkillCatalog,
}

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

/// 原子替换这份快照(旧版纯 id→正文 映射)。不碰 journal。
pub(crate) fn write_snapshot(journal_path: &Path, bodies: &BTreeMap<String, String>) -> Result<()> {
    write_snapshot_value(journal_path, &json!(bodies))
}

/// 原子替换这份带可发现目录的版本化快照。不碰 journal。
pub(crate) fn write_catalog_snapshot(
    journal_path: &Path,
    bodies: &BTreeMap<String, String>,
    entries: &[DiscoverableSkillEntry],
    catalog_budget_tokens: u64,
) -> Result<()> {
    let discoverable: Vec<Value> = entries
        .iter()
        .map(|entry| {
            json!({
                "id": entry.id,
                "description": entry.description,
                "whenToUse": entry.when_to_use,
            })
        })
        .collect();
    write_snapshot_value(
        journal_path,
        &json!({
            "version": SNAPSHOT_VERSION,
            "catalogBudgetTokens": catalog_budget_tokens,
            "bodies": bodies,
            "discoverable": discoverable,
        }),
    )
}

fn write_snapshot_value(journal_path: &Path, value: &Value) -> Result<()> {
    let target = snapshot_path(journal_path);
    let temporary = target.with_file_name(format!(
        "{}.tmp",
        target
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_else(|| "skills".to_owned())
    ));
    let payload = serde_json::to_vec(value).map_err(|_| storage_failed())?;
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
///
/// 纯 id→正文 映射是旧快照(发现保持关闭)。版本化目录必须包含完整的元数据、正文与预算,
/// 缺项或损坏一律按 `corrupt-session` 拒绝,不回读部署目录修补。
pub(crate) fn load_snapshot(journal_path: &Path) -> Result<LoadedSkills> {
    let raw = match std::fs::read(snapshot_path(journal_path)) {
        Ok(raw) => raw,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(LoadedSkills::default());
        }
        Err(_) => return Err(storage_failed()),
    };
    let text = std::str::from_utf8(&raw).map_err(|_| corrupt())?;
    let value: Value = serde_json::from_str(text).map_err(|_| corrupt())?;
    let Some(fields) = value.as_object() else {
        return Err(corrupt());
    };
    if fields.values().all(Value::is_string) {
        let mut bodies = BTreeMap::new();
        for (id, body) in fields {
            bodies.insert(id.clone(), body.as_str().ok_or_else(corrupt)?.to_owned());
        }
        return Ok(LoadedSkills {
            bodies,
            catalog: SkillCatalog::default(),
        });
    }
    if fields.len() != CATALOG_KEYS.len()
        || !CATALOG_KEYS.iter().all(|key| fields.contains_key(*key))
    {
        return Err(corrupt());
    }
    if safe_integer(&fields["version"], 1) != Some(SNAPSHOT_VERSION) {
        return Err(corrupt());
    }
    let catalog_budget_tokens =
        safe_integer(&fields["catalogBudgetTokens"], 1).ok_or_else(corrupt)?;
    let Some(raw_bodies) = fields["bodies"].as_object() else {
        return Err(corrupt());
    };
    let mut bodies = BTreeMap::new();
    for (id, body) in raw_bodies {
        let Some(body) = body.as_str() else {
            return Err(corrupt());
        };
        bodies.insert(id.clone(), body.to_owned());
    }
    let Some(raw_entries) = fields["discoverable"].as_array() else {
        return Err(corrupt());
    };
    let mut entries = Vec::with_capacity(raw_entries.len());
    let mut seen = HashSet::with_capacity(raw_entries.len());
    for item in raw_entries {
        let Some(obj) = item.as_object() else {
            return Err(corrupt());
        };
        if obj.len() != ENTRY_KEYS.len() || !ENTRY_KEYS.iter().all(|key| obj.contains_key(*key)) {
            return Err(corrupt());
        }
        let id = obj["id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(corrupt)?;
        let description = obj["description"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(corrupt)?;
        let when_to_use = obj["whenToUse"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(corrupt)?;
        if !seen.insert(id) || !bodies.contains_key(id) {
            return Err(corrupt());
        }
        entries.push(DiscoverableSkillEntry {
            id: id.to_owned(),
            description: description.to_owned(),
            when_to_use: when_to_use.to_owned(),
        });
    }
    Ok(LoadedSkills {
        bodies,
        catalog: SkillCatalog {
            entries,
            catalog_budget_tokens,
        },
    })
}

fn safe_integer(value: &Value, floor: u64) -> Option<u64> {
    value
        .as_u64()
        .filter(|number| floor <= *number && *number <= SAFE_INTEGER)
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
