//! Journal JSONL line codec, validation, record reference graph, and low-level I/O helpers.

use std::collections::HashSet;
use std::fs::File;
use std::io::{self, Write};

use serde_json::{Value, json};

use crate::errors::{Error, Result};

pub(super) const MAX_RECORD_BYTES: usize = 1024 * 1024;

/// 追加写入边界:生产实现是文件句柄,单元测试可注入失败以验证 faulted 不变量。
pub(super) trait Sink: Send {
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()>;
    fn sync_all(&mut self) -> io::Result<()>;
}

impl Sink for File {
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        Write::write_all(self, bytes)
    }

    fn sync_all(&mut self) -> io::Result<()> {
        File::sync_all(self)
    }
}


pub(super) fn fast_eligible(data: &[u8]) -> bool {
    let Some(end) = data.iter().position(|byte| *byte == b'\n') else {
        return false;
    };
    let Ok(text) = std::str::from_utf8(&data[..end]) else {
        return false;
    };
    let Ok(row) = serde_json::from_str::<Value>(text) else {
        return false;
    };
    row["changes"].as_array().is_some_and(|changes| {
        changes.iter().any(|change| {
            change["id"] == "session"
                && matches!(
                    change["value"]["kind"].as_str(),
                    Some("loop" | "generation")
                )
        })
    })
}

pub(super) fn physical_batch(row: &Value) -> Result<Vec<(String, Value)>> {
    let changes = row["changes"].as_array().ok_or_else(corrupt_session)?;
    Ok(changes
        .iter()
        .map(|change| {
            (
                change["id"].as_str().unwrap_or_default().to_owned(),
                change["value"].clone(),
            )
        })
        .collect())
}

pub(super) fn closure_ids(changes: &[Value], id: &str) -> HashSet<String> {
    let mut closure = HashSet::from([id.to_owned()]);
    let mut grew = true;
    while grew {
        grew = false;
        for change in changes {
            let change_id = change["id"].as_str().unwrap_or_default();
            if !closure.contains(change_id) {
                continue;
            }
            let (refs, _) = collect_codec_refs(std::slice::from_ref(change));
            for ref_id in refs {
                if changes.iter().any(|candidate| candidate["id"] == ref_id)
                    && closure.insert(ref_id)
                {
                    grew = true;
                }
            }
        }
    }
    closure
}

pub(super) fn collect_codec_refs(changes: &[Value]) -> (HashSet<String>, bool) {
    let mut ids = HashSet::new();
    let mut timeline = false;
    for change in changes {
        let id = change["id"].as_str().unwrap_or_default();
        let value = &change["value"];
        if !value.is_object() {
            continue;
        }
        if let Some(rest) = id.strip_prefix("request:") {
            let _ = rest;
            let Some(messages) = value.get("messages").and_then(Value::as_array) else {
                continue;
            };
            let source = value
                .get("historySource")
                .filter(|source| source.is_object());
            let source_key = source.and_then(|source| nonempty(source.get("conversationKey")));
            let source_cid = source.and_then(|source| nonempty(source.get("conversationId")));
            for message in messages {
                let Some(reference) = message
                    .as_object()
                    .and_then(|message| nonempty(message.get("responseRef")))
                else {
                    continue;
                };
                if let (Some(key), Some(cid), Some(index)) = (
                    source_key,
                    source_cid,
                    message.get("index").and_then(Value::as_u64),
                ) {
                    let message_id = if key == "conversation" {
                        format!("message:{index}")
                    } else {
                        format!("message:{cid}:{index}")
                    };
                    ids.insert(message_id);
                }
                ids.insert(format!("request:{reference}"));
            }
        } else if let Some(rest) = id.strip_prefix("attempt:") {
            if value.get("responseRef").is_some() {
                let reference = rest.rsplit_once(':').map(|(head, _)| head).unwrap_or(rest);
                ids.insert(format!("request:{reference}"));
            }
        } else if id.starts_with("message:") || id.starts_with("turn:") {
            if let Some(reference) = nonempty(value.get("responseRef")) {
                ids.insert(format!("request:{reference}"));
            }
        } else if id == "workflow" {
            if let Some(requests) = value.get("requests").and_then(Value::as_object) {
                for entry in requests.values() {
                    if let Some(reference) = nonempty(entry.get("responseRef")) {
                        ids.insert(format!("request:{reference}"));
                        timeline = true;
                    }
                }
            }
            if let Some(reference) = nonempty(value.get("inputRef")) {
                ids.insert(format!("input:{reference}"));
            }
            ids.insert("session".to_owned());
        }
    }
    (ids, timeline)
}

pub(super) fn nonempty(value: Option<&Value>) -> Option<&str> {
    value
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
}

pub(super) fn read_exact_at(file: &File, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.read_at(buffer, offset)
    }
    #[cfg(not(unix))]
    {
        use std::io::{Read, Seek, SeekFrom};
        let mut file = file.try_clone()?;
        file.seek(SeekFrom::Start(offset))?;
        file.read(buffer)
    }
}

/// 一次写入加落盘;两步任一失败都不算这一批已提交。
pub(super) fn write_batch(handle: &mut Box<dyn Sink>, bytes: &[u8]) -> io::Result<()> {
    handle.write_all(bytes)?;
    handle.sync_all()
}

/// 解析一行重放记录;任何偏离批次形状都按损坏处理。
pub(super) fn changes_of(row: &Value) -> &[Value] {
    row["changes"].as_array().map(Vec::as_slice).unwrap_or(&[])
}

pub(super) fn decode(line: &str, expected_seq: u64) -> Result<Value> {
    let row: Value = serde_json::from_str(line).map_err(|_| corrupt_session())?;
    if row["version"].as_u64() != Some(1) || row["seq"].as_u64() != Some(expected_seq) {
        return Err(corrupt_session());
    }
    let Some(changes) = row["changes"].as_array() else {
        return Err(corrupt_session());
    };
    for change in changes {
        if !change.is_object() || !change["id"].is_string() || change.get("value").is_none() {
            return Err(corrupt_session());
        }
    }
    Ok(row)
}

/// 序列化一个提交批;非 JSON 值或超出单行上限在此拒绝。
pub(super) fn encode_line(seq: u64, changes: &[Value]) -> Result<String> {
    let line = json!({"version": 1, "seq": seq, "changes": changes});
    let text = serde_json::to_string(&line).map_err(|_| Error::new("invalid-json", 400))?;
    if text.len() + 1 > MAX_RECORD_BYTES {
        return Err(Error::new("record-too-large", 413));
    }
    Ok(text)
}

/// 每个变更必须是带合法 id 与 value 的对象,且批内 id 唯一。
pub(super) fn validate_changes(changes: &[Value]) -> Result<()> {
    if changes.is_empty() {
        return Err(Error::new("invalid-change", 400));
    }
    let mut ids = Vec::with_capacity(changes.len());
    for change in changes {
        let id = change["id"].as_str().filter(|id| valid_id(id));
        let Some(id) = id.filter(|_| change.get("value").is_some()) else {
            return Err(Error::new("invalid-change", 400));
        };
        if ids.contains(&id) {
            return Err(Error::new("invalid-change", 400));
        }
        ids.push(id);
    }
    Ok(())
}

/// 变更 id 形状:非空、ASCII 字母数字起始,后续允许 `-`/`_`/`.`/`:`。
pub(super) fn valid_id(id: &str) -> bool {
    let head_ok = id.chars().next().is_some_and(|c| c.is_ascii_alphanumeric());
    head_ok
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | ':'))
}

/// 完整区域内任何坏行:拒绝且不修复。
pub(super) fn corrupt_session() -> Error {
    Error::new("corrupt-session", 503)
}

/// 读写失败:调用方可重试,不改变已有事实。
pub(super) fn storage_failed() -> Error {
    Error::new("storage-failed", 503)
}

