//! 工具证据:内联值、内容寻址 artifact 与有界读取。

use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use sha2::{Digest, Sha256};

/// 内联证据的字节上限;超限写 artifact 文件。
pub(crate) const INLINE_LIMIT: usize = 8192;

/// 一个 session 的 artifact 目录:与日志文件同级,名为 `<sessionId>.artifacts`。
pub(crate) fn artifacts_dir(journal_path: &Path) -> PathBuf {
    journal_path.with_file_name(format!(
        "{}.artifacts",
        journal_path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .unwrap_or_default()
    ))
}

/// 序列化一次工具返回值。
///
/// serde_json 的 `Value` 本身只能是合法 JSON;NaN/Infinity 无法进入,所以
/// 这里不会出现 Python 侧的非 JSON 值失败路径。
pub(crate) fn serialize(value: &Value) -> Vec<u8> {
    serde_json::to_vec(value).unwrap_or_default()
}

/// 一个内联值的内容地址:它作为 artifact 存放时的 sha256。
///
/// 内联值按内容寻址,所以后补物化的投影 artifact 解析到同一次调用。
pub(crate) fn ref_for(value: &Value) -> String {
    format!("{:x}", Sha256::digest(serialize(value)))
}

/// 把一个内联值物化为 artifact 并返回内容地址;幂等。
///
/// 用于证据仍内联而投影超出上限的场景:截断标记携带模型实际可读回的引用,
/// 而不是一个死标记。
pub(crate) fn materialize(value: &Value, directory: &Path) -> Result<String> {
    let data = serialize(value);
    let reference = format!("{:x}", Sha256::digest(&data));
    write_artifact(directory, &reference, &data)?;
    Ok(reference)
}

/// 一次已提交调用可暴露读取的全部 artifact 引用。
///
/// 参数、快照与证据是调用按引用存放内容的三处;内联值的内容地址即其
/// sha256,后补物化的投影因此也解析到这次调用。标记只在它**就是**运行时
/// 写下的引用形态时才算数:普通参数恰好带 `argumentsRef` 键不使其目标可读。
pub(crate) fn owned_refs(record: &Value) -> Vec<String> {
    let mut refs = Vec::new();
    if let Some(raw) = record["rawArguments"].as_str() {
        refs.extend(marker_ref(&json!(raw), "argumentsRef"));
    }
    if record["prepared"].is_object() {
        refs.extend(marker_ref(&record["prepared"], "preparedRef"));
    }
    let evidence_record = &record["evidence"];
    if evidence_record.is_object() {
        if let Some(reference) = evidence_record["artifactRef"].as_str() {
            refs.push(reference.to_owned());
        }
        if evidence_record.get("value").is_some() {
            refs.push(ref_for(&evidence_record["value"]));
        }
    }
    let mut unique = Vec::new();
    for reference in refs {
        if !unique.contains(&reference) {
            unique.push(reference);
        }
    }
    unique
}

/// 持久化的模型原文。
///
/// 内联串原样返回。`{"argumentsRef","bytes"}` 标记从 artifact 读回
/// `receipt::reference_arguments` 写下的 JSON 字符串。文件缺失、摘要不符、
/// 声明长度不符或内容不是那份字符串，都是 `corrupt-session`：调用方不得
/// 改用标记本身去授权或构图。
pub(crate) fn restore_arguments(directory: &Path, persisted: &str) -> Result<String> {
    let Some(marker) = arguments_marker(persisted) else {
        return Ok(persisted.to_owned());
    };
    let (reference, bytes) = marker?;
    let data = read(directory, &reference).map_err(|_| corrupt_session())?;
    if u64::try_from(data.len()).ok() != Some(bytes) {
        return Err(corrupt_session());
    }
    match serde_json::from_slice::<Value>(&data) {
        Ok(Value::String(text)) => Ok(text),
        _ => Err(corrupt_session()),
    }
}

fn corrupt_session() -> Error {
    Error::new("corrupt-session", 503)
}

/// `None` 不是标记。`Some(Err)` 是标记但字段损坏。
fn arguments_marker(persisted: &str) -> Option<Result<(String, u64)>> {
    let value = serde_json::from_str::<Value>(persisted).ok()?;
    let fields = value.as_object()?;
    if fields.len() != 2 || !fields.contains_key("argumentsRef") || !fields.contains_key("bytes") {
        return None;
    }
    let Some(reference) = fields.get("argumentsRef").and_then(Value::as_str) else {
        return Some(Err(corrupt_session()));
    };
    let Some(bytes) = fields.get("bytes").and_then(Value::as_u64) else {
        return Some(Err(corrupt_session()));
    };
    Some(Ok((reference.to_owned(), bytes)))
}

/// 一个引用标记形态的内容地址;不是该精确形态时为空。
fn marker_ref(value: &Value, key: &str) -> Vec<String> {
    let parsed = match value {
        Value::String(text) => serde_json::from_str::<Value>(text).ok(),
        other => Some(other.clone()),
    };
    let Some(fields) = parsed.and_then(|parsed| parsed.as_object().cloned()) else {
        return Vec::new();
    };
    let exact = fields.len() == 2 && fields.contains_key(key) && fields.contains_key("bytes");
    fields
        .get(key)
        .and_then(Value::as_str)
        .filter(|_| exact)
        .map(|reference| vec![reference.to_owned()])
        .unwrap_or_default()
}

/// 构造一次调用的证据记录:小值内联 `{value}`,超限写 artifact 并记引用。
pub(crate) fn shape(value: &Value, directory: &Path) -> Result<Value> {
    let data = serialize(value);
    if data.len() <= INLINE_LIMIT {
        return Ok(serde_json::json!({"value": value}));
    }
    let digest = Sha256::digest(&data);
    let reference = format!("{digest:x}");
    write_artifact(directory, &reference, &data)?;
    Ok(serde_json::json!({"artifactRef": reference, "bytes": data.len()}))
}

/// 按内容地址持久化一个 artifact 文件;幂等。
pub(crate) fn write_artifact(directory: &Path, digest: &str, data: &[u8]) -> Result<()> {
    let failed = || Error::new("storage-failed", 503);
    std::fs::create_dir_all(directory).map_err(|_| failed())?;
    let path = directory.join(format!("{digest}.json"));
    if !path.exists() && std::fs::write(&path, data).is_err() {
        return Err(failed());
    }
    Ok(())
}

/// 读回一个 artifact 的字节,并复核其内容地址。
///
/// 引用形状不对、文件缺失或内容与地址不符都是 `artifact-not-found`,不
/// 猜测替换来源。
pub(crate) fn read(directory: &Path, artifact_ref: &str) -> Result<Vec<u8>> {
    let missing = || Error::new("artifact-not-found", 503);
    let lowercase_hex = |c: char| c.is_ascii_digit() || ('a'..='f').contains(&c);
    if artifact_ref.len() != 64 || !artifact_ref.chars().all(lowercase_hex) {
        return Err(missing());
    }
    let data =
        std::fs::read(directory.join(format!("{artifact_ref}.json"))).map_err(|_| missing())?;
    if format!("{:x}", Sha256::digest(&data)) != artifact_ref {
        return Err(missing());
    }
    Ok(data)
}

#[cfg(test)]
mod tests {
    use super::{INLINE_LIMIT, artifacts_dir, read, restore_arguments, serialize, shape};
    use serde_json::json;
    use sha2::{Digest, Sha256};

    #[test]
    fn small_values_stay_inline_and_big_values_become_artifacts() {
        let directory = tempfile::tempdir().unwrap();
        let small = shape(&json!({"echo": "hi"}), directory.path()).unwrap();
        assert_eq!(small, json!({"value": {"echo": "hi"}}));
        let blob = "x".repeat(INLINE_LIMIT);
        let big = shape(&json!({"blob": blob}), directory.path()).unwrap();
        let reference = big["artifactRef"].as_str().unwrap().to_owned();
        assert_eq!(big["bytes"], serialize(&json!({"blob": blob})).len() as u64);
        let written = std::fs::read(directory.path().join(format!("{reference}.json"))).unwrap();
        assert_eq!(written, serialize(&json!({"blob": blob})), "内容寻址幂等");
        shape(&json!({"blob": blob}), directory.path()).unwrap();
        let restored = read(directory.path(), &reference).unwrap();
        assert_eq!(restored, written);
    }

    #[test]
    fn unknown_or_corrupt_references_are_not_found() {
        let directory = tempfile::tempdir().unwrap();
        assert_eq!(
            read(directory.path(), "nope").unwrap_err().code,
            "artifact-not-found"
        );
        let reference = format!("{:x}", Sha256::digest(b"real"));
        std::fs::write(
            directory.path().join(format!("{reference}.json")),
            b"tampered",
        )
        .unwrap();
        assert_eq!(
            read(directory.path(), &reference).unwrap_err().code,
            "artifact-not-found"
        );
    }

    #[test]
    fn referenced_arguments_restore_to_the_original_and_a_missing_file_is_corrupt() {
        let directory = tempfile::tempdir().unwrap();
        let raw = format!("{}{{\"a\":1}}", " ".repeat(70 * 1024));
        let stored =
            crate::core::tool::receipt::reference_arguments(&raw, directory.path()).unwrap();
        let persisted = stored.as_str().unwrap();
        assert!(persisted.contains("argumentsRef"));
        assert_eq!(restore_arguments(directory.path(), persisted).unwrap(), raw);
        assert_eq!(
            restore_arguments(directory.path(), &raw).unwrap(),
            raw,
            "inline text is not a marker"
        );
        std::fs::remove_dir_all(directory.path()).unwrap();
        assert_eq!(
            restore_arguments(directory.path(), persisted)
                .unwrap_err()
                .code,
            "corrupt-session"
        );
    }

    #[test]
    fn the_artifacts_directory_sits_beside_the_journal() {
        let dir = artifacts_dir(std::path::Path::new("/data/chat/s1.jsonl"));
        assert_eq!(dir, std::path::Path::new("/data/chat/s1.artifacts"));
    }
}
