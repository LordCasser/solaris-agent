//! 工具证据:内联值、内容寻址 artifact 与有界读取。

use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use sha2::{Digest, Sha256};

/// 内联证据的字节上限;超限写 artifact 文件。
pub(crate) const INLINE_LIMIT: usize = 8192;

/// 单次 `read_artifact` 切片与完整页 JSON 回执的 UTF-8 字节上限。
pub(crate) const MAX_READ_BYTES: usize = 8192;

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

/// 一段 UTF-8 的内容地址。
pub(crate) fn digest_of(data: &[u8]) -> String {
    format!("{:x}", Sha256::digest(data))
}

/// 一个内联值的内容地址:它作为 artifact 存放时的 sha256。
///
/// 内联值按内容寻址,所以后补物化的投影 artifact 解析到同一次调用。
pub(crate) fn ref_for(value: &Value) -> String {
    digest_of(&serialize(value))
}

/// 截断展示正文的表示种类。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ContinuationKind {
    Evidence,
    Projection,
}

impl ContinuationKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Evidence => "evidence",
            Self::Projection => "projection",
        }
    }
}

/// 省略了展示后缀时,与回执同批提交的生产者关联。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Continuation {
    pub p1: String,
    pub kind: ContinuationKind,
    pub bytes: u64,
    pub digest: String,
}

impl Continuation {
    /// call 记录上的可选字段。缺省表示没有省略后缀。
    pub(crate) fn record(&self) -> Value {
        json!({
            "p1": self.p1,
            "kind": self.kind.as_str(),
            "bytes": self.bytes,
            "digest": self.digest,
        })
    }
}

/// 是否为 64 位小写十六进制内容地址。
pub(crate) fn is_artifact_ref(reference: &str) -> bool {
    let lowercase_hex = |c: char| c.is_ascii_digit() || ('a'..='f').contains(&c);
    reference.len() == 64 && reference.chars().all(lowercase_hex)
}

/// 是否为 `p1.` 加 64 位小写十六进制的生产者定位符。
pub(crate) fn is_continuation_ref(reference: &str) -> bool {
    reference.strip_prefix("p1.").is_some_and(is_artifact_ref)
}

/// 一次 `read_artifact` 返回给模型的完整页对象。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ArtifactPage {
    pub artifact_ref: String,
    pub text: String,
    pub next_offset: usize,
    pub done: bool,
}

impl ArtifactPage {
    /// 页对象对应的内联证据值。
    pub(crate) fn value(&self) -> Value {
        json!({
            "artifactRef": self.artifact_ref,
            "text": self.text,
            "nextOffset": self.next_offset,
            "done": self.done,
        })
    }

    fn encode_json(&self) -> Result<String> {
        let artifact_ref =
            serde_json::to_string(&self.artifact_ref).map_err(|_| invalid_arguments())?;
        let text = serde_json::to_string(&self.text).map_err(|_| invalid_arguments())?;
        Ok(format!(
            "{{\"artifactRef\":{artifact_ref},\"text\":{text},\"nextOffset\":{},\"done\":{}}}",
            self.next_offset, self.done
        ))
    }
}

/// 一页完整有界 JSON 回执及其最终序列化正文。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct EncodedArtifactPage {
    pub page: ArtifactPage,
    pub content: String,
}

/// 一次截断展示的生产者定位符。
///
/// `p1.` 加 SHA-256(`p1`、session id、callRef、kind,各以 NUL 分隔)。同一组
/// 输入总是同一个定位符;它不是文件名,字节仍按内容摘要存放,定位符只从已提交
/// 的 call 记录认领。
pub(crate) fn producer_ref(session_id: &str, call_ref: &str, kind: ContinuationKind) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"p1\0");
    hasher.update(session_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(call_ref.as_bytes());
    hasher.update(b"\0");
    hasher.update(kind.as_str().as_bytes());
    format!("p1.{:x}", hasher.finalize())
}

/// 截断展示正文的字节落在哪。
///
/// 展示字节的摘要与已有证据附件相同就复用该文件;否则按摘要另存展示字符串
/// 自己的 UTF-8,不再做一次 JSON 序列化。内联证据保持内联。
pub(crate) fn address_display(
    directory: &Path,
    evidence_record: &Value,
    display: &str,
) -> Result<(ContinuationKind, String)> {
    let digest = digest_of(display.as_bytes());
    if evidence_record["artifactRef"].as_str() == Some(digest.as_str()) {
        return Ok((ContinuationKind::Evidence, digest));
    }
    write_artifact(directory, &digest, display.as_bytes())?;
    Ok((ContinuationKind::Projection, digest))
}

/// 把一个内联值物化为 artifact 并返回内容地址;幂等。
///
/// 业务成功回执不再走这里。没有生产者定位符的投影(协调恢复路径)仍命名原值:
/// 它不能在没有 call 关联时发布 `p1.` 标记。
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
    if let Some(p1) = record
        .get("continuation")
        .and_then(|continuation| continuation.get("p1"))
        .and_then(Value::as_str)
        .filter(|p1| is_continuation_ref(p1))
    {
        refs.push(p1.to_owned());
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
    if !is_artifact_ref(artifact_ref) {
        return Err(missing());
    }
    let data =
        std::fs::read(directory.join(format!("{artifact_ref}.json"))).map_err(|_| missing())?;
    if format!("{:x}", Sha256::digest(&data)) != artifact_ref {
        return Err(missing());
    }
    Ok(data)
}

/// 读回一条已授权 `continuation` 对应的字节,并核验摘要与声明长度。
///
/// `kind` 为 `evidence` 或 `projection` 均按 `continuation.digest` 读取并校验
/// sha256 与 `continuation.bytes`;文件缺失、摘要不符或长度不符均返回
/// `artifact-unavailable`(503),与不可寻址的 `artifact-not-found` 严格区分。
pub(crate) fn continuation_bytes(directory: &Path, continuation: &Continuation) -> Result<Vec<u8>> {
    let unavailable = || Error::new("artifact-unavailable", 503);
    let data = read(directory, &continuation.digest).map_err(|_| unavailable())?;
    if u64::try_from(data.len()).ok() != Some(continuation.bytes) {
        return Err(unavailable());
    }
    Ok(data)
}

/// 读取并编码一页最终的 `read_artifact` JSON 回执(同时支持裸引用与 `p1.`)。
pub(crate) fn read_artifact_page(
    directory: &Path,
    artifact_ref: &str,
    offset: usize,
    limit: usize,
    continuation: Option<&Continuation>,
) -> Result<EncodedArtifactPage> {
    if !(1..=MAX_READ_BYTES).contains(&limit) {
        return Err(invalid_arguments());
    }
    let data = match continuation {
        Some(continuation) => continuation_bytes(directory, continuation)?,
        None => read(directory, artifact_ref)?,
    };
    encode_artifact_page(&data, artifact_ref, offset, limit, MAX_READ_BYTES)
}

/// 从原始 UTF-8 字节直接构造一页完整有界 JSON 回执。
///
/// 切片同时满足 `limit`(原始 UTF-8 字节上限,1..=8192)与 `max_json_bytes`(整份
/// JSON 工具回执的 UTF-8 字节上限,8192)。起点向前对齐到下一个完整码点,终点
/// 回退到完整码点边界,页首与中途的 U+FEFF 均原样保留。`offset == data.len()`
/// 返回空 `text` 与 `done=true`;非尾页必须至少推进一个完整码点,否则返回
/// `invalid-arguments`。
pub(crate) fn encode_artifact_page(
    data: &[u8],
    artifact_ref: &str,
    offset: usize,
    limit: usize,
    max_json_bytes: usize,
) -> Result<EncodedArtifactPage> {
    if !(1..=MAX_READ_BYTES).contains(&limit) {
        return Err(invalid_arguments());
    }
    let start = align_start(data, offset)?;
    if start == data.len() {
        let empty = build_page(data, artifact_ref, start, start)?;
        if empty.content.len() > max_json_bytes {
            return Err(invalid_arguments());
        }
        return Ok(empty);
    }
    let max_end = align_end(data, start, limit);
    if max_end == start {
        return Err(invalid_arguments());
    }
    let full = build_page(data, artifact_ref, start, max_end)?;
    if full.content.len() <= max_json_bytes {
        return Ok(full);
    }
    let boundaries: Vec<usize> = full
        .page
        .text
        .char_indices()
        .skip(1)
        .map(|(pos, _)| start + pos)
        .collect();
    let mut lo = 0usize;
    let mut hi = boundaries.len();
    let mut best: Option<EncodedArtifactPage> = None;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let candidate = build_page(data, artifact_ref, start, boundaries[mid])?;
        if candidate.content.len() <= max_json_bytes {
            best = Some(candidate);
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    best.ok_or_else(invalid_arguments)
}

fn build_page(
    data: &[u8],
    artifact_ref: &str,
    start: usize,
    end: usize,
) -> Result<EncodedArtifactPage> {
    let text = std::str::from_utf8(&data[start..end])
        .map_err(|_| invalid_arguments())?
        .to_owned();
    let page = ArtifactPage {
        artifact_ref: artifact_ref.to_owned(),
        text,
        next_offset: end,
        done: end >= data.len(),
    };
    let content = page.encode_json()?;
    Ok(EncodedArtifactPage { page, content })
}

/// 请求下标向前对齐到下一个完整码点起点;越界返回 `invalid-arguments`。
fn align_start(data: &[u8], mut offset: usize) -> Result<usize> {
    if offset > data.len() {
        return Err(invalid_arguments());
    }
    while offset < data.len() && data[offset] & 0xC0 == 0x80 {
        offset += 1;
    }
    Ok(offset)
}

/// 分片的终点,回退到完整码点边界。
fn align_end(data: &[u8], start: usize, limit: usize) -> usize {
    let mut end = start.saturating_add(limit).min(data.len());
    while end > start && end < data.len() && data[end] & 0xC0 == 0x80 {
        end -= 1;
    }
    end
}

fn invalid_arguments() -> Error {
    Error::new("invalid-arguments", 400)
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
    fn producer_ref_is_the_nul_separated_digest_and_display_bytes_are_reused_or_stored() {
        let session = "11111111-1111-4111-8111-111111111111";
        let call = "22222222-2222-4222-8222-222222222222";
        let other = "33333333-3333-4333-8333-333333333333";
        let hashed = |kind: &str, call_ref: &str| {
            let mut hasher = Sha256::new();
            hasher.update(format!("p1\0{session}\0{call_ref}\0{kind}").as_bytes());
            format!("p1.{:x}", hasher.finalize())
        };
        assert_eq!(
            super::producer_ref(session, call, super::ContinuationKind::Evidence),
            hashed("evidence", call)
        );
        assert_eq!(
            super::producer_ref(session, call, super::ContinuationKind::Projection),
            hashed("projection", call)
        );
        assert_ne!(
            super::producer_ref(session, call, super::ContinuationKind::Evidence),
            super::producer_ref(session, other, super::ContinuationKind::Evidence)
        );
        let directory = tempfile::tempdir().unwrap();
        let display = "报告\n\"引号\"\\反斜线";
        let digest = super::digest_of(display.as_bytes());
        let reused = super::address_display(
            directory.path(),
            &json!({"artifactRef": digest, "bytes": display.len()}),
            display,
        )
        .unwrap();
        assert_eq!(reused, (super::ContinuationKind::Evidence, digest.clone()));
        assert!(directory.path().read_dir().unwrap().next().is_none());
        let stored =
            super::address_display(directory.path(), &json!({"value": {"n": 1}}), display).unwrap();
        assert_eq!(stored.0, super::ContinuationKind::Projection);
        assert_eq!(stored.1, digest);
        assert_eq!(
            std::fs::read(directory.path().join(format!("{digest}.json"))).unwrap(),
            display.as_bytes()
        );
    }

    #[test]
    fn the_artifacts_directory_sits_beside_the_journal() {
        let dir = artifacts_dir(std::path::Path::new("/data/chat/s1.jsonl"));
        assert_eq!(dir, std::path::Path::new("/data/chat/s1.artifacts"));
    }

    #[test]
    fn owned_refs_appends_valid_continuation_p1_after_existing_four_classes() {
        let arg_ref = "11".repeat(32);
        let prep_ref = "22".repeat(32);
        let ev_ref = "33".repeat(32);
        let p1 = format!("p1.{}", "44".repeat(32));
        let inline = json!({"k": 1});
        let inline_ref = super::ref_for(&inline);
        let record = json!({
            "rawArguments": serde_json::to_string(&json!({"argumentsRef": arg_ref, "bytes": 10})).unwrap(),
            "prepared": {"preparedRef": prep_ref, "bytes": 12},
            "evidence": {"artifactRef": ev_ref, "value": inline},
            "continuation": {"p1": p1, "kind": "projection", "bytes": 9000, "digest": "55".repeat(32)},
        });
        assert_eq!(
            super::owned_refs(&record),
            vec![arg_ref, prep_ref, ev_ref, inline_ref, p1]
        );
        for invalid in [
            json!({"p1": "p1.bad"}),
            json!({"p1": format!("p1.{}", "AB".repeat(32))}),
            json!({"p1": "66".repeat(32)}),
            json!({"p1": 42}),
            json!("p1"),
        ] {
            let refs = super::owned_refs(&json!({
                "rawArguments": "{}",
                "prepared": {},
                "continuation": invalid,
            }));
            assert!(refs.is_empty(), "invalid continuation must not be owned");
        }
    }

    #[test]
    fn continuation_bytes_checks_existence_digest_and_declared_length() {
        let directory = tempfile::tempdir().unwrap();
        let payload = b"hello continuation bytes";
        let digest = super::digest_of(payload);
        let link = super::Continuation {
            p1: format!("p1.{}", "ab".repeat(32)),
            kind: super::ContinuationKind::Projection,
            bytes: payload.len() as u64,
            digest: digest.clone(),
        };
        let missing = super::continuation_bytes(directory.path(), &link).unwrap_err();
        assert_eq!(missing.code, "artifact-unavailable");
        assert_eq!(missing.status, 503);

        super::write_artifact(directory.path(), &digest, payload).unwrap();
        assert_eq!(
            super::continuation_bytes(directory.path(), &link).unwrap(),
            payload
        );

        let wrong_len = super::Continuation {
            bytes: payload.len() as u64 + 1,
            ..link.clone()
        };
        let mismatch = super::continuation_bytes(directory.path(), &wrong_len).unwrap_err();
        assert_eq!(mismatch.code, "artifact-unavailable");
        assert_eq!(mismatch.status, 503);

        std::fs::write(directory.path().join(format!("{digest}.json")), b"tampered").unwrap();
        let corrupt = super::continuation_bytes(directory.path(), &link).unwrap_err();
        assert_eq!(corrupt.code, "artifact-unavailable");
        assert_eq!(corrupt.status, 503);
    }

    #[test]
    fn encode_artifact_page_preserves_escape_dense_utf8_and_bom_across_limits() {
        let p1 = format!("p1.{}", "ab".repeat(32));
        let unit = "\"\\\n\r\t\x00\x07\x1f中😀\u{FEFF}";
        let report = format!("\u{FEFF}{}", unit.repeat(900));
        let data = report.as_bytes();

        for limit in [8192usize, 4usize] {
            let mut offset = 0usize;
            let mut collected = String::new();
            let mut pages = 0usize;
            loop {
                let encoded =
                    super::encode_artifact_page(data, &p1, offset, limit, super::MAX_READ_BYTES)
                        .unwrap();
                assert!(encoded.content.len() <= super::MAX_READ_BYTES);
                let parsed: serde_json::Value = serde_json::from_str(&encoded.content).unwrap();
                assert_eq!(parsed, encoded.page.value());
                assert_eq!(encoded.page.artifact_ref, p1);
                if !encoded.page.done {
                    assert!(encoded.page.next_offset > offset);
                    assert!(!encoded.page.text.is_empty());
                }
                collected.push_str(&encoded.page.text);
                offset = encoded.page.next_offset;
                pages += 1;
                if encoded.page.done {
                    break;
                }
            }
            assert_eq!(offset, data.len());
            assert_eq!(collected.as_bytes(), data);
            assert!(collected.starts_with('\u{FEFF}'));
            assert!(pages >= 2);
        }

        // Exact EOF -> empty text, done = true.
        let eof = super::encode_artifact_page(data, &p1, data.len(), 8192, super::MAX_READ_BYTES)
            .unwrap();
        assert_eq!(eof.page.text, "");
        assert_eq!(eof.page.next_offset, data.len());
        assert!(eof.page.done);

        // Mid-codepoint offset aligns forward to next complete character.
        let sample = "中a".as_bytes();
        let aligned =
            super::encode_artifact_page(sample, &p1, 1, 8192, super::MAX_READ_BYTES).unwrap();
        assert_eq!(aligned.page.text, "a");
        assert_eq!(aligned.page.next_offset, 4);
        assert!(aligned.page.done);

        // Mid-codepoint inside the final character aligns to EOF.
        let tail = "中".as_bytes();
        let aligned_eof =
            super::encode_artifact_page(tail, &p1, 1, 8192, super::MAX_READ_BYTES).unwrap();
        assert_eq!(aligned_eof.page.text, "");
        assert_eq!(aligned_eof.page.next_offset, 3);
        assert!(aligned_eof.page.done);

        // Out-of-bounds offset, limit unable to hold first char, invalid limit, or tight JSON budget -> invalid-arguments.
        for err in [
            super::encode_artifact_page(tail, &p1, 4, 8192, super::MAX_READ_BYTES).unwrap_err(),
            super::encode_artifact_page(tail, &p1, 0, 2, super::MAX_READ_BYTES).unwrap_err(),
            super::encode_artifact_page(tail, &p1, 0, 0, super::MAX_READ_BYTES).unwrap_err(),
            super::encode_artifact_page(tail, &p1, 0, 8193, super::MAX_READ_BYTES).unwrap_err(),
            super::encode_artifact_page(b"abc", &p1, 0, 8192, 40).unwrap_err(),
            super::encode_artifact_page(b"abc", &p1, 3, 8192, 40).unwrap_err(),
        ] {
            assert_eq!(err.code, "invalid-arguments");
            assert_eq!(err.status, 400);
        }
    }
}
