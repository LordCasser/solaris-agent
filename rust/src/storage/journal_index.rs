//! 日志派生索引：不可变生成文件加一份小 manifest。
//!
//! JSONL 仍是唯一权威。`<stem>.index/` 可以整份丢掉重算：`g/<sha256>.idx`
//! 每个已提交批次一行（偏移、长度、行摘要、每个 id 的逻辑值摘要），文件名就是
//! 这批字节的 sha256；`manifest.json` 是唯一会被替换的文件，绑住四样身份。
//! 缺失、损坏或对不上的 sidecar 整份废弃，回退 dense 重放，不允许部分权威。
//!
//! 这是语言内部格式（`INDEX_VERSION` / `VALIDATION_FAMILY`），不是 schema 发布。

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::errors::{Error, Result};

pub(crate) const INDEX_VERSION: u64 = 1;
pub(crate) const VALIDATION_FAMILY: &str = "journal-dense-v1";
pub(crate) const PUBLISH_PENDING_BYTES: u64 = 1024 * 1024;
pub(crate) const PUBLISH_PENDING_BATCHES: u64 = 128;

const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
const MAX_LINE_WINDOW: u64 = 1024 * 1024 + 1;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct IndexRow {
    pub seq: u64,
    pub offset: u64,
    pub length: u64,
    pub digest: String,
    pub ids: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Manifest {
    pub index_version: u64,
    pub session: ManifestSession,
    pub frontier: ManifestFrontier,
    pub index: ManifestIndex,
    pub verification: ManifestVerification,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ManifestSession {
    pub channel: String,
    pub session_id: String,
    pub initialization_commit_digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ManifestFrontier {
    pub seq: u64,
    pub offset: u64,
    pub line_digest: String,
    pub size_at_publish: u64,
    pub mtime_ns: Option<String>,
    pub ctime_ns: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ManifestIndex {
    pub generation: String,
    pub sha256: String,
    pub bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ManifestVerification {
    pub family: String,
    pub state_digest: String,
}

impl Manifest {
    fn parse(bytes: &[u8]) -> Option<Self> {
        let value: Value = serde_json::from_slice(bytes).ok()?;
        let object = value.as_object()?;
        let session = object.get("session")?.as_object()?;
        let frontier = object.get("frontier")?.as_object()?;
        let index = object.get("index")?.as_object()?;
        let verification = object.get("verification")?.as_object()?;
        Some(Self {
            index_version: object.get("indexVersion")?.as_u64()?,
            session: ManifestSession {
                channel: session.get("channel")?.as_str()?.to_owned(),
                session_id: session.get("sessionId")?.as_str()?.to_owned(),
                initialization_commit_digest: session
                    .get("initializationCommitDigest")?
                    .as_str()?
                    .to_owned(),
            },
            frontier: ManifestFrontier {
                seq: frontier.get("seq")?.as_u64()?,
                offset: frontier.get("offset")?.as_u64()?,
                line_digest: frontier.get("lineDigest")?.as_str()?.to_owned(),
                size_at_publish: frontier.get("sizeAtPublish")?.as_u64()?,
                mtime_ns: timestamp(frontier.get("mtimeNs")?)?,
                ctime_ns: timestamp(frontier.get("ctimeNs")?)?,
            },
            index: ManifestIndex {
                generation: index.get("generation")?.as_str()?.to_owned(),
                sha256: index.get("sha256")?.as_str()?.to_owned(),
                bytes: index.get("bytes")?.as_u64()?,
            },
            verification: ManifestVerification {
                family: verification.get("family")?.as_str()?.to_owned(),
                state_digest: verification.get("stateDigest")?.as_str()?.to_owned(),
            },
        })
    }

    fn to_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "frontier": {
                "ctimeNs": self.frontier.ctime_ns,
                "lineDigest": self.frontier.line_digest,
                "mtimeNs": self.frontier.mtime_ns,
                "offset": self.frontier.offset,
                "seq": self.frontier.seq,
                "sizeAtPublish": self.frontier.size_at_publish,
            },
            "index": {
                "bytes": self.index.bytes,
                "generation": self.index.generation,
                "sha256": self.index.sha256,
            },
            "indexVersion": self.index_version,
            "session": {
                "channel": self.session.channel,
                "initializationCommitDigest": self.session.initialization_commit_digest,
                "sessionId": self.session.session_id,
            },
            "verification": {
                "family": self.verification.family,
                "stateDigest": self.verification.state_digest,
            },
        }))
        .unwrap_or_default()
    }
}

fn timestamp(value: &Value) -> Option<Option<String>> {
    if value.is_null() {
        Some(None)
    } else {
        value.as_str().map(|text| Some(text.to_owned()))
    }
}

#[derive(Clone, Debug)]
pub(crate) struct SourceObservation {
    pub size: u64,
    pub mtime_ns: Option<String>,
    pub ctime_ns: Option<String>,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct ClassifyOptions<'a> {
    pub verify_index: bool,
    pub stat_signals: bool,
    pub logged_channel: Option<&'a str>,
    pub from: Option<&'a [u8]>,
    pub index_dir: Option<&'a Path>,
    pub session_id: Option<&'a str>,
}

impl<'a> Default for ClassifyOptions<'a> {
    fn default() -> Self {
        Self {
            verify_index: false,
            stat_signals: false,
            logged_channel: None,
            from: None,
            index_dir: None,
            session_id: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum RejectReason {
    NoManifest,
    MalformedManifest,
    UnsupportedVersion,
    SessionMismatch,
    ChannelMismatch,
    InitializationMismatch,
    FrontierBeyondFile,
    FrontierLineMismatch,
    MtimeChanged,
    CtimeChanged,
    GenerationMissing,
    GenerationDigestMismatch,
    GenerationMalformed,
    StateDigestMismatch,
}

impl RejectReason {
    #[allow(dead_code)]
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::NoManifest => "no-manifest",
            Self::MalformedManifest => "malformed-manifest",
            Self::UnsupportedVersion => "unsupported-version",
            Self::SessionMismatch => "session-mismatch",
            Self::ChannelMismatch => "channel-mismatch",
            Self::InitializationMismatch => "initialization-mismatch",
            Self::FrontierBeyondFile => "frontier-beyond-file",
            Self::FrontierLineMismatch => "frontier-line-mismatch",
            Self::MtimeChanged => "mtime-changed",
            Self::CtimeChanged => "ctime-changed",
            Self::GenerationMissing => "generation-missing",
            Self::GenerationDigestMismatch => "generation-digest-mismatch",
            Self::GenerationMalformed => "generation-malformed",
            Self::StateDigestMismatch => "state-digest-mismatch",
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct AcceptedSource {
    #[allow(dead_code)]
    pub tail_candidate: bool,
    pub frontier_seq: u64,
    pub frontier_offset: u64,
    #[allow(dead_code)]
    pub manifest: Manifest,
    pub rows: Option<Vec<IndexRow>>,
}

#[derive(Clone, Debug)]
pub(crate) enum SourceVerdict {
    Accept(AcceptedSource),
    Reject(#[allow(dead_code)] RejectReason),
}

pub(crate) fn index_directory_for(journal_path: &Path) -> PathBuf {
    let name = journal_path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    let stem = name.strip_suffix(".jsonl").unwrap_or(name);
    journal_path.with_file_name(format!("{stem}.index"))
}

pub(crate) fn index_directory_for_with(
    journal_path: &Path,
    explicit_dir: Option<&Path>,
) -> PathBuf {
    match explicit_dir {
        Some(dir) => dir.to_path_buf(),
        None => index_directory_for(journal_path),
    }
}

pub(crate) fn source_identity(
    journal_path: &Path,
    explicit_session_id: Option<&str>,
) -> (String, String) {
    let channel = journal_path
        .parent()
        .and_then(|parent| parent.file_name())
        .and_then(|name| name.to_str())
        .unwrap_or_default()
        .to_owned();
    let session_id = match explicit_session_id {
        Some(sid) => sid.to_owned(),
        None => journal_path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .unwrap_or_default()
            .to_owned(),
    };
    (channel, session_id)
}

pub(crate) fn canonical_json(value: &Value) -> Result<String> {
    serde_json::to_string(value).map_err(|_| Error::new("invalid-json", 400))
}

pub(crate) fn value_digest(value: &Value) -> Result<String> {
    Ok(sha256_hex(canonical_json(value)?.as_bytes()))
}

pub(crate) fn fold_state_digest(mut entries: Vec<(String, String)>) -> String {
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    let mut hasher = Sha256::new();
    for (id, digest) in entries {
        hasher.update(id.as_bytes());
        hasher.update(b"\t");
        hasher.update(digest.as_bytes());
        hasher.update(b"\n");
    }
    hex_of(hasher)
}

pub(crate) fn fold_rows_latest(rows: &[IndexRow], through_seq: u64) -> String {
    let mut latest = BTreeMap::new();
    for row in rows {
        if row.seq > through_seq {
            continue;
        }
        for (id, digest) in &row.ids {
            latest.insert(id.clone(), digest.clone());
        }
    }
    fold_state_digest(latest.into_iter().collect())
}

#[cfg(test)]
pub(crate) fn state_digest_of_records(records: &BTreeMap<String, Value>) -> Result<String> {
    let mut entries = Vec::with_capacity(records.len());
    for (id, value) in records {
        entries.push((id.clone(), value_digest(value)?));
    }
    Ok(fold_state_digest(entries))
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex_of(hasher)
}

fn hex_of(hasher: Sha256) -> String {
    hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

pub(crate) fn serialize_rows(rows: &[IndexRow]) -> Vec<u8> {
    let mut out = Vec::new();
    for row in rows {
        let ids = Value::Object(
            row.ids
                .iter()
                .map(|(id, digest)| (id.clone(), Value::String(digest.clone())))
                .collect(),
        );
        let line = json!({
            "seq": row.seq,
            "offset": row.offset,
            "length": row.length,
            "digest": row.digest,
            "ids": ids,
        });
        // 字段顺序固定为声明顺序，保证同一批行的内容地址稳定。
        let text = ordered_row(&line);
        out.extend_from_slice(text.as_bytes());
        out.push(b'\n');
    }
    out
}

fn ordered_row(line: &Value) -> String {
    format!(
        "{{\"seq\":{},\"offset\":{},\"length\":{},\"digest\":{},\"ids\":{}}}",
        line["seq"],
        line["offset"],
        line["length"],
        serde_json::to_string(&line["digest"]).unwrap_or_else(|_| "\"\"".to_owned()),
        serde_json::to_string(&line["ids"]).unwrap_or_else(|_| "{}".to_owned()),
    )
}

pub(crate) fn parse_generation(bytes: &[u8]) -> std::result::Result<Vec<IndexRow>, ()> {
    if bytes.is_empty() || !bytes.ends_with(b"\n") {
        return Err(());
    }
    let text = std::str::from_utf8(bytes).map_err(|_| ())?;
    let mut rows = Vec::new();
    for line in text[..text.len() - 1].split('\n') {
        let value: Value = serde_json::from_str(line).map_err(|_| ())?;
        let object = value.as_object().ok_or(())?;
        let seq = safe_u64(object.get("seq"))
            .filter(|seq| *seq >= 1)
            .ok_or(())?;
        let offset = safe_u64(object.get("offset")).ok_or(())?;
        let length = safe_u64(object.get("length"))
            .filter(|length| *length >= 2)
            .ok_or(())?;
        let digest = object.get("digest").and_then(Value::as_str).ok_or(())?;
        if !is_hex64(digest) {
            return Err(());
        }
        let ids_value = object.get("ids").and_then(Value::as_object).ok_or(())?;
        let mut ids = BTreeMap::new();
        for (id, digest) in ids_value {
            if id.is_empty() {
                return Err(());
            }
            let digest = digest
                .as_str()
                .filter(|digest| is_hex64(digest))
                .ok_or(())?;
            ids.insert(id.clone(), digest.to_owned());
        }
        rows.push(IndexRow {
            seq,
            offset,
            length,
            digest: digest.to_owned(),
            ids,
        });
    }
    Ok(rows)
}

fn safe_u64(value: Option<&Value>) -> Option<u64> {
    let number = value?.as_u64()?;
    (number <= MAX_SAFE_INTEGER).then_some(number)
}

fn is_hex64(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

fn manifest_shape(manifest: &Manifest) -> bool {
    manifest.index_version <= MAX_SAFE_INTEGER
        && is_hex64(&manifest.session.initialization_commit_digest)
        && (1..=MAX_SAFE_INTEGER).contains(&manifest.frontier.seq)
        && (1..=MAX_SAFE_INTEGER).contains(&manifest.frontier.offset)
        && is_hex64(&manifest.frontier.line_digest)
        && (1..=MAX_SAFE_INTEGER).contains(&manifest.frontier.size_at_publish)
        && is_hex64(&manifest.index.generation)
        && is_hex64(&manifest.index.sha256)
        && (1..=MAX_SAFE_INTEGER).contains(&manifest.index.bytes)
        && is_hex64(&manifest.verification.state_digest)
}

pub(crate) fn observe_source(
    journal_path: &Path,
    from: Option<&[u8]>,
) -> (SourceObservation, Option<String>) {
    let observation = match fs::metadata(journal_path) {
        Ok(metadata) => {
            let (mtime_ns, ctime_ns) = timestamps(&metadata);
            SourceObservation {
                size: metadata.len(),
                mtime_ns,
                ctime_ns,
            }
        }
        Err(_) => SourceObservation {
            size: 0,
            mtime_ns: None,
            ctime_ns: None,
        },
    };
    let digest = head_digest(journal_path, from);
    (observation, digest)
}

fn timestamps(metadata: &fs::Metadata) -> (Option<String>, Option<String>) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let mtime = metadata.mtime() as i128 * 1_000_000_000 + metadata.mtime_nsec() as i128;
        let ctime = metadata.ctime() as i128 * 1_000_000_000 + metadata.ctime_nsec() as i128;
        (Some(mtime.to_string()), Some(ctime.to_string()))
    }
    #[cfg(not(unix))]
    {
        let _ = metadata;
        (None, None)
    }
}

fn head_digest(journal_path: &Path, from: Option<&[u8]>) -> Option<String> {
    if let Some(data) = from {
        let window = &data[..data.len().min(MAX_LINE_WINDOW as usize)];
        return first_line_digest(window);
    }
    let window = read_window(journal_path, 0, MAX_LINE_WINDOW)?;
    first_line_digest(&window)
}

fn first_line_digest(head: &[u8]) -> Option<String> {
    let end = head.iter().position(|byte| *byte == b'\n')?;
    Some(sha256_hex(&head[..=end]))
}

fn frontier_line_digest(window: &[u8], window_start: u64, frontier_offset: u64) -> Option<String> {
    let end = frontier_offset.checked_sub(window_start)? as usize;
    if end < 2 || end > window.len() || window[end - 1] != b'\n' {
        return None;
    }
    let start = window[..end - 1]
        .iter()
        .rposition(|byte| *byte == b'\n')
        .map_or(0, |index| index + 1);
    if end - start > MAX_LINE_WINDOW as usize {
        return None;
    }
    Some(sha256_hex(&window[start..end]))
}

fn read_window(path: &Path, start: u64, length: u64) -> Option<Vec<u8>> {
    let file = File::open(path).ok()?;
    let mut window = vec![0; length as usize];
    let read = read_at(&file, &mut window, start).ok()?;
    window.truncate(read);
    Some(window)
}

fn read_at(file: &File, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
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

pub(crate) fn classify_source(
    journal_path: &Path,
    observation: &SourceObservation,
    options: ClassifyOptions<'_>,
) -> SourceVerdict {
    let index_dir = index_directory_for_with(journal_path, options.index_dir);
    let manifest = match fs::read(index_dir.join("manifest.json")) {
        Ok(bytes) => match Manifest::parse(&bytes) {
            Some(manifest) if manifest_shape(&manifest) => manifest,
            _ => return SourceVerdict::Reject(RejectReason::MalformedManifest),
        },
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return SourceVerdict::Reject(RejectReason::NoManifest);
        }
        Err(_) => return SourceVerdict::Reject(RejectReason::MalformedManifest),
    };
    if manifest.index_version != INDEX_VERSION || manifest.verification.family != VALIDATION_FAMILY
    {
        return SourceVerdict::Reject(RejectReason::UnsupportedVersion);
    }
    let (channel, session_id) = source_identity(journal_path, options.session_id);
    if manifest.session.channel != channel || manifest.session.session_id != session_id {
        return SourceVerdict::Reject(RejectReason::SessionMismatch);
    }
    if options
        .logged_channel
        .is_some_and(|logged| logged != manifest.session.channel)
    {
        return SourceVerdict::Reject(RejectReason::ChannelMismatch);
    }
    if observation.size < manifest.frontier.offset {
        return SourceVerdict::Reject(RejectReason::FrontierBeyondFile);
    }
    let frontier_digest = if let Some(data) = options.from {
        frontier_line_digest(data, 0, manifest.frontier.offset)
    } else {
        let window_start = manifest.frontier.offset.saturating_sub(MAX_LINE_WINDOW);
        read_window(
            journal_path,
            window_start,
            manifest.frontier.offset - window_start,
        )
        .and_then(|window| frontier_line_digest(&window, window_start, manifest.frontier.offset))
    };
    if frontier_digest.as_deref() != Some(manifest.frontier.line_digest.as_str()) {
        return SourceVerdict::Reject(RejectReason::FrontierLineMismatch);
    }
    let initialization = head_digest(journal_path, options.from);
    if initialization.as_deref() != Some(manifest.session.initialization_commit_digest.as_str()) {
        return SourceVerdict::Reject(RejectReason::InitializationMismatch);
    }
    if observation.size == manifest.frontier.offset && options.stat_signals {
        if !same_timestamp(
            observation.mtime_ns.as_deref(),
            manifest.frontier.mtime_ns.as_deref(),
        ) {
            return SourceVerdict::Reject(RejectReason::MtimeChanged);
        }
        if !same_timestamp(
            observation.ctime_ns.as_deref(),
            manifest.frontier.ctime_ns.as_deref(),
        ) {
            return SourceVerdict::Reject(RejectReason::CtimeChanged);
        }
    }
    let mut rows = None;
    if options.verify_index {
        let path = index_dir
            .join("g")
            .join(format!("{}.idx", manifest.index.generation));
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(_) => return SourceVerdict::Reject(RejectReason::GenerationMissing),
        };
        if bytes.len() as u64 != manifest.index.bytes || sha256_hex(&bytes) != manifest.index.sha256
        {
            return SourceVerdict::Reject(RejectReason::GenerationDigestMismatch);
        }
        let parsed = match parse_generation(&bytes) {
            Ok(rows) => rows,
            Err(()) => return SourceVerdict::Reject(RejectReason::GenerationMalformed),
        };
        if !rows_aligned(&parsed, &manifest) {
            return SourceVerdict::Reject(RejectReason::GenerationMalformed);
        }
        if fold_rows_latest(&parsed, manifest.frontier.seq) != manifest.verification.state_digest {
            return SourceVerdict::Reject(RejectReason::StateDigestMismatch);
        }
        rows = Some(parsed);
    }
    SourceVerdict::Accept(AcceptedSource {
        tail_candidate: observation.size > manifest.frontier.offset,
        frontier_seq: manifest.frontier.seq,
        frontier_offset: manifest.frontier.offset,
        manifest,
        rows,
    })
}

fn same_timestamp(observed: Option<&str>, published: Option<&str>) -> bool {
    match (observed, published) {
        (Some(observed), Some(published)) => observed == published,
        _ => false,
    }
}

fn rows_aligned(rows: &[IndexRow], manifest: &Manifest) -> bool {
    let Some(frontier) = rows.get(manifest.frontier.seq as usize - 1) else {
        return false;
    };
    let mut offset = 0u64;
    for (index, row) in rows.iter().take(manifest.frontier.seq as usize).enumerate() {
        if row.seq != index as u64 + 1 || row.offset != offset {
            return false;
        }
        offset += row.length;
    }
    offset == manifest.frontier.offset && frontier.digest == manifest.frontier.line_digest
}

fn rows_cover_prefix(rows: &[IndexRow]) -> bool {
    let mut offset = 0u64;
    for (index, row) in rows.iter().enumerate() {
        if row.seq != index as u64 + 1 || row.offset != offset {
            return false;
        }
        offset += row.length;
    }
    true
}

pub(crate) fn build_manifest(
    journal_path: &Path,
    rows: &[IndexRow],
    generation_bytes: &[u8],
    stat: &SourceObservation,
    explicit_session_id: Option<&str>,
) -> std::result::Result<Manifest, &'static str> {
    let Some(last) = rows.last() else {
        return Err("publication rows must cover 1..seq from offset 0");
    };
    if rows.len() as u64 != last.seq || !rows_cover_prefix(rows) {
        return Err("publication rows must cover 1..seq from offset 0");
    }
    if stat.size != last.offset + last.length {
        return Err("journal size moved during publication");
    }
    let generation = sha256_hex(generation_bytes);
    let (channel, session_id) = source_identity(journal_path, explicit_session_id);
    Ok(Manifest {
        index_version: INDEX_VERSION,
        session: ManifestSession {
            channel,
            session_id,
            initialization_commit_digest: rows[0].digest.clone(),
        },
        frontier: ManifestFrontier {
            seq: last.seq,
            offset: last.offset + last.length,
            line_digest: last.digest.clone(),
            size_at_publish: stat.size,
            mtime_ns: stat.mtime_ns.clone(),
            ctime_ns: stat.ctime_ns.clone(),
        },
        index: ManifestIndex {
            generation: generation.clone(),
            sha256: generation,
            bytes: generation_bytes.len() as u64,
        },
        verification: ManifestVerification {
            family: VALIDATION_FAMILY.to_owned(),
            state_digest: fold_rows_latest(rows, last.seq),
        },
    })
}

pub(crate) fn write_generation_file(
    index_dir: &Path,
    generation: &str,
    bytes: &[u8],
) -> io::Result<()> {
    let directory = index_dir.join("g");
    fs::create_dir_all(&directory)?;
    let target = directory.join(format!("{generation}.idx"));
    let mut file = match OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&target)
    {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => return Ok(()),
        Err(error) => return Err(error),
    };
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fsync_directory(&directory)
}

pub(crate) fn publish_manifest_file(index_dir: &Path, manifest: &Manifest) -> io::Result<()> {
    fs::create_dir_all(index_dir)?;
    let bytes = manifest.to_bytes();
    let temporary = index_dir.join("manifest.json.tmp");
    {
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temporary)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
    }
    fs::rename(&temporary, index_dir.join("manifest.json"))?;
    fsync_directory(index_dir)
}

pub(crate) fn cleanup_generations(index_dir: &Path, keep: &str) {
    let directory = index_dir.join("g");
    let Ok(entries) = fs::read_dir(&directory) else {
        return;
    };
    let keep_name = format!("{keep}.idx");
    for entry in entries.flatten() {
        if entry.file_name() == keep_name.as_str() {
            continue;
        }
        let _ = fs::remove_file(entry.path());
    }
}

pub(crate) fn remove_index_directory_at(index_dir: &Path) -> Result<()> {
    match fs::remove_dir_all(index_dir) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(Error::new("storage-failed", 503)),
    }
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn remove_index_directory(journal_path: &Path) -> Result<()> {
    remove_index_directory_at(&index_directory_for(journal_path))
}

fn fsync_directory(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(path)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generation_rows_roundtrip_and_ignore_past_the_cut() {
        let rows = vec![IndexRow {
            seq: 1,
            offset: 0,
            length: 12,
            digest: "ab".repeat(32),
            ids: BTreeMap::from([("b".into(), "cd".repeat(32)), ("a".into(), "ef".repeat(32))]),
        }];
        let bytes = serialize_rows(&rows);
        let parsed = parse_generation(&bytes).unwrap();
        assert_eq!(parsed, rows);
        assert!(bytes.starts_with(br#"{"seq":1,"offset":0,"length":12,"digest":"#));
        let digest = fold_rows_latest(&parsed, 1);
        assert_eq!(digest.len(), 64);
    }

    #[test]
    fn canonical_value_digest_sorts_object_keys() {
        let left = json!({"b": 1, "a": {"d": true, "c": [1, 2]}});
        let right = json!({"a": {"c": [1, 2], "d": true}, "b": 1});
        assert_eq!(value_digest(&left).unwrap(), value_digest(&right).unwrap());
    }
}
