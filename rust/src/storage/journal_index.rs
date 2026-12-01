//! 日志派生索引（v6 统一格式）：不可变生成文件 `g/<sha256>.idx` 加轻量 `manifest.json`。
//!
//! JSONL 与 `artifacts/` 仍是唯一权威事实源。`index/` 为 100% 可丢弃重算衍生副产物：
//! - `manifest.json` 含 `session`（`sessionId`、`schemaVersion: 6`、`initializationCommitDigest`）、
//!   `frontier`、`index`、`verification` 及 O(1) `summary` 摘要头（含 `conversationMessageCounts`）；
//! - `g/<sha256>.idx` 每提交行保存有序 `ids: [[id, sha256], ...]` 与四类轻量二级元数据
//!   （`messages`、`attempts`、`calls`、`requests` 及可选 `turns`），尾部附带经 `ids` 摘要交叉校验的
//!   工作集快照；
//! - `cleanup_generations` 保留最新 2 代 `.idx` 文件，配合 `read_only` 路径 1 次 `GenerationMissing`
//!   有界重试消除并发轮换读空竞态。

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::errors::{Error, Result};
use crate::records::conversation::SESSION_SCHEMA_VERSION;
use crate::records::summary::{RowMeta, is_always_working_set_key};

pub(crate) const INDEX_VERSION: u64 = 6;
pub(crate) const VALIDATION_FAMILY: &str = "journal-v6";
pub(crate) const PUBLISH_PENDING_BYTES: u64 = 1024 * 1024;
pub(crate) const PUBLISH_PENDING_BATCHES: u64 = 128;

/// SHA-256 of canonical JSON `"null"` (`Value::Null`), distinguishing tombstones in `IndexRow.ids`.
pub(crate) const NULL_VALUE_DIGEST: &str =
    "74234e98afe7498fb5daf1f36ac2d78acc339464f950703b8c019892f982b90b";

const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
pub(crate) const MAX_LINE_WINDOW: u64 = 1024 * 1024 + 1;
const KEEP_GENERATIONS: usize = 2;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct IndexRow {
    pub seq: u64,
    pub offset: u64,
    pub length: u64,
    pub digest: String,
    /// Ordered `(id, sha256(canon(logical_val)))` preserving physical batch change order.
    pub ids: Vec<(String, String)>,
    pub meta: RowMeta,
}

impl IndexRow {
    pub(crate) fn id_digest(&self, id: &str) -> Option<&str> {
        self.ids
            .iter()
            .rev()
            .find(|(k, _)| k == id)
            .map(|(_, d)| d.as_str())
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct GenerationWorkingSet {
    pub records: BTreeMap<String, Value>,
    pub max_pending_directive_seq: u64,
    pub max_schedule_terminal_order_by_turn: BTreeMap<String, u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ManifestSummary {
    pub created_at: String,
    pub updated_at: String,
    pub root_profile_id: String,
    pub foreground_conversation_id: String,
    pub conversation_message_counts: BTreeMap<String, u64>,
    pub metadata: Option<Value>,
    pub active_branch_id: Option<String>,
}

impl ManifestSummary {
    pub(crate) fn to_json(&self) -> Value {
        let mut counts = Map::new();
        for (cid, cnt) in &self.conversation_message_counts {
            counts.insert(cid.clone(), json!(cnt));
        }
        let mut obj = Map::new();
        obj.insert("createdAt".into(), json!(self.created_at));
        obj.insert("updatedAt".into(), json!(self.updated_at));
        obj.insert("rootProfileId".into(), json!(self.root_profile_id));
        obj.insert(
            "foregroundConversationId".into(),
            json!(self.foreground_conversation_id),
        );
        obj.insert("conversationMessageCounts".into(), Value::Object(counts));
        if let Some(ref meta) = self.metadata {
            obj.insert("metadata".into(), meta.clone());
        }
        if let Some(ref bid) = self.active_branch_id {
            obj.insert("activeBranchId".into(), json!(bid));
        }
        Value::Object(obj)
    }

    pub(crate) fn from_json(val: &Value) -> Option<Self> {
        let obj = val.as_object()?;
        let created_at = obj.get("createdAt")?.as_str()?.to_owned();
        let updated_at = obj.get("updatedAt")?.as_str()?.to_owned();
        let root_profile_id = obj.get("rootProfileId")?.as_str()?.to_owned();
        let foreground_conversation_id =
            obj.get("foregroundConversationId")?.as_str()?.to_owned();
        let counts_obj = obj.get("conversationMessageCounts")?.as_object()?;
        let mut conversation_message_counts = BTreeMap::new();
        for (cid, cnt_val) in counts_obj {
            conversation_message_counts.insert(cid.clone(), safe_u64(Some(cnt_val))?);
        }
        let metadata = match obj.get("metadata") {
            None | Some(Value::Null) => None,
            Some(v) if v.is_object() => Some(v.clone()),
            Some(_) => return None,
        };
        let active_branch_id = match obj.get("activeBranchId") {
            None | Some(Value::Null) => None,
            Some(v) => Some(v.as_str()?.to_owned()),
        };
        Some(Self {
            created_at,
            updated_at,
            root_profile_id,
            foreground_conversation_id,
            conversation_message_counts,
            metadata,
            active_branch_id,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Manifest {
    pub index_version: u64,
    pub session: ManifestSession,
    pub frontier: ManifestFrontier,
    pub index: ManifestIndex,
    pub verification: ManifestVerification,
    pub summary: ManifestSummary,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ManifestSession {
    pub session_id: String,
    pub schema_version: u64,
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
        let summary = ManifestSummary::from_json(object.get("summary")?)?;
        Some(Self {
            index_version: object.get("indexVersion")?.as_u64()?,
            session: ManifestSession {
                session_id: session.get("sessionId")?.as_str()?.to_owned(),
                schema_version: session.get("schemaVersion")?.as_u64()?,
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
            summary,
        })
    }

    fn to_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "indexVersion": self.index_version,
            "session": {
                "sessionId": self.session.session_id,
                "schemaVersion": self.session.schema_version,
                "initializationCommitDigest": self.session.initialization_commit_digest,
            },
            "frontier": {
                "seq": self.frontier.seq,
                "offset": self.frontier.offset,
                "lineDigest": self.frontier.line_digest,
                "sizeAtPublish": self.frontier.size_at_publish,
                "mtimeNs": self.frontier.mtime_ns,
                "ctimeNs": self.frontier.ctime_ns,
            },
            "index": {
                "generation": self.index.generation,
                "sha256": self.index.sha256,
                "bytes": self.index.bytes,
            },
            "verification": {
                "family": self.verification.family,
                "stateDigest": self.verification.state_digest,
            },
            "summary": self.summary.to_json(),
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
    pub file: Option<&'a File>,
    pub from: Option<&'a [u8]>,
    pub index_dir: Option<&'a Path>,
    pub session_id: Option<&'a str>,
}

impl Default for ClassifyOptions<'_> {
    fn default() -> Self {
        Self {
            verify_index: false,
            stat_signals: false,
            file: None,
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

#[derive(Clone, Debug)]
pub(crate) struct AcceptedSource {
    pub frontier_seq: u64,
    pub frontier_offset: u64,
    pub manifest: Manifest,
    pub rows: Option<Vec<IndexRow>>,
    pub working_set: Option<GenerationWorkingSet>,
}

#[derive(Clone, Debug)]
pub(crate) enum SourceVerdict {
    Accept(AcceptedSource),
    Reject(RejectReason),
}

/// Open a read-only file handle compatible with concurrent live writers and deleters on all OSes
/// (POSIX `O_CLOEXEC`; Windows `FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE`).
pub(crate) fn open_readonly_shared(path: &Path) -> io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.read(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        opts.share_mode(7);
    }
    opts.open(path)
}

/// Positional read from an immutable `&File` handle, looping over partial reads until `buffer`
/// is filled or EOF is reached.
pub(crate) fn read_exact_at_full(file: &File, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
    let mut total = 0usize;
    while total < buffer.len() {
        let n = read_at_once(file, &mut buffer[total..], offset + total as u64)?;
        if n == 0 {
            break;
        }
        total += n;
    }
    Ok(total)
}

fn read_at_once(file: &File, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.read_at(buffer, offset)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        file.seek_read(buffer, offset)
    }
    #[cfg(not(any(unix, windows)))]
    {
        use std::io::{Read, Seek, SeekFrom};
        let mut cloned = file.try_clone()?;
        cloned.seek(SeekFrom::Start(offset))?;
        cloned.read(buffer)
    }
}

/// Locate the byte offset immediately after the last `\n` in `file` (<= current file length),
/// enabling O(1) snapshot pinning without reading the full file.
pub(crate) fn find_last_newline(file: &File) -> io::Result<u64> {
    let len = file.metadata()?.len();
    if len == 0 {
        return Ok(0);
    }
    // Fast path: well-formed files end with `\n`.
    let mut last_byte = [0u8; 1];
    if read_exact_at_full(file, &mut last_byte, len - 1)? == 1 && last_byte[0] == b'\n' {
        return Ok(len);
    }
    const CHUNK: u64 = 64 * 1024;
    let mut end = len;
    let mut buf = vec![0u8; CHUNK as usize];
    while end > 0 {
        let start = end.saturating_sub(CHUNK);
        let to_read = (end - start) as usize;
        let read = read_exact_at_full(file, &mut buf[..to_read], start)?;
        if let Some(pos) = buf[..read].iter().rposition(|&b| b == b'\n') {
            return Ok(start + pos as u64 + 1);
        }
        end = start;
    }
    Ok(0)
}

/// Read the bounded first line (`<= MAX_LINE_WINDOW` bytes) from a pinned `File` up to `limit`.
pub(crate) fn read_first_line_from_file(file: &File, limit: u64) -> io::Result<Option<Vec<u8>>> {
    let window_len = limit.min(MAX_LINE_WINDOW) as usize;
    if window_len == 0 {
        return Ok(None);
    }
    let mut buf = vec![0u8; window_len];
    let read = read_exact_at_full(file, &mut buf, 0)?;
    buf.truncate(read);
    let Some(nl) = buf.iter().position(|&b| b == b'\n') else {
        return Ok(None);
    };
    buf.truncate(nl + 1);
    Ok(Some(buf))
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

pub(crate) fn expected_session_id(
    journal_path: &Path,
    explicit_session_id: Option<&str>,
) -> String {
    match explicit_session_id {
        Some(sid) => sid.to_owned(),
        None => journal_path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .unwrap_or_default()
            .to_owned(),
    }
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

pub(crate) fn fold_rows_latest_map(rows: &[IndexRow], through_seq: u64) -> BTreeMap<String, String> {
    let mut latest = BTreeMap::new();
    for row in rows {
        if row.seq > through_seq {
            continue;
        }
        for (id, digest) in &row.ids {
            latest.insert(id.clone(), digest.clone());
        }
    }
    latest
}

pub(crate) fn fold_rows_latest(rows: &[IndexRow], through_seq: u64) -> String {
    fold_state_digest(fold_rows_latest_map(rows, through_seq).into_iter().collect())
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

pub(crate) fn serialize_generation(rows: &[IndexRow], working_set: &GenerationWorkingSet) -> Vec<u8> {
    let mut out = Vec::new();
    for row in rows {
        let ids_json: Vec<Value> = row
            .ids
            .iter()
            .map(|(id, digest)| json!([id, digest]))
            .collect();
        let line = json!({
            "seq": row.seq,
            "offset": row.offset,
            "length": row.length,
            "digest": row.digest,
            "ids": ids_json,
            "meta": row.meta.to_json(),
        });
        let text = serde_json::to_string(&line).unwrap_or_default();
        out.extend_from_slice(text.as_bytes());
        out.push(b'\n');
    }
    let ws_line = json!({
        "workingSet": working_set.records,
        "maxPendingDirectiveSeq": working_set.max_pending_directive_seq,
        "maxScheduleTerminalOrderByTurn": working_set.max_schedule_terminal_order_by_turn,
    });
    let ws_text = serde_json::to_string(&ws_line).unwrap_or_default();
    out.extend_from_slice(ws_text.as_bytes());
    out.push(b'\n');
    out
}

pub(crate) fn parse_generation(
    bytes: &[u8],
) -> std::result::Result<(Vec<IndexRow>, GenerationWorkingSet), ()> {
    if bytes.is_empty() || !bytes.ends_with(b"\n") {
        return Err(());
    }
    let text = std::str::from_utf8(bytes).map_err(|_| ())?;
    let lines: Vec<&str> = text[..text.len() - 1].split('\n').collect();
    if lines.len() < 2 {
        return Err(());
    }
    let mut rows = Vec::with_capacity(lines.len() - 1);
    for &line in &lines[..lines.len() - 1] {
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
        let ids_arr = object.get("ids").and_then(Value::as_array).ok_or(())?;
        let mut ids = Vec::with_capacity(ids_arr.len());
        let mut seen = HashSet::with_capacity(ids_arr.len());
        for pair in ids_arr {
            let pair_arr = pair.as_array().filter(|a| a.len() == 2).ok_or(())?;
            let id = pair_arr[0].as_str().filter(|s| !s.is_empty()).ok_or(())?;
            let d = pair_arr[1].as_str().filter(|s| is_hex64(s)).ok_or(())?;
            if !seen.insert(id.to_owned()) {
                return Err(());
            }
            ids.push((id.to_owned(), d.to_owned()));
        }
        let meta = RowMeta::from_json(object.get("meta").ok_or(())?).ok_or(())?;
        rows.push(IndexRow {
            seq,
            offset,
            length,
            digest: digest.to_owned(),
            ids,
            meta,
        });
    }

    let ws_val: Value = serde_json::from_str(lines[lines.len() - 1]).map_err(|_| ())?;
    let ws_obj = ws_val.as_object().ok_or(())?;
    let ws_map = ws_obj.get("workingSet").and_then(Value::as_object).ok_or(())?;
    let mut records = BTreeMap::new();
    for (k, v) in ws_map {
        records.insert(k.clone(), v.clone());
    }
    let max_pending_directive_seq = ws_obj
        .get("maxPendingDirectiveSeq")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let mut max_schedule_terminal_order_by_turn = BTreeMap::new();
    if let Some(sched_obj) = ws_obj
        .get("maxScheduleTerminalOrderByTurn")
        .and_then(Value::as_object)
    {
        for (tid, ord) in sched_obj {
            max_schedule_terminal_order_by_turn.insert(tid.clone(), ord.as_u64().ok_or(())?);
        }
    }

    Ok((
        rows,
        GenerationWorkingSet {
            records,
            max_pending_directive_seq,
            max_schedule_terminal_order_by_turn,
        },
    ))
}

fn verify_working_set_against_rows(
    rows: &[IndexRow],
    frontier_seq: u64,
    ws: &GenerationWorkingSet,
) -> bool {
    let latest = fold_rows_latest_map(rows, frontier_seq);
    // 1. Every entry cached in `ws.records` MUST match its authoritative latest value digest.
    for (id, val) in &ws.records {
        let Some(expected) = latest.get(id) else {
            return false;
        };
        if expected == NULL_VALUE_DIGEST {
            return false;
        }
        let Ok(actual) = value_digest(val) else {
            return false;
        };
        if actual != *expected {
            return false;
        }
    }
    // 2. Every always-working-set key whose latest value is non-null MUST be present in `ws.records`.
    for (id, digest) in &latest {
        if digest == NULL_VALUE_DIGEST {
            continue;
        }
        if is_always_working_set_key(id) && !ws.records.contains_key(id) {
            return false;
        }
    }
    // 3. Every non-terminal turn / call / attempt in `rows` whose latest value is non-null MUST be in `ws.records`.
    let mut latest_turn_running: HashMap<String, bool> = HashMap::new();
    let mut latest_call_active: HashMap<String, bool> = HashMap::new();
    let mut latest_attempt_pending: HashMap<String, bool> = HashMap::new();
    for row in rows.iter().take(frontier_seq as usize) {
        for (id, digest) in &row.ids {
            if digest == NULL_VALUE_DIGEST {
                latest_turn_running.remove(id);
                latest_call_active.remove(id);
                latest_attempt_pending.remove(id);
            }
        }
        for t in &row.meta.turns {
            let k = format!("conv:{}:turn:{}", t.cid, t.turn_id);
            latest_turn_running.insert(k, t.status == "running");
        }
        for c in &row.meta.calls {
            let k = format!("call:{}", c.call_ref);
            latest_call_active.insert(k, c.status == "running" || c.has_undelivered_schedule);
        }
        for a in &row.meta.attempts {
            latest_attempt_pending.insert(a.key.clone(), a.status == "pending");
        }
    }
    for (k, active) in latest_turn_running {
        if active && !ws.records.contains_key(&k) {
            return false;
        }
    }
    for (k, active) in latest_call_active {
        if active && !ws.records.contains_key(&k) {
            return false;
        }
    }
    for (k, active) in latest_attempt_pending {
        if active && !ws.records.contains_key(&k) {
            return false;
        }
    }
    true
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
        && !manifest.session.session_id.is_empty()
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

pub(crate) fn observe_file_metadata(file: &File, size_override: Option<u64>) -> SourceObservation {
    match file.metadata() {
        Ok(metadata) => {
            let (mtime_ns, ctime_ns) = timestamps(&metadata);
            SourceObservation {
                size: size_override.unwrap_or_else(|| metadata.len()),
                mtime_ns,
                ctime_ns,
            }
        }
        Err(_) => SourceObservation {
            size: size_override.unwrap_or(0),
            mtime_ns: None,
            ctime_ns: None,
        },
    }
}

pub(crate) fn observe_path_metadata(journal_path: &Path) -> SourceObservation {
    match fs::metadata(journal_path) {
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
    }
}

pub(crate) fn timestamps(metadata: &fs::Metadata) -> (Option<String>, Option<String>) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let mtime = metadata.mtime() as i128 * 1_000_000_000 + metadata.mtime_nsec() as i128;
        let ctime = metadata.ctime() as i128 * 1_000_000_000 + metadata.ctime_nsec() as i128;
        (Some(mtime.to_string()), Some(ctime.to_string()))
    }
    #[cfg(not(unix))]
    {
        let mtime = metadata.modified().ok().map(|t| {
            match t.duration_since(SystemTime::UNIX_EPOCH) {
                Ok(d) => (d.as_nanos() as i128).to_string(),
                Err(e) => (-(e.duration().as_nanos() as i128)).to_string(),
            }
        });
        (mtime, None)
    }
}

fn head_digest(journal_path: &Path, options: ClassifyOptions<'_>) -> Option<String> {
    if let Some(data) = options.from {
        let window = &data[..data.len().min(MAX_LINE_WINDOW as usize)];
        return first_line_digest(window);
    }
    if let Some(file) = options.file {
        let window = read_window_from_file(file, 0, MAX_LINE_WINDOW)?;
        return first_line_digest(&window);
    }
    let window = read_window_from_path(journal_path, 0, MAX_LINE_WINDOW)?;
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

fn read_window_from_file(file: &File, start: u64, length: u64) -> Option<Vec<u8>> {
    let mut window = vec![0; length as usize];
    let read = read_exact_at_full(file, &mut window, start).ok()?;
    window.truncate(read);
    Some(window)
}

fn read_window_from_path(path: &Path, start: u64, length: u64) -> Option<Vec<u8>> {
    let file = open_readonly_shared(path).ok()?;
    read_window_from_file(&file, start, length)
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
    if manifest.index_version != INDEX_VERSION
        || manifest.verification.family != VALIDATION_FAMILY
        || manifest.session.schema_version != SESSION_SCHEMA_VERSION
    {
        return SourceVerdict::Reject(RejectReason::UnsupportedVersion);
    }
    let session_id = expected_session_id(journal_path, options.session_id);
    if manifest.session.session_id != session_id {
        return SourceVerdict::Reject(RejectReason::SessionMismatch);
    }
    if observation.size < manifest.frontier.offset {
        return SourceVerdict::Reject(RejectReason::FrontierBeyondFile);
    }
    let frontier_digest = if let Some(data) = options.from {
        frontier_line_digest(data, 0, manifest.frontier.offset)
    } else {
        let window_start = manifest.frontier.offset.saturating_sub(MAX_LINE_WINDOW);
        let window_len = manifest.frontier.offset - window_start;
        let window = match options.file {
            Some(file) => read_window_from_file(file, window_start, window_len),
            None => read_window_from_path(journal_path, window_start, window_len),
        };
        window.and_then(|w| frontier_line_digest(&w, window_start, manifest.frontier.offset))
    };
    if frontier_digest.as_deref() != Some(manifest.frontier.line_digest.as_str()) {
        return SourceVerdict::Reject(RejectReason::FrontierLineMismatch);
    }
    let initialization = head_digest(journal_path, options);
    if initialization.as_deref() != Some(manifest.session.initialization_commit_digest.as_str()) {
        return SourceVerdict::Reject(RejectReason::InitializationMismatch);
    }
    if observation.size == manifest.frontier.offset && options.stat_signals {
        // Cross-platform available-timestamp comparison:
        // - Always verify `mtimeNs` when observed or published;
        // - Verify `ctimeNs` ONLY when the current OS provides `ctimeNs` (Unix); never reject
        //   on Windows where `ctimeNs` is `None`.
        if (observation.mtime_ns.is_some() || manifest.frontier.mtime_ns.is_some())
            && !same_timestamp(
                observation.mtime_ns.as_deref(),
                manifest.frontier.mtime_ns.as_deref(),
            )
        {
            return SourceVerdict::Reject(RejectReason::MtimeChanged);
        }
        if observation.ctime_ns.is_some()
            && !same_timestamp(
                observation.ctime_ns.as_deref(),
                manifest.frontier.ctime_ns.as_deref(),
            )
        {
            return SourceVerdict::Reject(RejectReason::CtimeChanged);
        }
    }
    let mut rows = None;
    let mut working_set = None;
    if options.verify_index {
        let path = index_dir
            .join("g")
            .join(format!("{}.idx", manifest.index.generation));
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                return SourceVerdict::Reject(RejectReason::GenerationMissing);
            }
            Err(_) => return SourceVerdict::Reject(RejectReason::GenerationMalformed),
        };
        if bytes.len() as u64 != manifest.index.bytes || sha256_hex(&bytes) != manifest.index.sha256
        {
            return SourceVerdict::Reject(RejectReason::GenerationDigestMismatch);
        }
        let (parsed_rows, parsed_ws) = match parse_generation(&bytes) {
            Ok(pair) => pair,
            Err(()) => return SourceVerdict::Reject(RejectReason::GenerationMalformed),
        };
        if !rows_aligned(&parsed_rows, &manifest) {
            return SourceVerdict::Reject(RejectReason::GenerationMalformed);
        }
        if fold_rows_latest(&parsed_rows, manifest.frontier.seq)
            != manifest.verification.state_digest
        {
            return SourceVerdict::Reject(RejectReason::StateDigestMismatch);
        }
        if !verify_working_set_against_rows(&parsed_rows, manifest.frontier.seq, &parsed_ws) {
            return SourceVerdict::Reject(RejectReason::StateDigestMismatch);
        }
        rows = Some(parsed_rows);
        working_set = Some(parsed_ws);
    }
    SourceVerdict::Accept(AcceptedSource {
        frontier_seq: manifest.frontier.seq,
        frontier_offset: manifest.frontier.offset,
        manifest,
        rows,
        working_set,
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
    summary: ManifestSummary,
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
    let session_id = expected_session_id(journal_path, explicit_session_id);
    Ok(Manifest {
        index_version: INDEX_VERSION,
        session: ManifestSession {
            session_id,
            schema_version: SESSION_SCHEMA_VERSION,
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
        summary,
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
    if let Ok(existing) = fs::read(&target)
        && existing.len() == bytes.len()
        && sha256_hex(&existing) == generation
    {
        return Ok(());
    }
    let temporary = directory.join(format!(
        ".{generation}-{}.tmp",
        crate::util::ids::new_ref()
    ));
    let res = (|| -> io::Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temporary, &target)?;
        fsync_directory(&directory)
    })();
    if res.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    res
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

/// Retain the newly published generation PLUS the most recent previous generation (2 generations
/// total) to eliminate live-writer rotation `ENOENT` races for concurrent `inspect_session` /
/// `list_session_summaries` readers.
pub(crate) fn cleanup_generations(index_dir: &Path, keep_latest: &str, keep_previous: Option<&str>) {
    let directory = index_dir.join("g");
    let Ok(entries) = fs::read_dir(&directory) else {
        return;
    };
    let keep_latest_name = format!("{keep_latest}.idx");
    let keep_prev_name = keep_previous
        .filter(|p| *p != keep_latest)
        .map(|p| format!("{p}.idx"));

    let mut others: Vec<(SystemTime, String, PathBuf)> = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if !name.ends_with(".idx") {
            continue;
        }
        if name == keep_latest_name {
            continue;
        }
        if keep_prev_name.as_deref() == Some(name.as_str()) {
            continue;
        }
        let mtime = entry
            .metadata()
            .and_then(|m| m.modified())
            .unwrap_or(SystemTime::UNIX_EPOCH);
        others.push((mtime, name, entry.path()));
    }

    let extra_to_keep = if keep_prev_name.is_some() {
        KEEP_GENERATIONS.saturating_sub(2)
    } else {
        KEEP_GENERATIONS.saturating_sub(1)
    };
    others.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
    for (_, _, path) in others.into_iter().skip(extra_to_keep) {
        let _ = fs::remove_file(path);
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
    fn null_value_digest_matches_sha256_of_null() {
        assert_eq!(value_digest(&Value::Null).unwrap(), NULL_VALUE_DIGEST);
    }

    #[test]
    fn generation_rows_preserve_order_and_roundtrip() {
        let rows = vec![IndexRow {
            seq: 1,
            offset: 0,
            length: 12,
            digest: "ab".repeat(32),
            ids: vec![
                ("z:first".into(), "cd".repeat(32)),
                ("a:second".into(), "ef".repeat(32)),
            ],
            meta: RowMeta::default(),
        }];
        let ws = GenerationWorkingSet {
            records: BTreeMap::new(),
            max_pending_directive_seq: 3,
            max_schedule_terminal_order_by_turn: BTreeMap::from([("t1".into(), 2)]),
        };
        let bytes = serialize_generation(&rows, &ws);
        let (parsed_rows, parsed_ws) = parse_generation(&bytes).unwrap();
        assert_eq!(parsed_rows, rows);
        assert_eq!(parsed_rows[0].ids[0].0, "z:first");
        assert_eq!(parsed_rows[0].ids[1].0, "a:second");
        assert_eq!(parsed_ws, ws);
        let digest = fold_rows_latest(&parsed_rows, 1);
        assert_eq!(digest.len(), 64);
    }

    #[test]
    fn cleanup_generations_retains_latest_two() {
        let dir = tempfile::tempdir().unwrap();
        let idx_dir = dir.path().join("index");
        write_generation_file(&idx_dir, &"11".repeat(32), b"a\n").unwrap();
        write_generation_file(&idx_dir, &"22".repeat(32), b"b\n").unwrap();
        write_generation_file(&idx_dir, &"33".repeat(32), b"c\n").unwrap();
        cleanup_generations(&idx_dir, &"33".repeat(32), Some(&"22".repeat(32)));
        let remaining: Vec<String> = fs::read_dir(idx_dir.join("g"))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(remaining.len(), 2);
        assert!(remaining.contains(&format!("{}.idx", "33".repeat(32))));
        assert!(remaining.contains(&format!("{}.idx", "22".repeat(32))));
    }
}
