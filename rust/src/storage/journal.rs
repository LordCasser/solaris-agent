//! 追加式 JSONL 日志:打开即冷重放,损坏分级,每批落盘后序号递增。

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::PathBuf;

use serde_json::{Value, json};

use crate::errors::{Error, Result};

const MAX_RECORD_BYTES: usize = 1024 * 1024;

/// 追加写入边界:生产实现是文件句柄,单元测试可注入失败以验证 faulted 不变量。
trait Sink: Send {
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

/// 一个 session 的追加日志:打开时重放完整行,之后只追加。
///
/// 单进程单写者。`records` 是当前记录状态:打开时由日志重建,之后每次成功
/// 提交都在其上增量更新,因此冷重放与实时追加得到同一投影。`order` 与之
/// 平行,按提交迹维护 id 的首插顺序(即文件序):BTreeMap 只保留字典序,
/// 需要"最新追加记录"语义的读取方从这里取接纳时间序。一次写入或落盘
/// 失败后日志即 faulted:之后每次 append 都以 `storage-failed` 拒绝,不重试、
/// 不继续追加,也不占用序号。
pub struct Journal {
    path: PathBuf,
    seq: u64,
    records: BTreeMap<String, Value>,
    order: Vec<String>,
    handle: Option<Box<dyn Sink>>,
    faulted: bool,
}

impl Journal {
    /// 打开日志:重放完整行、修复或丢弃不完整尾行,再持有追加句柄。
    ///
    /// 路径不存在即空日志;完整区域内的坏行是 `corrupt-session`,不改文件。
    pub fn open(path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|_| storage_failed())?;
        }
        let mut journal = Self {
            path,
            seq: 0,
            records: BTreeMap::new(),
            order: Vec::new(),
            handle: None,
            faulted: false,
        };
        journal.load()?;
        Ok(journal)
    }

    /// 当前提交序号;0 表示这个 session 还没有任何记录。
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// 日志文件路径(session 级 artifact 目录由它派生)。
    pub(crate) fn path(&self) -> &std::path::Path {
        &self.path
    }

    /// 重放重建的记录快照:变更 id → 最新 value。
    pub fn records(&self) -> &BTreeMap<String, Value> {
        &self.records
    }

    /// 记录 id 的首插顺序:重放序即文件序,此后新 id 追加、覆盖原位保留。
    ///
    /// 与 Python dict / TS Map 的插入序语义一致:一个键只在首次提交时入序,
    /// 覆盖不改变它的位置。需要"最新追加记录"语义的读取方(如停止收尾的
    /// pending attempt 选取)以该序为接纳时间序,BTreeMap 的字典序与此无关。
    pub fn order(&self) -> &[String] {
        &self.order
    }

    /// 重放完整行,再修复或丢弃一段没有换行结尾的尾字节。
    fn load(&mut self) -> Result<()> {
        let data = match fs::read(&self.path) {
            Ok(data) => data,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(_) => return Err(storage_failed()),
        };
        let complete = data
            .iter()
            .rposition(|byte| *byte == b'\n')
            .map_or(0, |last| last + 1);
        self.replay(&data[..complete])?;
        let writer = self.open_writer()?;
        self.handle = Some(writer);
        let tail = &data[complete..];
        if !tail.is_empty() {
            self.repair_tail(tail, complete as u64)?;
        }
        Ok(())
    }

    /// 从完整行重建 records;seq 必须从 1 连续。
    fn replay(&mut self, data: &[u8]) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        let text = std::str::from_utf8(data).map_err(|_| corrupt_session())?;
        for line in text[..text.len() - 1].split('\n') {
            let row = decode(line, self.seq + 1)?;
            for change in row["changes"].as_array().into_iter().flatten() {
                let id = change["id"].as_str().unwrap_or_default();
                self.upsert(id, change["value"].clone());
            }
            self.seq += 1;
        }
        Ok(())
    }

    /// 尾修:内容完整的一批只补换行并保留,残缺写入才截断。
    ///
    /// 尾字节按下一批的完整判据解析(`json` 解析加 `version`/`seq`/`changes`
    /// 形状校验):成立说明写入已经完成、只差终止符,于是补上新行并保留该批;
    /// 否则是撕裂写入,按最后一个完整行截断。
    fn repair_tail(&mut self, tail: &[u8], size: u64) -> Result<()> {
        let content_complete =
            std::str::from_utf8(tail).is_ok_and(|text| decode(text, self.seq + 1).is_ok());
        if !content_complete {
            return self.truncate_tail(size);
        }
        let mut kept = tail.to_vec();
        kept.push(b'\n');
        self.write_line(b"\n")?;
        self.replay(&kept)
    }

    /// 尾修:按最后一个完整行截断并落盘。
    fn truncate_tail(&self, size: u64) -> Result<()> {
        let handle = OpenOptions::new()
            .write(true)
            .open(&self.path)
            .map_err(|_| storage_failed())?;
        handle.set_len(size).map_err(|_| storage_failed())?;
        handle.sync_all().map_err(|_| storage_failed())
    }

    /// 追加句柄:单写者,生命周期跟随本次打开。
    fn open_writer(&self) -> Result<Box<dyn Sink>> {
        OpenOptions::new()
            .append(true)
            .create(true)
            .open(&self.path)
            .map(|handle| Box::new(handle) as Box<dyn Sink>)
            .map_err(|_| storage_failed())
    }

    /// 校验一个变更批,追加成一行并落盘,成功后递增序号。
    ///
    /// 写入或落盘失败即置 faulted:坏写不占序号,之后每次 append 都以
    /// `storage-failed` 拒绝,不重试也不在其后继续追加。
    pub fn append(&mut self, changes: &[Value]) -> Result<u64> {
        let Some(handle) = self.handle.as_mut() else {
            return Err(Error::new("session-closed", 503));
        };
        if self.faulted {
            return Err(storage_failed());
        }
        validate_changes(changes)?;
        let mut line = encode_line(self.seq + 1, changes)?;
        line.push('\n');
        let written = write_batch(handle, line.as_bytes());
        if written.is_err() {
            self.faulted = true;
            return Err(storage_failed());
        }
        for change in changes {
            let id = change["id"].as_str().unwrap_or_default();
            self.upsert(id, change["value"].clone());
        }
        self.seq += 1;
        Ok(self.seq)
    }

    /// 以首插位保置覆盖一条记录:新 id 追加进插入序,已有 id 原位更新。
    fn upsert(&mut self, id: &str, value: Value) {
        if !self.records.contains_key(id) {
            self.order.push(id.to_owned());
        }
        self.records.insert(id.to_owned(), value);
    }

    /// 关闭追加句柄;之后追加返回 `session-closed`。
    ///
    /// 句柄由 `File` 的 drop 关闭,std 无法回报 close 错误。
    pub fn close(&mut self) {
        self.handle = None;
    }

    /// 通过追加句柄写一段字节并落盘。
    fn write_line(&mut self, bytes: &[u8]) -> Result<()> {
        let Some(handle) = self.handle.as_mut() else {
            return Err(Error::new("session-closed", 503));
        };
        write_batch(handle, bytes).map_err(|_| storage_failed())
    }
}

/// 一次写入加落盘;两步任一失败都不算这一批已提交。
fn write_batch(handle: &mut Box<dyn Sink>, bytes: &[u8]) -> io::Result<()> {
    handle.write_all(bytes)?;
    handle.sync_all()
}

/// 解析一行重放记录;任何偏离批次形状都按损坏处理。
fn decode(line: &str, expected_seq: u64) -> Result<Value> {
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
fn encode_line(seq: u64, changes: &[Value]) -> Result<String> {
    let line = json!({"version": 1, "seq": seq, "changes": changes});
    let text = serde_json::to_string(&line).map_err(|_| Error::new("invalid-json", 400))?;
    if text.len() > MAX_RECORD_BYTES {
        return Err(Error::new("record-too-large", 413));
    }
    Ok(text)
}

/// 每个变更必须是带合法 id 与 value 的对象,且批内 id 唯一。
fn validate_changes(changes: &[Value]) -> Result<()> {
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

/// 变更 id 形状:字母数字起始,后续允许 `-`/`_`/`.`/`:`,最长 128。
fn valid_id(id: &str) -> bool {
    let valid_len = (1..=128).contains(&id.chars().count());
    let head_ok = id.chars().next().is_some_and(|c| c.is_ascii_alphanumeric());
    valid_len
        && head_ok
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | ':'))
}

/// 完整区域内任何坏行:拒绝且不修复。
fn corrupt_session() -> Error {
    Error::new("corrupt-session", 503)
}

/// 读写失败:调用方可重试,不改变已有事实。
fn storage_failed() -> Error {
    Error::new("storage-failed", 503)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use serde_json::json;

    use super::{Journal, Sink, decode, valid_id};

    /// 前若干次写入失败的句柄替身:模拟一次真实的存储故障。
    ///
    /// 失败用尽后委托给真实文件,因此没有 faulted 不变量的日志会静默重试并
    /// 继续追加,测试才能捕获回归。
    struct Failing {
        failures: usize,
    }

    impl Sink for Failing {
        fn write_all(&mut self, _bytes: &[u8]) -> std::io::Result<()> {
            if self.failures > 0 {
                self.failures -= 1;
                return Err(std::io::Error::other("no space left on device"));
            }
            Ok(())
        }

        fn sync_all(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn journal(directory: &Path) -> Journal {
        Journal::open(directory.join("session.jsonl")).unwrap()
    }

    #[test]
    fn change_ids_allow_record_prefixes_but_not_separators() {
        assert!(valid_id("request:5f3a"));
        assert!(valid_id("input:r1"));
        assert!(valid_id("session"));
        assert!(!valid_id(".hidden"));
        assert!(!valid_id("bad id"));
        assert!(!valid_id(""));
    }

    #[test]
    fn replayed_lines_must_match_the_batch_shape() {
        assert!(decode(r#"{"version":1,"seq":2,"changes":[]}"#, 2).is_ok());
        assert_eq!(
            decode(r#"{"version":1,"seq":3,"changes":[]}"#, 2)
                .err()
                .map(|error| error.code),
            Some("corrupt-session".into())
        );
        assert!(decode(r#"{"version":2,"seq":2,"changes":[]}"#, 2).is_err());
        assert!(decode(r#"{"version":1,"seq":2}"#, 2).is_err());
        assert!(decode(r#"{"version":1,"seq":2,"changes":[{"id":"a"}]}"#, 2).is_err());
        assert!(decode("not json", 1).is_err());
    }

    #[test]
    fn closed_journal_rejects_further_appends() {
        let directory = tempfile::tempdir().unwrap();
        let mut journal = journal(directory.path());
        let init = json!({"id": "session", "value": {"createdAt": "t0"}});
        assert_eq!(journal.append(&[init]).unwrap(), 1);
        journal.close();
        let late = json!({"id": "session", "value": {"createdAt": "t1"}});
        assert_eq!(
            journal.append(&[late]).err().map(|error| error.code),
            Some("session-closed".into())
        );
    }

    #[test]
    fn append_failure_faults_the_journal_without_consuming_a_seq() {
        let directory = tempfile::tempdir().unwrap();
        let mut journal = journal(directory.path());
        let init = json!({"id": "session", "value": {"createdAt": "t0"}});
        assert_eq!(journal.append(&[init]).unwrap(), 1);
        let size_before = std::fs::metadata(directory.path().join("session.jsonl"))
            .unwrap()
            .len();
        journal.handle = Some(Box::new(Failing { failures: 1 }));

        let note = json!({"id": "input:r1", "value": {"status": "accepted"}});
        assert_eq!(
            journal
                .append(&[note.clone()])
                .err()
                .map(|error| error.code),
            Some("storage-failed".into())
        );
        assert_eq!(journal.seq(), 1, "a failed write does not consume a seq");
        assert!(
            journal.records().get("input:r1").is_none(),
            "a failed write commits no record"
        );

        // 替身此后会成功,所以只有 faulted 不变量能拒绝这次追加。
        assert_eq!(
            journal.append(&[note]).err().map(|error| error.code),
            Some("storage-failed".into())
        );
        assert_eq!(journal.seq(), 1);
        assert_eq!(
            std::fs::metadata(directory.path().join("session.jsonl"))
                .unwrap()
                .len(),
            size_before
        );
    }

    #[test]
    fn complete_tail_without_newline_is_kept_with_its_terminator() {
        let directory = tempfile::tempdir().unwrap();
        let complete = concat!(
            r#"{"version":1,"seq":1,"changes":[{"id":"session","value":{"createdAt":"t0"}}]}"#,
            "\n",
            r#"{"version":1,"seq":2,"changes":[{"id":"input:r1","value":{"status":"completed"}}]}"#
        );
        std::fs::write(directory.path().join("session.jsonl"), complete).unwrap();

        let journal = journal(directory.path());
        assert_eq!(
            journal.seq(),
            2,
            "a content-complete tail is a committed batch"
        );
        assert_eq!(journal.records()["input:r1"]["status"], "completed");
        let repaired = std::fs::read_to_string(directory.path().join("session.jsonl")).unwrap();
        assert_eq!(repaired, format!("{complete}\n"));
    }

    #[test]
    fn torn_tail_is_truncated_and_never_committed() {
        let directory = tempfile::tempdir().unwrap();
        let complete = concat!(
            r#"{"version":1,"seq":1,"changes":[{"id":"session","value":{"createdAt":"t0"}}]}"#,
            "\n"
        );
        let torn = r#"{"version":1,"seq":2,"chang"#;
        std::fs::write(
            directory.path().join("session.jsonl"),
            format!("{complete}{torn}"),
        )
        .unwrap();

        let journal = journal(directory.path());
        assert_eq!(journal.seq(), 1);
        assert_eq!(
            std::fs::read_to_string(directory.path().join("session.jsonl")).unwrap(),
            complete
        );
    }

    #[test]
    fn tail_line_with_the_wrong_seq_is_treated_as_torn() {
        let directory = tempfile::tempdir().unwrap();
        let complete = concat!(
            r#"{"version":1,"seq":1,"changes":[{"id":"session","value":{"createdAt":"t0"}}]}"#,
            "\n"
        );
        let misplaced =
            r#"{"version":1,"seq":9,"changes":[{"id":"input:r1","value":{"status":"accepted"}}]}"#;
        std::fs::write(
            directory.path().join("session.jsonl"),
            format!("{complete}{misplaced}"),
        )
        .unwrap();

        let journal = journal(directory.path());
        assert_eq!(journal.seq(), 1);
        assert_eq!(
            std::fs::read_to_string(directory.path().join("session.jsonl")).unwrap(),
            complete
        );
    }
}
