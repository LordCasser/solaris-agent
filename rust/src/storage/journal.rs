//! 追加式 JSONL 日志:打开即冷重放,损坏分级,每批落盘后序号递增。

use std::collections::{BTreeMap, BTreeSet};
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
/// 需要"最新追加记录"语义的读取方从这里取接纳时间序。`batches` 另存每个
/// 已提交批次的物理版本,供按 seq 集合还原历史快照。一次写入或落盘失败后
/// 日志即 faulted:之后每次 append 都以 `storage-failed` 拒绝,不重试、
/// 不继续追加,也不占用序号。
pub struct Journal {
    path: PathBuf,
    seq: u64,
    records: BTreeMap<String, Value>,
    order: Vec<String>,
    /// 已提交批次的物理版本:下标 `seq - 1`,值是批内 changes 的独立克隆。
    /// 与 `records` 的当前投影分开,只由成功提交或重放的批次追加。
    batches: Vec<Vec<(String, Value)>>,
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
            batches: Vec::new(),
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

    /// 按已提交 seq 集合与 until 上界还原每 id 在范围内最后一次物理写入。
    ///
    /// `seqs` 为 `None` 表示全部已提交批次,空集合返回空快照;`until_seq`
    /// 为 `None` 表示当前 `seq`。两个条件取交集,按批次顺序 upsert,因此
    /// `null` 与其它 JSON 值一样参与覆盖,不表示删除。返回值是独立克隆,
    /// 修改快照或之后的 `records` 变化都不会改写历史版本。
    pub(crate) fn snapshot(
        &self,
        seqs: Option<&BTreeSet<u64>>,
        until_seq: Option<u64>,
    ) -> BTreeMap<String, Value> {
        let until = until_seq.unwrap_or(self.seq);
        let mut latest = BTreeMap::new();
        for (index, changes) in self.batches.iter().enumerate() {
            let seq = index as u64 + 1;
            if seq > until {
                break;
            }
            if seqs.is_some_and(|seqs| !seqs.contains(&seq)) {
                continue;
            }
            for (id, value) in changes {
                latest.insert(id.clone(), value.clone());
            }
        }
        latest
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
            let batch = row["changes"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|change| {
                    (
                        change["id"].as_str().unwrap_or_default().to_owned(),
                        change["value"].clone(),
                    )
                })
                .collect();
            self.publish(batch);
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
        let batch = changes
            .iter()
            .map(|change| {
                (
                    change["id"].as_str().unwrap_or_default().to_owned(),
                    change["value"].clone(),
                )
            })
            .collect();
        self.publish(batch);
        Ok(self.seq)
    }

    /// 以首插位保置覆盖一条记录:新 id 追加进插入序,已有 id 原位更新。
    fn upsert(&mut self, id: &str, value: Value) {
        if !self.records.contains_key(id) {
            self.order.push(id.to_owned());
        }
        self.records.insert(id.to_owned(), value);
    }

    /// 发布一个已落盘批次:更新当前投影,追加不可变版本索引并递增序号。
    fn publish(&mut self, changes: Vec<(String, Value)>) {
        for (id, value) in &changes {
            self.upsert(id, value.clone());
        }
        self.batches.push(changes);
        self.seq += 1;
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

/// 变更 id 形状:非空、ASCII 字母数字起始,后续允许 `-`/`_`/`.`/`:`。
fn valid_id(id: &str) -> bool {
    let head_ok = id.chars().next().is_some_and(|c| c.is_ascii_alphanumeric());
    head_ok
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
    use std::collections::BTreeSet;
    use std::path::Path;

    use serde_json::{Value, json};

    use super::{Journal, MAX_RECORD_BYTES, Sink, decode, valid_id};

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
    fn long_namespaced_keys_preserve_snapshots_replay_and_batch_rejections() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut live = Journal::open(&path).unwrap();
        let key = format!("record:{}:leaf_1-2", "segment.A0:".repeat(64));
        let other = format!("{key}:next");
        assert!(key.len() > 128);
        live.append(&[json!({"id": key, "value": {"version": 1}})])
            .unwrap();
        let first = live.snapshot(Some(&BTreeSet::from([1])), None);
        live.append(&[
            json!({"id": key, "value": {"version": 2}}),
            json!({"id": other, "value": null}),
        ])
        .unwrap();
        assert_eq!(first[&key]["version"], 1);
        assert_eq!(live.snapshot(None, Some(1)), first);
        assert_eq!(live.records()[&key]["version"], 2);
        let latest = live.snapshot(None, None);
        let order = live.order().to_vec();
        let before = std::fs::read(&path).unwrap();

        let invalid = [
            vec![],
            vec![json!({"id": "", "value": true})],
            vec![json!({"id": ".hidden", "value": true})],
            vec![json!({"id": "bad/id", "value": true})],
            vec![json!({"id": "bad id", "value": true})],
            vec![json!({"id": "aé", "value": true})],
            vec![json!({"id": "missing-value"})],
            vec![json!({"value": true})],
            vec![json!(["invalid-shape"])],
            vec![
                json!({"id": key, "value": 3}),
                json!({"id": key, "value": 4}),
            ],
        ];
        for changes in invalid {
            assert_eq!(live.append(&changes).unwrap_err().code, "invalid-change");
            assert_eq!(live.seq(), 2);
            assert_eq!(live.snapshot(None, None), latest);
            assert_eq!(live.records(), &latest);
            assert_eq!(live.order(), order);
            assert_eq!(std::fs::read(&path).unwrap(), before);
        }
        assert_eq!(
            live.append(&[json!({"id": "r".repeat(MAX_RECORD_BYTES), "value": true})])
                .unwrap_err()
                .code,
            "record-too-large"
        );
        assert_eq!(live.seq(), 2);
        assert_eq!(live.snapshot(None, None), latest);
        assert_eq!(std::fs::read(&path).unwrap(), before);
        live.close();

        let cold = Journal::open(&path).unwrap();
        assert_eq!(cold.seq(), 2);
        assert_eq!(cold.records(), &latest);
        assert_eq!(cold.order(), order);
        assert_eq!(cold.snapshot(None, None), latest);
        assert_eq!(cold.snapshot(Some(&BTreeSet::from([1])), None), first);
        assert_eq!(std::fs::read(&path).unwrap(), before);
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
        let before = journal.snapshot(None, None);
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
        assert_eq!(
            journal.snapshot(None, None),
            before,
            "a failed write publishes no version"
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

    #[test]
    fn snapshot_follows_the_seq_set_instead_of_a_contiguous_window() {
        let directory = tempfile::tempdir().unwrap();
        let mut journal = journal(directory.path());
        journal
            .append(&[json!({"id": "shared", "value": {"version": "A1"}})])
            .unwrap();
        journal
            .append(&[
                json!({"id": "shared", "value": {"version": "A2"}}),
                json!({"id": "nullable", "value": null}),
            ])
            .unwrap();
        journal
            .append(&[json!({"id": "shared", "value": {"version": "A3"}})])
            .unwrap();
        journal
            .append(&[
                json!({"id": "shared", "value": {"version": "A4"}}),
                json!({"id": "a4-only", "value": true}),
            ])
            .unwrap();
        journal
            .append(&[
                json!({"id": "shared", "value": {"version": "B4"}}),
                json!({"id": "b4-only", "value": true}),
            ])
            .unwrap();

        let branch = BTreeSet::from([1, 2, 3, 5]);
        let snapshot = journal.snapshot(Some(&branch), None);
        assert_eq!(snapshot["shared"]["version"], "B4");
        assert!(snapshot.get("nullable").is_some_and(Value::is_null));
        assert_eq!(snapshot["b4-only"], true);
        assert!(!snapshot.contains_key("a4-only"));

        let bounded = journal.snapshot(Some(&branch), Some(4));
        assert_eq!(bounded["shared"]["version"], "A3");
        assert!(!bounded.contains_key("a4-only"));
        assert!(!bounded.contains_key("b4-only"));

        assert!(journal.snapshot(Some(&BTreeSet::new()), None).is_empty());
        assert_eq!(journal.snapshot(None, None), journal.records().clone());
    }

    #[test]
    fn live_and_cold_replay_publish_the_same_repaired_versions() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut live = Journal::open(&path).unwrap();
        live.append(&[json!({"id": "shared", "value": {"version": 1}})])
            .unwrap();
        live.append(&[
            json!({"id": "shared", "value": {"version": 2}}),
            json!({"id": "tail", "value": true}),
        ])
        .unwrap();
        let selected = live.snapshot(Some(&BTreeSet::from([1, 2])), Some(2));
        let latest = live.snapshot(None, None);
        live.close();

        let bytes = std::fs::read(&path).unwrap();
        assert_eq!(bytes.last(), Some(&b'\n'));
        std::fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
        let cold = Journal::open(&path).unwrap();
        assert_eq!(cold.seq(), 2, "a content-complete tail is committed");
        assert_eq!(
            cold.snapshot(Some(&BTreeSet::from([1, 2])), Some(2)),
            selected
        );
        assert_eq!(cold.snapshot(None, None), latest);
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        drop(cold);

        let complete = std::fs::read(&path).unwrap();
        let torn = [complete.as_slice(), b"{\"version\":1"].concat();
        std::fs::write(&path, torn).unwrap();
        let reopened = Journal::open(&path).unwrap();
        assert_eq!(reopened.seq(), 2, "a torn tail is never committed");
        assert_eq!(reopened.snapshot(None, None), latest);
        assert_eq!(std::fs::read(&path).unwrap(), complete);
    }

    #[test]
    fn record_too_large_publishes_no_version_or_bytes() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        journal
            .append(&[json!({"id": "accepted", "value": true})])
            .unwrap();
        let before = journal.snapshot(None, None);
        let bytes = std::fs::read(&path).unwrap();

        let oversized = "x".repeat(MAX_RECORD_BYTES);
        assert_eq!(
            journal
                .append(&[json!({"id": "oversized", "value": oversized})])
                .err()
                .map(|error| error.code),
            Some("record-too-large".into())
        );
        assert_eq!(journal.seq(), 1);
        assert!(!journal.records().contains_key("oversized"));
        assert_eq!(journal.snapshot(None, None), before);
        assert_eq!(
            std::fs::read(&path).unwrap(),
            bytes,
            "size rejection precedes the write"
        );
    }

    #[test]
    fn snapshots_are_independent_clones_of_committed_versions() {
        let directory = tempfile::tempdir().unwrap();
        let mut journal = journal(directory.path());
        let mut input = json!({"nested": {"count": 1}, "items": [{"count": 1}]});
        journal
            .append(&[json!({"id": "value", "value": input.clone()})])
            .unwrap();
        let expected = input.clone();
        let first = journal.snapshot(Some(&BTreeSet::from([1])), None);

        input["nested"]["count"] = json!(2);
        input["items"][0]["count"] = json!(2);
        assert_eq!(journal.records()["value"], expected);
        assert_eq!(first["value"], expected);

        let mut returned = journal.snapshot(None, None);
        returned.get_mut("value").unwrap()["nested"]["count"] = json!(9);
        assert_eq!(first["value"], expected);
        assert_eq!(journal.snapshot(None, None)["value"], expected);

        journal
            .append(&[json!({"id": "value", "value": {"nested": {"count": 3}}})])
            .unwrap();
        assert_eq!(first["value"], expected);
        assert_eq!(
            journal.snapshot(Some(&BTreeSet::from([1])), None)["value"],
            expected
        );
        assert_eq!(journal.records()["value"]["nested"]["count"], 3);
        assert_eq!(
            journal.snapshot(Some(&BTreeSet::from([2])), None)["value"]["nested"]["count"],
            3
        );

        journal.records.get_mut("value").unwrap()["nested"]["count"] = json!(4);
        assert_eq!(
            journal.snapshot(Some(&BTreeSet::from([1])), None)["value"],
            expected
        );
        assert_eq!(journal.snapshot(None, None)["value"]["nested"]["count"], 3);
    }
}
