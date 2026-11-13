//! 追加式 JSONL 日志:打开即冷重放,损坏分级,每批落盘后序号递增。

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::Arc;

use serde_json::{Value, json};

use crate::errors::{Error, Result};

use super::response;

const MAX_RECORD_BYTES: usize = 1024 * 1024;

/// 活日志里保留的派生序号上界数。
///
/// 正在读的一页,加上一次提交前发出的游标。再老的上界换出后由 session 重算。
const DERIVED_SEQ_BOUND_CAPACITY: usize = 2;

/// session 按已发布上界记下的序号列表。Journal 不解释内容。
///
/// `order` 的队首最久未用,队尾最近使用。命中只克隆 `Arc`,不克隆 `Vec`。
struct DerivedSeqCache {
    order: VecDeque<u64>,
    lists: HashMap<u64, Arc<Vec<u64>>>,
}

impl DerivedSeqCache {
    fn new() -> Self {
        Self {
            order: VecDeque::new(),
            lists: HashMap::new(),
        }
    }

    fn hit(&mut self, until: u64) -> Option<Arc<Vec<u64>>> {
        let seqs = Arc::clone(self.lists.get(&until)?);
        self.touch(until);
        Some(seqs)
    }

    fn remember(&mut self, until: u64, seqs: Arc<Vec<u64>>) {
        if self.lists.insert(until, seqs).is_some() {
            self.touch(until);
            return;
        }
        self.order.push_back(until);
        while self.lists.len() > DERIVED_SEQ_BOUND_CAPACITY {
            let oldest = self.order.pop_front().expect("order tracks every bound");
            self.lists.remove(&oldest);
        }
    }

    fn touch(&mut self, until: u64) {
        if let Some(index) = self.order.iter().position(|bound| *bound == until) {
            self.order.remove(index);
        }
        self.order.push_back(until);
    }
}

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
/// 已提交批次的完整逻辑版本,供按 seq 集合还原历史快照。`versions_by_id`
/// 只保存指向这些批次的槽,因此按 id 读版本不必再扫全部批次。一次写入或
/// 落盘失败后日志即 faulted:之后每次 append 都以 `storage-failed` 拒绝,
/// 不重试、不继续追加,也不占用序号。
pub struct Journal {
    path: PathBuf,
    seq: u64,
    records: BTreeMap<String, Value>,
    order: Vec<String>,
    /// 已提交批次的完整逻辑版本:下标 `seq - 1`,值是批内 changes 的独立克隆。
    /// 与 `records` 的当前投影分开,只由成功提交或重放的批次追加。
    batches: Vec<Vec<(String, Value)>>,
    /// id → 已发布版本槽,按 commit seq 升序。槽是 `(seq, 批下标, 批内下标)`,
    /// value 仍只活在 `batches`;读路径从那里克隆,索引本身不再存一份 JSON。
    versions_by_id: HashMap<String, Vec<VersionSlot>>,
    /// session 按某个已发布上界填入的序号列表。Journal 不解释、不填充;
    /// 只留最近使用的两个上界。冷开是新的 Journal,列表为空,由 session 重算。
    derived_seqs: RefCell<DerivedSeqCache>,
    handle: Option<Box<dyn Sink>>,
    faulted: bool,
    #[cfg(test)]
    trace: RefCell<Option<ReadTrace>>,
}

/// 一条已发布 change 在 `batches` 中的位置。不持有 value。
struct VersionSlot {
    seq: u64,
    batch: usize,
    change: usize,
}

/// 测试观察:一次读碰过哪些 id、多少版本槽、多少批次和多少次 value 克隆。
/// 未开启时不分配。不是存储合同,也不从包入口导出。
#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReadTrace {
    pub births: Vec<String>,
    pub versions: Vec<String>,
    pub ids: u64,
    pub slots: u64,
    pub batches: u64,
    pub clones: u64,
}

impl Journal {
    /// Replace only this Journal's test sink; production writes retain the original sink.
    #[cfg(test)]
    pub(crate) fn fail_append(&mut self, on_sync: bool) {
        struct FailedSink {
            inner: Box<dyn Sink>,
            on_sync: bool,
        }
        impl Sink for FailedSink {
            fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
                if self.on_sync {
                    self.inner.write_all(bytes)
                } else {
                    Err(io::Error::other("injected Journal write failure"))
                }
            }
            fn sync_all(&mut self) -> io::Result<()> {
                Err(io::Error::other("injected Journal sync failure"))
            }
        }
        self.handle = Some(Box::new(FailedSink {
            inner: self.handle.take().expect("open test Journal"),
            on_sync,
        }));
    }

    /// A thread-local body fault guard, used only by Session's current-thread tests.
    #[cfg(test)]
    pub(crate) fn fail_response_body(on_sync: bool) -> impl Drop {
        response::fail_body(if on_sync {
            response::BodyFailure::Sync
        } else {
            response::BodyFailure::Write
        })
    }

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
            versions_by_id: HashMap::new(),
            derived_seqs: RefCell::new(DerivedSeqCache::new()),
            handle: None,
            faulted: false,
            #[cfg(test)]
            trace: RefCell::new(None),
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

    /// 按 seq 升序枚举单条记录在固定上界内的已提交版本,返回独立克隆。
    ///
    /// 只走该 id 的版本槽,成本随版本数而不是批次数。`None` 捕获当前 seq;
    /// 缺失 id、或上界早于首版,为空。关闭追加句柄不影响读取。返回值和
    /// `snapshot` 一样是克隆,不与 `batches` 共享可变 JSON。
    pub(crate) fn versions(&self, identifier: &str, until_seq: Option<u64>) -> Vec<(u64, Value)> {
        #[cfg(test)]
        self.trace_id(false, identifier);
        let until = until_seq.unwrap_or(self.seq);
        let Some(slots) = self.versions_by_id.get(identifier) else {
            return Vec::new();
        };
        let mut versions = Vec::new();
        for slot in slots {
            #[cfg(test)]
            if let Some(trace) = self.trace.borrow_mut().as_mut() {
                trace.slots += 1;
            }
            if slot.seq > until {
                break;
            }
            #[cfg(test)]
            if let Some(trace) = self.trace.borrow_mut().as_mut() {
                trace.clones += 1;
            }
            let value = self.batches[slot.batch][slot.change].1.clone();
            versions.push((slot.seq, value));
        }
        versions
    }

    /// 该 id 在上界内的首次提交序号;不克隆 value,不扫批次,也不读其它 id。
    ///
    /// 未知 id,以及出生晚于上界,返回 `None`。`None` 上界表示当前 seq。
    /// 不认识 `input:`、round 或 workflow,也不从包入口导出;要 value 的
    /// 调用方继续用 `versions`。
    pub(crate) fn first_commit_seq(&self, identifier: &str, until_seq: Option<u64>) -> Option<u64> {
        #[cfg(test)]
        self.trace_id(true, identifier);
        let first_seq = self
            .versions_by_id
            .get(identifier)
            .and_then(|slots| slots.first().map(|slot| slot.seq));
        let Some(first_seq) = first_seq else {
            return None;
        };
        #[cfg(test)]
        self.trace_slot();
        let until = until_seq.unwrap_or(self.seq);
        (first_seq <= until).then_some(first_seq)
    }

    /// session 先前为这个上界记下的序号列表。Journal 不解释内容。
    ///
    /// 命中把该上界标成最近使用,并交回同一份 `Arc`。调用方拿到的是共享
    /// 所有权,不是 `RefCell` 借用,因此可以接着调用其它 `&self` 方法。
    /// 没有记下、或已被换出,返回 `None`。
    pub(crate) fn cached_seqs(&self, until: u64) -> Option<Arc<Vec<u64>>> {
        self.derived_seqs.borrow_mut().hit(until)
    }

    /// 当前缓存的上界条目数。测试观察,不是存储合同。
    #[cfg(test)]
    pub(crate) fn derived_seq_entries(&self) -> usize {
        self.derived_seqs.borrow().lists.len()
    }

    /// 记下 session 从已发布提交导出的序号列表。同键覆盖;Journal 不校验语义。
    ///
    /// 超过两个上界时丢掉最久未用的一个。传入的 `Arc` 被原样保存,不复制 `Vec`。
    pub(crate) fn remember_seqs(&self, until: u64, seqs: Arc<Vec<u64>>) {
        self.derived_seqs.borrow_mut().remember(until, seqs);
    }

    #[cfg(test)]
    pub(crate) fn trace_reads(&self) {
        *self.trace.borrow_mut() = Some(ReadTrace {
            births: Vec::new(),
            versions: Vec::new(),
            ids: 0,
            slots: 0,
            batches: 0,
            clones: 0,
        });
    }

    #[cfg(test)]
    pub(crate) fn take_traced_reads(&self) -> ReadTrace {
        let mut slot = self.trace.borrow_mut();
        let Some(trace) = slot.as_mut() else {
            return ReadTrace {
                births: Vec::new(),
                versions: Vec::new(),
                ids: 0,
                slots: 0,
                batches: 0,
                clones: 0,
            };
        };
        let snapshot = trace.clone();
        trace.births.clear();
        trace.versions.clear();
        trace.ids = 0;
        trace.slots = 0;
        trace.batches = 0;
        trace.clones = 0;
        snapshot
    }

    #[cfg(test)]
    pub(crate) fn stop_trace(&self) {
        *self.trace.borrow_mut() = None;
    }

    #[cfg(test)]
    fn trace_id(&self, birth: bool, identifier: &str) {
        let mut slot = self.trace.borrow_mut();
        let Some(trace) = slot.as_mut() else {
            return;
        };
        if birth {
            trace.births.push(identifier.to_owned());
        } else {
            trace.versions.push(identifier.to_owned());
        }
        trace.ids += 1;
    }

    #[cfg(test)]
    fn trace_slot(&self) {
        if let Some(trace) = self.trace.borrow_mut().as_mut() {
            trace.slots += 1;
        }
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
            let batch = self.logical_batch(&row)?;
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
        let row = match std::str::from_utf8(tail)
            .map_err(|_| corrupt_session())
            .and_then(|text| decode(text, self.seq + 1))
        {
            Ok(row) => row,
            Err(_) => return self.truncate_tail(size),
        };
        // A complete outer batch must hydrate before even its newline is repaired.
        let batch = self.logical_batch(&row)?;
        self.write_line(b"\n")?;
        self.publish(batch);
        Ok(())
    }

    fn logical_batch(&self, row: &Value) -> Result<Vec<(String, Value)>> {
        let changes = row["changes"].as_array().ok_or_else(corrupt_session)?;
        let logical = response::decode(changes, &self.records, &self.path, |seqs, upper| {
            self.snapshot(seqs, upper)
        })?;
        Ok(logical
            .into_iter()
            .map(|change| {
                (
                    change["id"].as_str().unwrap_or_default().to_owned(),
                    change["value"].clone(),
                )
            })
            .collect())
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
        if self.handle.is_none() {
            return Err(Error::new("session-closed", 503));
        }
        if self.faulted {
            return Err(storage_failed());
        }
        validate_changes(changes)?;
        let physical = response::encode(changes, &self.records, &self.path, |seqs, upper| {
            self.snapshot(seqs, upper)
        })?;
        let mut line = encode_line(self.seq + 1, &physical)?;
        line.push('\n');
        let handle = self.handle.as_mut().expect("checked append handle");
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
    ///
    /// 只在写入落盘成功或冷重放确认批次后调用。id 版本槽与 `batches` 一起
    /// 延长;拒写、faulted 和损坏行不会到这里,因此读路径只消费已验证数据。
    fn publish(&mut self, changes: Vec<(String, Value)>) {
        let batch_index = self.batches.len();
        let seq = self.seq + 1;
        for (change_index, (id, value)) in changes.iter().enumerate() {
            self.upsert(id, value.clone());
            let slot = VersionSlot {
                seq,
                batch: batch_index,
                change: change_index,
            };
            if let Some(slots) = self.versions_by_id.get_mut(id) {
                slots.push(slot);
            } else {
                self.versions_by_id.insert(id.clone(), vec![slot]);
            }
        }
        self.batches.push(changes);
        self.seq = seq;
    }

    /// Whether the append handle has been closed; reading this never changes the journal.
    pub(crate) fn closed(&self) -> bool {
        self.handle.is_none()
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
    if text.len() + 1 > MAX_RECORD_BYTES {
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
    use std::collections::{BTreeMap, BTreeSet};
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
    fn derived_seq_cache_keeps_two_recent_bounds_and_shares_the_vec() {
        fn assert_send<T: Send>() {}
        assert_send::<Journal>();

        let directory = tempfile::tempdir().unwrap();
        let journal = journal(directory.path());
        let mut retained = std::collections::HashMap::new();
        for until in 1..=20 {
            let seqs = std::sync::Arc::new(vec![until, until]);
            journal.remember_seqs(until, std::sync::Arc::clone(&seqs));
            retained.insert(until, seqs);
            assert!(
                journal.derived_seq_entries() <= 2,
                "bound {until} left {} entries",
                journal.derived_seq_entries()
            );
        }
        assert_eq!(journal.derived_seq_entries(), 2);
        assert!(journal.cached_seqs(18).is_none(), "an older bound is gone");

        let page = journal.cached_seqs(20).unwrap();
        assert!(std::sync::Arc::ptr_eq(&page, &retained[&20]));
        let before = std::sync::Arc::strong_count(&page);
        let again = journal.cached_seqs(20).unwrap();
        assert!(std::sync::Arc::ptr_eq(&again, &page));
        assert_eq!(std::sync::Arc::strong_count(&page), before + 1);
        assert_eq!(again.as_slice(), &[20, 20]);

        let cursor = journal.cached_seqs(19).unwrap();
        assert!(std::sync::Arc::ptr_eq(&cursor, &retained[&19]));
        journal.remember_seqs(21, std::sync::Arc::new(vec![21]));
        assert_eq!(journal.derived_seq_entries(), 2);
        assert!(
            journal.cached_seqs(19).is_some(),
            "touching the previous cursor keeps it ahead of the untouched page"
        );
        assert!(journal.cached_seqs(20).is_none());
        assert!(journal.cached_seqs(21).is_some());

        let replaced = std::sync::Arc::new(vec![7]);
        journal.remember_seqs(21, std::sync::Arc::clone(&replaced));
        assert_eq!(
            journal.derived_seq_entries(),
            2,
            "the same bound does not grow the cache"
        );
        let hit = journal.cached_seqs(21).unwrap();
        assert!(std::sync::Arc::ptr_eq(&hit, &replaced));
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
    fn response_journal_sync_failure_faults_without_publishing_but_cold_replays_complete_bytes() {
        struct SyncFailure(std::fs::File);
        impl Sink for SyncFailure {
            fn write_all(&mut self, bytes: &[u8]) -> std::io::Result<()> {
                std::io::Write::write_all(&mut self.0, bytes)
            }
            fn sync_all(&mut self) -> std::io::Result<()> {
                Err(std::io::Error::other("injected journal sync failure"))
            }
        }
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        let blocks = json!([{"type":"text", "text":"界".repeat(10_000)}]);
        let result = json!({"text":"界".repeat(10_000), "blocks":blocks, "stop":"stop"});
        let changes = vec![
            json!({"id":"request:r", "value":{"result":result}}),
            json!({"id":"attempt:r:1", "value":{"number":1,"status":"succeeded","responseRef":"r",
                "text":result["text"],"blocks":result["blocks"],"stop":"stop"}}),
        ];
        journal.handle = Some(Box::new(SyncFailure(
            std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap(),
        )));
        assert_eq!(journal.append(&changes).unwrap_err().code, "storage-failed");
        assert_eq!(journal.seq(), 0);
        assert!(journal.records().is_empty());
        assert!(journal.batches.is_empty());
        assert!(journal.versions("request:r", None).is_empty());
        let bytes = std::fs::read(&path).unwrap();
        assert!(!bytes.is_empty());
        assert_eq!(
            journal
                .append(&[json!({"id":"small", "value":true})])
                .unwrap_err()
                .code,
            "storage-failed"
        );
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        journal.close();
        let cold = Journal::open(&path).unwrap();
        assert_eq!(cold.seq(), 1);
        assert_eq!(
            cold.batches[0],
            changes
                .iter()
                .map(|change| (
                    change["id"].as_str().unwrap().to_owned(),
                    change["value"].clone()
                ))
                .collect::<Vec<_>>()
        );
        assert_eq!(cold.records()["request:r"]["result"], result);
    }

    #[test]
    fn physical_line_limit_includes_the_newline() {
        for excess in [0, 1] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let mut journal = Journal::open(&path).unwrap();
            let base = json!({"version":1,"seq":1,"changes":[{"id":"value","value":""}]});
            let overhead = serde_json::to_vec(&base).unwrap().len() + 1;
            let text = "x".repeat(MAX_RECORD_BYTES - overhead + excess);
            let appended = journal.append(&[json!({"id":"value", "value":text})]);
            if excess == 0 {
                assert_eq!(appended.unwrap(), 1);
                assert_eq!(
                    std::fs::metadata(&path).unwrap().len(),
                    MAX_RECORD_BYTES as u64
                );
                journal.close();
                assert_eq!(Journal::open(&path).unwrap().seq(), 1);
            } else {
                assert_eq!(appended.unwrap_err().code, "record-too-large");
                assert_eq!(journal.seq(), 0);
                assert!(journal.batches.is_empty());
                assert!(std::fs::read(&path).unwrap().is_empty());
            }
        }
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
        let versions = live.versions("shared", None);
        live.close();
        assert_eq!(live.versions("shared", None), versions);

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
        assert_eq!(cold.versions("shared", None), versions);
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        drop(cold);

        let complete = std::fs::read(&path).unwrap();
        let torn = [complete.as_slice(), b"{\"version\":1"].concat();
        std::fs::write(&path, torn).unwrap();
        let reopened = Journal::open(&path).unwrap();
        assert_eq!(reopened.seq(), 2, "a torn tail is never committed");
        assert_eq!(reopened.snapshot(None, None), latest);
        assert_eq!(reopened.versions("shared", None), versions);
        assert!(reopened.versions("missing", None).is_empty());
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
        let versions = journal.versions("accepted", None);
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
        assert!(journal.versions("oversized", None).is_empty());
        assert_eq!(journal.versions("accepted", None), versions);
        assert_eq!(journal.snapshot(None, None), before);
        assert_eq!(
            std::fs::read(&path).unwrap(),
            bytes,
            "size rejection precedes the write"
        );
    }

    #[test]
    fn versions_preserve_order_bounds_and_independent_values() {
        let directory = tempfile::tempdir().unwrap();
        let mut journal = journal(directory.path());
        assert!(journal.versions("shared", None).is_empty());
        let mut original = json!({"nested": {"count": 1}, "items": [1]});
        journal
            .append(&[json!({"id": "shared", "value": original.clone()})])
            .unwrap();
        journal
            .append(&[json!({"id": "unrelated", "value": true})])
            .unwrap();
        journal
            .append(&[json!({"id": "shared", "value": null})])
            .unwrap();
        let upper = journal.seq();
        let expected = vec![(1, original.clone()), (3, Value::Null)];
        let captured = journal.versions("shared", None);
        assert_eq!(captured, expected);
        assert!(journal.versions("missing", None).is_empty());
        assert!(journal.versions("shared", Some(0)).is_empty());
        assert_eq!(journal.versions("shared", Some(2)), expected[..1]);
        assert_eq!(journal.versions("shared", Some(u64::MAX)), expected);
        original["nested"]["count"] = json!(9);
        original["items"][0] = json!(9);
        let mut returned = journal.versions("shared", None);
        returned[0].1["nested"]["count"] = json!(8);
        returned[0].1["items"][0] = json!(8);
        journal
            .records
            .insert("shared".into(), json!("projection changed"));
        journal
            .append(&[json!({"id": "shared", "value": {"next": true}})])
            .unwrap();
        assert_eq!(captured, expected);
        assert_eq!(journal.versions("shared", Some(upper)), expected);
        assert_eq!(
            journal.versions("shared", None)[2],
            (4, json!({"next": true}))
        );
        journal.close();
        let closed = journal.versions("shared", None);
        assert_eq!(closed.len(), 3);
        let cold = Journal::open(directory.path().join("session.jsonl")).unwrap();
        assert_eq!(cold.versions("shared", None), closed);
        assert_eq!(cold.versions("shared", Some(upper)), expected);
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

    #[test]
    fn append_publishes_a_new_view_and_leaves_previous_returns_unchanged() {
        let directory = tempfile::tempdir().unwrap();
        let mut journal = journal(directory.path());
        assert_eq!(journal.first_commit_seq("a", None), None);
        journal
            .append(&[json!({"id": "a", "value": {"n": 1, "items": [{"n": 1}]}})])
            .unwrap();
        let before = journal.snapshot(None, None);
        let versions = journal.versions("a", None);
        let mut held = journal.snapshot(None, None);
        held.insert("a".into(), json!({"n": 99}));
        held.insert("extra".into(), json!(true));
        let mut version_list = versions.clone();
        version_list.push((9, json!("nope")));
        version_list[0].1["n"] = json!(8);

        journal
            .append(&[
                json!({"id": "a", "value": {"n": 2, "items": [{"n": 2}]}}),
                json!({"id": "b", "value": true}),
            ])
            .unwrap();

        assert_eq!(before["a"]["n"], 1);
        assert_eq!(before["a"]["items"][0]["n"], 1);
        assert_eq!(versions, vec![(1, json!({"n": 1, "items": [{"n": 1}]}))]);
        assert_eq!(version_list[0].1["n"], 8);
        assert_eq!(journal.snapshot(None, None)["a"]["n"], 2);
        assert_eq!(journal.snapshot(None, None)["b"], true);
        assert!(!journal.snapshot(None, Some(1)).contains_key("b"));
        assert_eq!(
            journal.versions("a", None),
            vec![
                (1, json!({"n": 1, "items": [{"n": 1}]})),
                (2, json!({"n": 2, "items": [{"n": 2}]})),
            ]
        );
        assert_eq!(
            journal.versions("a", Some(1)),
            vec![(1, json!({"n": 1, "items": [{"n": 1}]}))]
        );
        assert_eq!(journal.versions("b", None), vec![(2, json!(true))]);
        assert_eq!(journal.first_commit_seq("a", None), Some(1));
        assert_eq!(journal.first_commit_seq("b", Some(2)), Some(2));
        assert_eq!(journal.first_commit_seq("b", Some(1)), None);
        let mut first = journal.snapshot(None, None);
        let second = journal.snapshot(None, None);
        first.get_mut("a").unwrap()["n"] = json!(99);
        assert_eq!(second["a"]["n"], 2);
        assert_eq!(journal.versions("a", None)[1].1["n"], 2);
        let mut listed = journal.versions("a", None);
        let again = journal.versions("a", None);
        listed[0].1["n"] = json!(7);
        assert_eq!(again[0].1["n"], 1);
        assert_eq!(journal.snapshot(None, None)["a"]["n"], 2);
    }

    #[test]
    fn first_commit_seq_matches_the_first_published_version() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        assert_eq!(journal.first_commit_seq("input:a", None), None);
        journal
            .append(&[
                json!({"id": "input:a", "value": {"n": 1, "body": "a"}}),
                json!({"id": "input:b", "value": {"n": 1, "body": "b"}}),
            ])
            .unwrap();
        journal
            .append(&[json!({"id": "note", "value": {"n": 1}})])
            .unwrap();
        journal
            .append(&[json!({"id": "input:a", "value": {"n": 2, "body": "later"}})])
            .unwrap();
        let born = journal.versions("input:a", None)[0].0;
        assert_eq!(journal.first_commit_seq("input:a", None), Some(born));
        assert_eq!(
            journal.first_commit_seq("input:b", None),
            journal
                .versions("input:b", None)
                .first()
                .map(|(seq, _)| *seq)
        );
        assert_eq!(journal.first_commit_seq("input:a", Some(born)), Some(born));
        assert_eq!(journal.first_commit_seq("input:a", Some(born - 1)), None);
        assert_eq!(journal.first_commit_seq("missing", None), None);
        assert_eq!(
            journal.first_commit_seq("note", None),
            journal.versions("note", None).first().map(|(seq, _)| *seq)
        );
        assert_eq!(
            journal.first_commit_seq("input:a", None),
            journal.first_commit_seq("input:b", None)
        );
        let seq = journal.seq();
        assert_eq!(
            journal
                .append(&[
                    json!({"id": "input:a", "value": 1}),
                    json!({"id": "input:a", "value": 2}),
                ])
                .unwrap_err()
                .code,
            "invalid-change"
        );
        assert_eq!(journal.seq(), seq);
        assert_eq!(journal.first_commit_seq("input:a", None), Some(born));
        journal.close();
        let cold = Journal::open(&path).unwrap();
        assert_eq!(cold.first_commit_seq("input:a", None), Some(born));
        assert_eq!(
            cold.first_commit_seq("input:b", None),
            journal.first_commit_seq("input:b", None)
        );
        assert_eq!(cold.versions("input:a", None)[0].0, born);
    }

    #[test]
    fn first_commit_seq_touches_the_target_first_slot_only() {
        let directory = tempfile::tempdir().unwrap();
        let mut journal = journal(directory.path());
        let body = "x".repeat(4096);
        for version in 0..12 {
            let mut changes =
                vec![json!({"id": "input:target", "value": {"version": version, "body": body}})];
            for other in 0..8 {
                changes.push(json!({"id": format!("input:other-{other}"), "value": {"version": version, "body": body}}));
            }
            changes.push(json!({"id": format!("note:{version}"), "value": {"body": body}}));
            journal.append(&changes).unwrap();
        }
        journal.trace_reads();
        assert_eq!(journal.first_commit_seq("input:target", None), Some(1));
        let trace = journal.take_traced_reads();
        journal.stop_trace();
        assert_eq!(trace.births, vec!["input:target".to_owned()]);
        assert!(trace.versions.is_empty());
        assert_eq!(trace.ids, 1);
        assert_eq!(trace.slots, 1);
        assert_eq!(trace.batches, 0);
        assert_eq!(trace.clones, 0);
        assert_eq!(journal.take_traced_reads().ids, 0);

        journal.trace_reads();
        let listed = journal.versions("input:target", Some(1));
        let bounded = journal.take_traced_reads();
        assert_eq!(listed.len(), 1);
        assert_eq!(
            bounded.slots, 2,
            "the slot past the bound is seen, then the walk stops"
        );
        assert_eq!(bounded.clones, 1);
        assert_eq!(bounded.batches, 0);
        let all = journal.versions("input:target", None);
        let full = journal.take_traced_reads();
        journal.stop_trace();
        assert_eq!(all.len(), 12);
        assert_eq!(full.slots, 12);
        assert_eq!(full.clones, 12);
        assert_eq!(full.batches, 0);
    }

    #[test]
    fn a_damaged_complete_line_is_still_corrupt_and_does_not_change_the_file() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let good = "{\"version\":1,\"seq\":1,\"changes\":[{\"id\":\"a\",\"value\":1}]}\n";
        let samples = [
            format!(
                "{good}{{broken\n{{\"version\":1,\"seq\":2,\"changes\":[{{\"id\":\"b\",\"value\":2}}]}}\n"
            ),
            format!(
                "{good}{{\"version\":1,\"seq\":3,\"changes\":[{{\"id\":\"b\",\"value\":2}}]}}\n"
            ),
        ];
        for sample in samples {
            std::fs::write(&path, &sample).unwrap();
            let before = std::fs::read(&path).unwrap();
            assert_eq!(Journal::open(&path).err().unwrap().code, "corrupt-session");
            assert_eq!(std::fs::read(&path).unwrap(), before);
        }
    }

    #[test]
    fn a_failed_write_does_not_publish_the_id_index() {
        let directory = tempfile::tempdir().unwrap();
        let mut journal = journal(directory.path());
        journal
            .append(&[json!({"id": "kept", "value": {"n": 1}})])
            .unwrap();
        let snapshot = journal.snapshot(None, None);
        let versions = journal.versions("kept", None);
        let born = journal.first_commit_seq("kept", None);
        journal.handle = Some(Box::new(Failing { failures: 1 }));
        assert_eq!(
            journal
                .append(&[
                    json!({"id": "kept", "value": {"n": 2}}),
                    json!({"id": "new", "value": true}),
                ])
                .unwrap_err()
                .code,
            "storage-failed"
        );
        assert_eq!(journal.seq(), 1);
        assert_eq!(journal.snapshot(None, None), snapshot);
        assert_eq!(journal.versions("kept", None), versions);
        assert!(journal.versions("new", None).is_empty());
        assert_eq!(journal.first_commit_seq("kept", None), born);
        assert_eq!(journal.first_commit_seq("new", None), None);
        assert_eq!(
            journal
                .append(&[json!({"id": "later", "value": true})])
                .unwrap_err()
                .code,
            "storage-failed"
        );
        assert_eq!(journal.versions("kept", None), versions);
    }

    /// 缓存路径对照一份不看索引的全量重放。
    ///
    /// 规模:40 批 × 8 个 id × 5 个上界(0、前一序号、当前序号、当前+3、u64::MAX),
    /// 每批另加当前上界 `None` 的一次 versions、一次缺失 id,以及 12 次 snapshot
    /// (全量、空 seq 集合、5 个上界、5 个上界×随机 seq 集合)。seq 被 17 整除的
    /// 2 批拒写后再比一次。冷开再比 2 次 snapshot 和每个 id 的 2 个上界。
    #[test]
    fn cached_reads_match_full_replay_across_a_random_append_sequence() {
        const BATCHES: u64 = 40;
        const ID_COUNT: usize = 8;
        const BOUNDS: usize = 5;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        let mut lines = Vec::new();
        let ids: Vec<_> = (0..ID_COUNT).map(|index| format!("id{index}")).collect();
        let mut seed = 20_261_113u64;
        let mut random = || {
            seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            seed
        };
        let version_compares = std::cell::Cell::new(0usize);
        let snapshot_compares = std::cell::Cell::new(0usize);

        let value_at = |batch: u64, slot: usize| -> Value {
            match (batch + slot as u64) % 6 {
                0 => json!(batch * 10 + slot as u64),
                1 => json!(format!("v{batch}.{slot}")),
                2 => Value::Null,
                3 => json!(slot % 2 == 0),
                4 => {
                    json!({"nested": {"n": batch, "tag": format!("t{slot}")}, "items": [batch, {"n": slot}]})
                }
                _ => json!([batch, {"id": slot, "ok": true}]),
            }
        };
        let bounds = |batch: u64| -> [Option<u64>; BOUNDS] {
            [
                Some(0),
                Some(batch.saturating_sub(1)),
                Some(batch),
                Some(batch.saturating_add(3)),
                Some(u64::MAX),
            ]
        };
        let compare_snapshot = |journal: &Journal,
                                lines: &[String],
                                seqs: Option<&BTreeSet<u64>>,
                                until: Option<u64>| {
            assert_eq!(
                journal.snapshot(seqs, until),
                replay_snapshot(lines, seqs, until)
            );
            snapshot_compares.set(snapshot_compares.get() + 1);
        };
        let compare_versions =
            |journal: &Journal, lines: &[String], id: &str, until: Option<u64>| {
                let actual = journal.versions(id, until);
                let expected = replay_versions(lines, id, until);
                assert_eq!(actual, expected);
                assert_eq!(
                    journal.first_commit_seq(id, until),
                    expected.first().map(|(seq, _)| *seq)
                );
                version_compares.set(version_compares.get() + 1);
            };

        for batch in 1..=BATCHES {
            let width = 1 + (random() as usize % 4);
            let mut chosen = Vec::new();
            while chosen.len() < width {
                let id = ids[(random() as usize) % ids.len()].clone();
                if !chosen.contains(&id) {
                    chosen.push(id);
                }
            }
            let changes: Vec<_> = chosen
                .iter()
                .enumerate()
                .map(|(slot, id)| json!({"id": id, "value": value_at(batch, slot)}))
                .collect();
            lines.push(logical_line(batch, &changes));
            journal.append(&changes).unwrap();
            compare_snapshot(&journal, &lines, None, None);
            compare_snapshot(&journal, &lines, Some(&BTreeSet::new()), None);
            let mut selected = BTreeSet::new();
            for seq in 1..=batch {
                if random() % 10 < 3 {
                    selected.insert(seq);
                }
            }
            selected.insert(batch + 5);
            for until in bounds(batch) {
                compare_snapshot(&journal, &lines, None, until);
                compare_snapshot(&journal, &lines, Some(&selected), until);
                for id in &ids {
                    compare_versions(&journal, &lines, id, until);
                }
            }
            compare_versions(&journal, &lines, &chosen[0], None);
            compare_versions(&journal, &lines, "missing", Some(batch));
            if batch % 17 == 0 {
                assert_eq!(
                    journal
                        .append(&[
                            json!({"id": "bad id", "value": 1}),
                            json!({"id": "bad id", "value": 2}),
                        ])
                        .unwrap_err()
                        .code,
                    "invalid-change"
                );
                compare_snapshot(&journal, &lines, None, None);
                compare_versions(&journal, &lines, &chosen[0], None);
            }
        }

        assert_eq!(journal.seq(), BATCHES);
        assert_eq!(lines.len(), BATCHES as usize);
        journal.close();
        let cold = Journal::open(&path).unwrap();
        compare_snapshot(&cold, &lines, None, None);
        compare_snapshot(
            &cold,
            &lines,
            Some(&BTreeSet::from([1, 20, BATCHES, 999])),
            Some(15),
        );
        for id in &ids {
            compare_versions(&cold, &lines, id, None);
            compare_versions(&cold, &lines, id, Some(10));
        }
        let rejected = (1..=BATCHES).filter(|batch| batch % 17 == 0).count();
        assert_eq!(
            version_compares.get(),
            BATCHES as usize * (ID_COUNT * BOUNDS + 2) + rejected + ID_COUNT * 2
        );
        assert_eq!(
            snapshot_compares.get(),
            BATCHES as usize * (2 + BOUNDS * 2) + rejected + 2
        );
        assert_eq!(version_compares.get(), 1_698);
        assert_eq!(snapshot_compares.get(), 484);
    }

    /// 同一生成器的公共前缀。B 与 2B 各自查自己的末端上界;
    /// `pinned` 只在前 4 批出现,版本数不随 B 增长。
    #[test]
    fn versions_cost_does_not_grow_linearly_with_batch_count() {
        const B: u64 = 64;
        const REPEATS: u32 = 200;
        let (small_trace, small_once, small_repeat, small_versions) = measure_pinned(B, REPEATS);
        let (large_trace, large_once, large_repeat, large_versions) =
            measure_pinned(B * 2, REPEATS);
        assert_eq!(small_versions, large_versions);
        assert_eq!(small_versions.len(), 4);
        assert_eq!(small_trace.slots, large_trace.slots);
        assert_eq!(small_trace.slots, 4);
        assert_eq!(small_trace.clones, 4);
        assert_eq!(large_trace.clones, 4);
        assert_eq!(small_trace.batches, 0);
        assert_eq!(large_trace.batches, 0);
        assert!(
            large_trace.slots < B,
            "slots {} must not track batch count {} / {}",
            large_trace.slots,
            B,
            B * 2
        );
        eprintln!(
            "VERSIONS_COST B={B} slots={} clones={} batches={} once_us={} repeat_us={}",
            small_trace.slots,
            small_trace.clones,
            small_trace.batches,
            small_once.as_micros(),
            small_repeat.as_micros()
        );
        eprintln!(
            "VERSIONS_COST 2B={} slots={} clones={} batches={} once_us={} repeat_us={}",
            B * 2,
            large_trace.slots,
            large_trace.clones,
            large_trace.batches,
            large_once.as_micros(),
            large_repeat.as_micros()
        );
    }

    fn measure_pinned(
        batches: u64,
        repeats: u32,
    ) -> (
        super::ReadTrace,
        std::time::Duration,
        std::time::Duration,
        Vec<(u64, Value)>,
    ) {
        let directory = tempfile::tempdir().unwrap();
        let mut journal = journal(directory.path());
        extend_generated(&mut journal, batches);
        journal.trace_reads();
        let started = std::time::Instant::now();
        let versions = journal.versions("pinned", Some(journal.seq()));
        let once = started.elapsed();
        let trace = journal.take_traced_reads();
        journal.stop_trace();
        let started = std::time::Instant::now();
        for _ in 0..repeats {
            std::hint::black_box(journal.versions("pinned", Some(journal.seq())));
        }
        let repeat = started.elapsed() / repeats;
        (trace, once, repeat, versions)
    }

    fn extend_generated(journal: &mut Journal, batches: u64) {
        for seq in 1..=batches {
            let mut changes = vec![json!({
                "id": format!("note:{seq}"),
                "value": {"n": seq, "body": "x".repeat(32)}
            })];
            if seq <= 4 {
                changes.push(json!({
                    "id": "pinned",
                    "value": {"n": seq, "body": "p".repeat(32)}
                }));
            }
            journal.append(&changes).unwrap();
        }
    }

    fn logical_line(seq: u64, changes: &[Value]) -> String {
        serde_json::to_string(&json!({"version": 1, "seq": seq, "changes": changes})).unwrap()
    }

    fn replay_snapshot(
        lines: &[String],
        seqs: Option<&BTreeSet<u64>>,
        until_seq: Option<u64>,
    ) -> BTreeMap<String, Value> {
        let until = until_seq.unwrap_or(lines.len() as u64);
        let mut latest = BTreeMap::new();
        for (index, line) in lines.iter().enumerate() {
            let seq = index as u64 + 1;
            if seq > until {
                break;
            }
            if seqs.is_some_and(|seqs| !seqs.contains(&seq)) {
                continue;
            }
            let row: Value = serde_json::from_str(line).unwrap();
            for change in row["changes"].as_array().unwrap() {
                latest.insert(
                    change["id"].as_str().unwrap().to_owned(),
                    change["value"].clone(),
                );
            }
        }
        latest
    }

    fn replay_versions(
        lines: &[String],
        identifier: &str,
        until_seq: Option<u64>,
    ) -> Vec<(u64, Value)> {
        let until = until_seq.unwrap_or(lines.len() as u64);
        let mut versions = Vec::new();
        for (index, line) in lines.iter().enumerate() {
            let seq = index as u64 + 1;
            if seq > until {
                break;
            }
            let row: Value = serde_json::from_str(line).unwrap();
            for change in row["changes"].as_array().unwrap() {
                if change["id"] == identifier {
                    versions.push((seq, change["value"].clone()));
                }
            }
        }
        versions
    }
}
