//! 追加式 JSONL 日志:打开即冷重放,损坏分级,每批落盘后序号递增。

use std::cell::{Cell, RefCell, UnsafeCell};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fs::{self, OpenOptions};
#[cfg(test)]
use std::io;
use std::path::PathBuf;
use std::sync::Arc;

use serde_json::Value;

use crate::errors::{Error, Result};

use super::journal_index::IndexRow;
use super::response;

mod codec;
mod replay;
#[cfg(test)]
mod tests;

use codec::{
    Sink, encode_line, storage_failed, validate_changes, write_batch,
};
#[cfg(test)]
use codec::{MAX_RECORD_BYTES, decode, valid_id};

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

/// 写侧未发布记账。前沿来自上次接受的 manifest；没有 sidecar 时从 0 起算。
struct Derived {
    frontier_seq: u64,
    frontier_offset: u64,
    published: bool,
    pending_rows: Vec<IndexRow>,
    pending_bytes: u64,
    pending_batches: u64,
    force: bool,
}

impl Default for Derived {
    fn default() -> Self {
        Self {
            frontier_seq: 0,
            frontier_offset: 0,
            published: false,
            pending_rows: Vec::new(),
            pending_bytes: 0,
            pending_batches: 0,
            force: false,
        }
    }
}

/// loop/generation 冷开的已验证前缀。`logical` 为假时，前缀批次仍是物理行，
/// 值按需解码；interactive/workflow 不装这条路径。
struct FastPrefix {
    rows: Vec<IndexRow>,
    frontier_seq: u64,
    frontier_offset: u64,
    logical: Cell<bool>,
}

/// Options for opening a [`Journal`] with explicit session identity, artifact/index directories,
/// or strictly read-only snapshot semantics.
#[derive(Clone, Debug, Default)]
pub struct JournalOpenOptions {
    /// Explicit session ID written into derived index manifests instead of deriving from journal filename.
    pub session_id: Option<String>,
    /// Explicit directory for externalized response bodies (`<sha256>.json`).
    pub response_artifacts_dir: Option<PathBuf>,
    /// Explicit directory for derived read index (`manifest.json` and `g/<sha256>.idx`).
    pub index_dir: Option<PathBuf>,
    /// Strictly read-only snapshot mode: never creates dirs, never opens writer, never repairs tail, never writes index.
    pub read_only: bool,
    /// Optional pre-read journal bytes for single-read TOCTOU-free read-only loading.
    pub initial_data: Option<Vec<u8>>,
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
    session_id_override: Option<String>,
    response_artifacts_dir_override: Option<PathBuf>,
    index_dir_override: Option<PathBuf>,
    read_only: bool,
    seq: u64,
    /// 当前投影。hydrate 完成前，前缀里还没被点名的记录可能仍是物理值；
    /// `ensure_logical` 之后与 dense 重放逐值相同。
    records: UnsafeCell<BTreeMap<String, Value>>,
    order: Vec<String>,
    /// 已提交批次的完整版本:下标 `seq - 1`。dense 路径上从一开始就是逻辑值；
    /// hydrate 路径上前缀先放物理行，第一次逻辑读再整行换掉。
    batches: UnsafeCell<Vec<Vec<(String, Value)>>>,
    /// id → 已发布版本槽,按 commit seq 升序。
    versions_by_id: HashMap<String, Vec<VersionSlot>>,
    /// session 按某个已发布上界填入的序号列表。Journal 不解释、不填充;
    /// 只留最近使用的两个上界。冷开是新的 Journal,列表为空,由 session 重算。
    derived_seqs: RefCell<DerivedSeqCache>,
    handle: Option<Box<dyn Sink>>,
    faulted: bool,
    size: u64,
    derived: Derived,
    fast: Option<FastPrefix>,
    /// 最新值已经是逻辑值的 id。物理前缀不在这里。
    logical_ids: HashSet<String>,
    in_materialization: Cell<bool>,
    index_observations: u32,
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
        Self::open_with(path, JournalOpenOptions::default())
    }

    /// 以显式布局路径、会话身份或只读快照选项打开日志。
    ///
    /// 当 `opts.read_only == true` 时绝不创建目录、绝不打开写句柄、绝不尾修或截断、
    /// 绝不读写派生索引，仅以只读方式重放至最后一个完整 `\n` 的已提交前缀。
    pub fn open_with(path: impl Into<PathBuf>, opts: JournalOpenOptions) -> Result<Self> {
        let path = path.into();
        if !opts.read_only
            && let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent).map_err(|_| storage_failed())?;
        }
        let mut journal = Self {
            path,
            session_id_override: opts.session_id,
            response_artifacts_dir_override: opts.response_artifacts_dir,
            index_dir_override: opts.index_dir,
            read_only: opts.read_only,
            seq: 0,
            records: UnsafeCell::new(BTreeMap::new()),
            order: Vec::new(),
            batches: UnsafeCell::new(Vec::new()),
            versions_by_id: HashMap::new(),
            derived_seqs: RefCell::new(DerivedSeqCache::new()),
            handle: None,
            faulted: false,
            size: 0,
            derived: Derived::default(),
            fast: None,
            logical_ids: HashSet::new(),
            in_materialization: Cell::new(false),
            index_observations: 0,
            #[cfg(test)]
            trace: RefCell::new(None),
        };
        journal.load(opts.initial_data)?;
        Ok(journal)
    }

    /// 当前提交序号;0 表示这个 session 还没有任何记录。
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// 日志文件路径。
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn path(&self) -> &std::path::Path {
        &self.path
    }

    /// 重放重建的记录快照:变更 id → 最新 value。
    ///
    /// hydrate 前缀在第一次要整份投影时解码成与 dense 相同的逻辑值。
    /// 冷开恢复不要走这里:整份投影会读已闭合历史正文。用 [`record_keys`]
    /// 与 [`materialize`]。
    pub fn records(&self) -> &BTreeMap<String, Value> {
        if !self.in_materialization.get() {
            if let Err(error) = self.ensure_logical() {
                panic!("{}", error.code);
            }
        }
        self.records_raw()
    }

    fn records_raw(&self) -> &BTreeMap<String, Value> {
        unsafe { &*self.records.get() }
    }

    /// 首插键序。不解码值,hydrate 前缀也不把物理行换成逻辑值。
    pub(crate) fn record_keys(&self) -> &[String] {
        &self.order
    }

    /// 已发布前缀是否仍有未整份解码的物理值。
    ///
    /// interactive/workflow 不装快速路径,恒为 false,恢复继续克隆整份投影。
    pub(crate) fn prefix_lazy(&self) -> bool {
        self.fast.as_ref().is_some_and(|fast| !fast.logical.get())
    }

    /// 当前内存里的值,不解码。物理前缀记录仍是日志原文。
    pub(crate) fn peek_record(&self, id: &str) -> Option<&Value> {
        self.records_raw().get(id)
    }

    /// 键是否存在。不解码值。
    pub(crate) fn contains_record(&self, id: &str) -> bool {
        self.records_raw().contains_key(id)
    }

    /// 按 id 取一份逻辑值。
    ///
    /// hydrate 前缀只解码这一条及其同行引用闭包,其余已发布值保持物理惰性。
    /// 值摘要不符则整份回退 dense,与 [`ensure_logical`] 相同。
    pub(crate) fn materialize(&mut self, id: &str) -> Result<Option<Value>> {
        if self.prefix_lazy()
            && !self.logical_ids.contains(id)
            && self.records_raw().contains_key(id)
        {
            if let Err(error) = self.logicalize(id, &mut Vec::new()) {
                if error.code == "digest-drift" {
                    self.fallback_dense_shared()?;
                } else {
                    return Err(error);
                }
            }
        }
        Ok(self.records_raw().get(id).cloned())
    }

    fn records_mut(&self) -> &mut BTreeMap<String, Value> {
        unsafe { &mut *self.records.get() }
    }

    fn batches(&self) -> &[Vec<(String, Value)>] {
        unsafe { &*self.batches.get() }
    }

    fn batches_mut(&self) -> &mut Vec<Vec<(String, Value)>> {
        unsafe { &mut *self.batches.get() }
    }

    /// 把 hydrate 前缀换成与 dense 重放相同的逻辑值。没有快速路径时是空操作。
    ///
    /// 值摘要对不上是内部 `digest-drift`（调用方整份回退 dense）；行摘要或
    /// 正文损坏仍是 `corrupt-session`。已经对齐之后不再读正文。
    pub(crate) fn ensure_logical(&self) -> Result<()> {
        let Some(frontier) = self
            .fast
            .as_ref()
            .filter(|fast| !fast.logical.get())
            .map(|fast| fast.frontier_seq)
        else {
            return Ok(());
        };
        if self.in_materialization.get() {
            return Ok(());
        }
        self.in_materialization.set(true);
        let rebuilt = self.rebuild_logical_prefix(frontier);
        self.in_materialization.set(false);
        match rebuilt {
            Ok(()) => {
                if let Some(fast) = self.fast.as_ref() {
                    fast.logical.set(true);
                }
                Ok(())
            }
            Err(error) if error.code == "digest-drift" => self.fallback_dense_shared(),
            Err(error) => Err(error),
        }
    }

    /// 本次 load 观察索引源的次数。尾修和同一句柄上的第二次读取都不该再加。
    #[cfg(test)]
    pub(crate) fn index_observations(&self) -> u32 {
        self.index_observations
    }

    /// hydrate 路径是否装上了。interactive/workflow 和任何分类失败都是 false。
    #[cfg(test)]
    pub(crate) fn fast_installed(&self) -> bool {
        self.fast.is_some()
    }

    /// rewind 提交前调用:下一次成功追加无视 1MiB/128 批阈值发布。
    ///
    /// 只置位。幂等重放不调用。发布失败不回滚已经落下的 canonical 批次。
    pub(crate) fn request_forced_publication(&mut self) {
        self.derived.force = true;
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
        if !self.in_materialization.get() {
            if let Err(error) = self.ensure_logical() {
                panic!("{}", error.code);
            }
        }
        self.snapshot_from(seqs, until_seq)
    }

    fn snapshot_from(
        &self,
        seqs: Option<&BTreeSet<u64>>,
        until_seq: Option<u64>,
    ) -> BTreeMap<String, Value> {
        let until = until_seq.unwrap_or(self.seq);
        let mut latest = BTreeMap::new();
        for (index, changes) in self.batches().iter().enumerate() {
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
        if !self.in_materialization.get() {
            if let Err(error) = self.ensure_logical() {
                panic!("{}", error.code);
            }
        }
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
            let value = self.batches()[slot.batch][slot.change].1.clone();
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

    /// Iterate every committed `(seq, id, value)` across all historical and active branches.
    pub(crate) fn for_each_batch_change(&self, mut f: impl FnMut(u64, &str, &Value)) {
        if !self.in_materialization.get()
            && let Err(error) = self.ensure_logical()
        {
            panic!("{}", error.code);
        }
        for (index, changes) in self.batches().iter().enumerate() {
            let seq = index as u64 + 1;
            for (id, value) in changes {
                f(seq, id, value);
            }
        }
    }

    /// Return the `(commit_seq, change_index)` of the first committed version of `identifier`
    /// satisfying `pred`. Used to derive admitted deferred tools strictly in Journal physical
    /// commit order rather than alphabetical `call:<ref>` order.
    pub(crate) fn first_matching_commit_order(
        &self,
        identifier: &str,
        pred: impl Fn(&Value) -> bool,
    ) -> Option<(u64, usize)> {
        if !self.in_materialization.get()
            && let Err(error) = self.ensure_logical()
        {
            panic!("{}", error.code);
        }
        let slots = self.versions_by_id.get(identifier)?;
        let batches = self.batches();
        for slot in slots {
            let value = &batches[slot.batch][slot.change].1;
            if pred(value) {
                return Some((slot.seq, slot.change));
            }
        }
        None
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
    ///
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
        if self.read_only || self.handle.is_none() {
            return Err(Error::new("session-closed", 503));
        }
        if self.faulted {
            return Err(storage_failed());
        }
        validate_changes(changes)?;
        self.ensure_logical()?;
        self.prepare_changes(changes)?;
        let physical = response::encode_with_dir(
            changes,
            self.records(),
            &self.path,
            self.response_artifacts_dir_override.as_deref(),
            |seqs, upper| self.snapshot_from(seqs, upper),
        )?;
        let mut line = encode_line(self.seq + 1, &physical)?;
        line.push('\n');
        let handle = self.handle.as_mut().expect("checked append handle");
        let written = write_batch(handle, line.as_bytes());
        if written.is_err() {
            self.faulted = true;
            return Err(storage_failed());
        }
        let batch: Vec<(String, Value)> = changes
            .iter()
            .map(|change| {
                (
                    change["id"].as_str().unwrap_or_default().to_owned(),
                    change["value"].clone(),
                )
            })
            .collect();
        let offset = self.size;
        self.publish(batch.clone());
        self.record_pending(offset, line.as_bytes(), &batch);
        self.advance_publication(line.len() as u64);
        Ok(self.seq)
    }

    /// 以首插位保置覆盖一条记录:新 id 追加进插入序,已有 id 原位更新。
    fn upsert(&mut self, id: &str, value: Value) {
        if !self.records().contains_key(id) {
            self.order.push(id.to_owned());
        }
        self.records_mut().insert(id.to_owned(), value);
    }

    /// 发布一个已落盘批次:更新当前投影,追加不可变版本索引并递增序号。
    ///
    /// 只在写入落盘成功或冷重放确认批次后调用。id 版本槽与 `batches` 一起
    /// 延长;拒写、faulted 和损坏行不会到这里,因此读路径只消费已验证数据。
    fn publish(&mut self, changes: Vec<(String, Value)>) {
        let batch_index = self.batches().len();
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
        self.batches_mut().push(changes);
        self.seq = seq;
        if self.fast.is_some() {
            let ids: Vec<String> = self
                .batches()
                .last()
                .into_iter()
                .flatten()
                .map(|(id, _)| id.clone())
                .collect();
            for id in ids {
                self.logical_ids.insert(id);
            }
        }
    }

    /// Whether the append handle has been closed; reading this never changes the journal.
    pub(crate) fn closed(&self) -> bool {
        self.handle.is_none()
    }

    /// 关闭追加句柄;之后追加返回 `session-closed`。
    ///
    /// 未发布尾部先尝试发布。发布失败留下旧 manifest，不成为 close 的新错误。
    /// 只读模式下为无副作用空操作。句柄由 `File` 的 drop 关闭,std 无法回报 close 错误。
    pub fn close(&mut self) {
        if self.read_only {
            self.handle = None;
            return;
        }
        if self.handle.is_some() && self.ensure_logical().is_ok() {
            self.publish_derived();
        }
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

