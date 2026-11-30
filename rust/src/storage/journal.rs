//! 追加式 JSONL 日志:打开即冷重放,损坏分级,每批落盘后序号递增。

use std::cell::{Cell, RefCell, UnsafeCell};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::Arc;

use serde_json::{Value, json};

use crate::errors::{Error, Result};

use super::journal_index::{self, ClassifyOptions, IndexRow, SourceVerdict};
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
    /// 索引源在这次 load 里只观察一次。loop/generation 且整份分类通过时，
    /// 已发布前缀不重放，只留下偏移表；未发布尾部和尾修仍走现有解码。
    fn load(&mut self, initial_data: Option<Vec<u8>>) -> Result<()> {
        let data = match initial_data {
            Some(bytes) => bytes,
            None => match fs::read(&self.path) {
                Ok(data) => data,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
                Err(_) => return Err(storage_failed()),
            },
        };
        let complete = data
            .iter()
            .rposition(|byte| *byte == b'\n')
            .map_or(0, |last| last + 1);
        if self.read_only {
            self.size = complete as u64;
            self.replay(&data[..complete])?;
            return Ok(());
        }
        self.size = data.len() as u64;
        let verdict = self.observe_index(&data);
        let installed = if let Some(SourceVerdict::Accept(accepted)) = verdict.as_ref() {
            self.try_fast(&data, accepted, complete)?
        } else {
            false
        };
        if !installed {
            self.replay(&data[..complete])?;
        }
        let writer = self.open_writer()?;
        self.handle = Some(writer);
        if let Ok(metadata) = fs::metadata(&self.path) {
            self.size = metadata.len();
        }
        let tail = &data[complete..];
        if !tail.is_empty() {
            self.repair_tail(tail, complete as u64)?;
        }
        self.settle_derived(verdict.as_ref());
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
        self.prepare_changes(changes_of(&row))?;
        let batch = self.logical_batch(&row)?;
        self.write_line(b"\n")?;
        let mut line = tail.to_vec();
        line.push(b'\n');
        self.publish(batch.clone());
        self.record_pending(size, &line, &batch);
        self.size = size + line.len() as u64;
        Ok(())
    }

    fn logical_batch(&self, row: &Value) -> Result<Vec<(String, Value)>> {
        let changes = row["changes"].as_array().ok_or_else(corrupt_session)?;
        let logical = response::decode_with_dir(
            changes,
            self.records(),
            &self.path,
            self.response_artifacts_dir_override.as_deref(),
            |seqs, upper| self.snapshot_from(seqs, upper),
        )?;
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
    fn truncate_tail(&mut self, size: u64) -> Result<()> {
        let handle = OpenOptions::new()
            .write(true)
            .open(&self.path)
            .map_err(|_| storage_failed())?;
        handle.set_len(size).map_err(|_| storage_failed())?;
        handle.sync_all().map_err(|_| storage_failed())?;
        self.size = size;
        Ok(())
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

impl Journal {
    fn observe_index(&mut self, data: &[u8]) -> Option<SourceVerdict> {
        self.index_observations += 1;
        let (stat, _) = journal_index::observe_source(&self.path, Some(data));
        Some(journal_index::classify_source(
            &self.path,
            &stat,
            ClassifyOptions {
                verify_index: true,
                stat_signals: true,
                logged_channel: None,
                from: Some(data),
                index_dir: self.index_dir_override.as_deref(),
                session_id: self.session_id_override.as_deref(),
            },
        ))
    }

    fn settle_derived(&mut self, verdict: Option<&SourceVerdict>) {
        if let Some(SourceVerdict::Accept(accepted)) = verdict {
            self.derived.published = true;
            self.derived.frontier_seq = accepted.frontier_seq;
            self.derived.frontier_offset = accepted.frontier_offset;
        }
        let (frontier_offset, frontier_seq) = if self.derived.published {
            (self.derived.frontier_offset, self.derived.frontier_seq)
        } else {
            (0, 0)
        };
        self.derived.pending_bytes = self.size.saturating_sub(frontier_offset);
        self.derived.pending_batches = self.seq.saturating_sub(frontier_seq);
    }

    fn try_fast(
        &mut self,
        data: &[u8],
        accepted: &journal_index::AcceptedSource,
        complete: usize,
    ) -> Result<bool> {
        if !fast_eligible(data) {
            return Ok(false);
        }
        match self.install_fast(data, accepted, complete) {
            Ok(()) => Ok(true),
            Err(error) if error.code == "digest-drift" => {
                self.reset_projection();
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    fn install_fast(
        &mut self,
        data: &[u8],
        accepted: &journal_index::AcceptedSource,
        complete: usize,
    ) -> Result<()> {
        let rows: Vec<IndexRow> = accepted
            .rows
            .clone()
            .unwrap_or_default()
            .into_iter()
            .filter(|row| row.seq <= accepted.frontier_seq)
            .collect();
        if rows.len() as u64 != accepted.frontier_seq {
            return Err(corrupt_session());
        }
        for row in &rows {
            let start = row.offset as usize;
            let end = start + row.length as usize;
            let line = data.get(start..end).ok_or_else(corrupt_session)?;
            if line.last() != Some(&b'\n') || journal_index::sha256_hex(line) != row.digest {
                return Err(corrupt_session());
            }
            let text =
                std::str::from_utf8(&line[..line.len() - 1]).map_err(|_| corrupt_session())?;
            let parsed = decode(text, row.seq)?;
            let batch = physical_batch(&parsed)?;
            self.publish(batch);
        }
        self.fast = Some(FastPrefix {
            rows,
            frontier_seq: accepted.frontier_seq,
            frontier_offset: accepted.frontier_offset,
            logical: Cell::new(false),
        });
        if complete > accepted.frontier_offset as usize {
            let tail = data
                .get(accepted.frontier_offset as usize..complete)
                .ok_or_else(corrupt_session)?;
            self.replay_region(tail)?;
        }
        // 只解码 workflow 检查点闭包(最新缓存点名的正文)。records() 会把
        // 整份前缀换成逻辑值,打开时就把已闭合历史正文读进来。
        if self.records_raw().contains_key("workflow") && !self.logical_ids.contains("workflow") {
            self.logicalize("workflow", &mut Vec::new())?;
        }
        Ok(())
    }

    fn replay_region(&mut self, data: &[u8]) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        let text = std::str::from_utf8(data).map_err(|_| corrupt_session())?;
        if !text.ends_with('\n') {
            return Err(corrupt_session());
        }
        for line in text[..text.len() - 1].split('\n') {
            let row = decode(line, self.seq + 1)?;
            self.prepare_changes(changes_of(&row))?;
            let batch = self.logical_batch(&row)?;
            self.publish(batch);
        }
        Ok(())
    }

    fn reset_projection(&mut self) {
        *self.records_mut() = BTreeMap::new();
        self.order.clear();
        *self.batches_mut() = Vec::new();
        self.versions_by_id.clear();
        self.seq = 0;
        self.fast = None;
        self.logical_ids.clear();
    }

    /// `&self` 读路径上的整份回退。Journal 不是 `Sync`，这次重建期间没有别的借用。
    #[allow(invalid_reference_casting)]
    fn fallback_dense_shared(&self) -> Result<()> {
        let data = fs::read(&self.path).map_err(|_| storage_failed())?;
        let complete = data
            .iter()
            .rposition(|byte| *byte == b'\n')
            .map_or(0, |last| last + 1);
        let journal = unsafe { &mut *(self as *const Journal as *mut Journal) };
        journal.reset_projection();
        journal.replay(&data[..complete])
    }

    fn prepare_changes(&mut self, changes: &[Value]) -> Result<()> {
        if self.fast.is_none() {
            return Ok(());
        }
        let (refs, timeline) = collect_codec_refs(changes);
        let mut stack = Vec::new();
        for id in refs {
            self.logicalize(&id, &mut stack)?;
        }
        if timeline {
            let timeline_ids = self.timeline_ids();
            for id in timeline_ids {
                self.logicalize(&id, &mut stack)?;
            }
        }
        Ok(())
    }

    fn logicalize(&mut self, id: &str, stack: &mut Vec<String>) -> Result<()> {
        if self.fast.as_ref().is_some_and(|fast| fast.logical.get())
            || self.logical_ids.contains(id)
        {
            return Ok(());
        }
        if stack.iter().any(|seen| seen == id) {
            return Ok(());
        }
        let frontier = self
            .fast
            .as_ref()
            .map(|fast| fast.frontier_seq)
            .unwrap_or(0);
        let Some(seq) = self.latest_prefix_seq(id, frontier) else {
            return Ok(());
        };
        stack.push(id.to_owned());
        let parsed = self.read_prefix_changes(seq)?;
        let closure = closure_ids(&parsed, id);
        let subset: Vec<Value> = parsed
            .iter()
            .filter(|change| closure.contains(change["id"].as_str().unwrap_or_default()))
            .cloned()
            .collect();
        let (refs, timeline) = collect_codec_refs(&subset);
        let cross: Vec<String> = refs
            .into_iter()
            .filter(|ref_id| !closure.contains(ref_id))
            .collect();
        for ref_id in cross {
            self.logicalize(&ref_id, stack)?;
        }
        if timeline {
            let timeline_ids = self.timeline_ids();
            for ref_id in timeline_ids {
                if !closure.contains(&ref_id) {
                    self.logicalize(&ref_id, stack)?;
                }
            }
        }
        stack.pop();
        let logical = self.decode_subset(&subset)?;
        self.apply_logical(seq, &logical)
    }

    fn latest_prefix_seq(&self, id: &str, frontier: u64) -> Option<u64> {
        self.versions_by_id
            .get(id)?
            .iter()
            .rev()
            .map(|slot| slot.seq)
            .find(|seq| *seq <= frontier)
    }

    fn read_prefix_changes(&self, seq: u64) -> Result<Vec<Value>> {
        let row = self
            .fast
            .as_ref()
            .and_then(|fast| fast.rows.get(seq as usize - 1))
            .filter(|row| row.seq == seq)
            .ok_or_else(corrupt_session)?;
        let file = File::open(&self.path).map_err(|_| corrupt_session())?;
        let mut buffer = vec![0; row.length as usize];
        let read = read_exact_at(&file, &mut buffer, row.offset).map_err(|_| corrupt_session())?;
        if read != buffer.len() || journal_index::sha256_hex(&buffer) != row.digest {
            return Err(corrupt_session());
        }
        let text =
            std::str::from_utf8(&buffer[..buffer.len() - 1]).map_err(|_| corrupt_session())?;
        let parsed = decode(text, seq)?;
        let changes = parsed["changes"].as_array().ok_or_else(corrupt_session)?;
        Ok(changes.clone())
    }

    fn decode_subset(&self, subset: &[Value]) -> Result<Vec<(String, Value)>> {
        self.in_materialization.set(true);
        let decoded = response::decode_with_dir(
            subset,
            self.records(),
            &self.path,
            self.response_artifacts_dir_override.as_deref(),
            |seqs, upper| self.snapshot_from(seqs, upper),
        );
        self.in_materialization.set(false);
        Ok(decoded?
            .into_iter()
            .map(|change| {
                (
                    change["id"].as_str().unwrap_or_default().to_owned(),
                    change["value"].clone(),
                )
            })
            .collect())
    }

    fn apply_logical(&mut self, seq: u64, logical: &[(String, Value)]) -> Result<()> {
        let row = self
            .fast
            .as_ref()
            .and_then(|fast| fast.rows.get(seq as usize - 1))
            .cloned()
            .ok_or_else(corrupt_session)?;
        for (id, value) in logical {
            let expected = row.ids.get(id).ok_or_else(corrupt_session)?;
            if &journal_index::value_digest(value)? != expected {
                return Err(Error::new("digest-drift", 503));
            }
        }
        {
            let batch = &mut self.batches_mut()[seq as usize - 1];
            for (id, value) in logical {
                if let Some(slot) = batch.iter_mut().find(|(existing, _)| existing == id) {
                    slot.1 = value.clone();
                }
            }
        }
        for (id, value) in logical {
            let latest = self
                .versions_by_id
                .get(id)
                .and_then(|slots| slots.last())
                .map(|slot| slot.seq);
            if latest == Some(seq) {
                self.records_mut().insert(id.clone(), value.clone());
                self.logical_ids.insert(id.clone());
            }
        }
        Ok(())
    }

    fn timeline_ids(&self) -> Vec<String> {
        self.order
            .iter()
            .filter(|id| {
                id.starts_with("node:")
                    || id.starts_with("branch:")
                    || id.starts_with("point:")
                    || *id == "current"
            })
            .cloned()
            .collect()
    }

    fn rebuild_logical_prefix(&self, frontier: u64) -> Result<()> {
        let mut scratch = BTreeMap::new();
        for seq in 1..=frontier {
            let changes = self.read_prefix_changes(seq)?;
            let decoded = response::decode_with_dir(
                &changes,
                &scratch,
                &self.path,
                self.response_artifacts_dir_override.as_deref(),
                |seqs, upper| self.snapshot_from(seqs, upper),
            )?;
            let pairs: Vec<(String, Value)> = decoded
                .into_iter()
                .map(|change| {
                    (
                        change["id"].as_str().unwrap_or_default().to_owned(),
                        change["value"].clone(),
                    )
                })
                .collect();
            let row = self
                .fast
                .as_ref()
                .and_then(|fast| fast.rows.get(seq as usize - 1))
                .ok_or_else(corrupt_session)?;
            for (id, value) in &pairs {
                let expected = row.ids.get(id).ok_or_else(corrupt_session)?;
                if &journal_index::value_digest(value)? != expected {
                    return Err(Error::new("digest-drift", 503));
                }
            }
            // 先写入已解码前缀，后面的 snapshot 才能看见逻辑历史。
            unsafe {
                let batches = &mut *self.batches.get();
                batches[seq as usize - 1] = pairs.clone();
            }
            for (id, value) in pairs {
                scratch.insert(id, value);
            }
        }
        let tail: Vec<Vec<(String, Value)>> = self
            .batches()
            .iter()
            .skip(frontier as usize)
            .cloned()
            .collect();
        let records = unsafe { &mut *self.records.get() };
        records.clear();
        records.extend(scratch);
        for batch in tail {
            for (id, value) in batch {
                records.insert(id, value);
            }
        }
        Ok(())
    }

    fn record_pending(&mut self, offset: u64, line: &[u8], batch: &[(String, Value)]) {
        let mut ids = BTreeMap::new();
        for (id, value) in batch {
            let Ok(digest) = journal_index::value_digest(value) else {
                return;
            };
            ids.insert(id.clone(), digest);
        }
        self.derived.pending_rows.push(IndexRow {
            seq: self.seq,
            offset,
            length: line.len() as u64,
            digest: journal_index::sha256_hex(line),
            ids,
        });
    }

    fn advance_publication(&mut self, bytes: u64) {
        self.size += bytes;
        self.derived.pending_bytes += bytes;
        self.derived.pending_batches += 1;
        if !self.derived.force
            && self.derived.pending_bytes < journal_index::PUBLISH_PENDING_BYTES
            && self.derived.pending_batches < journal_index::PUBLISH_PENDING_BATCHES
        {
            return;
        }
        self.publish_derived();
    }

    fn publish_derived(&mut self) {
        if self.read_only || self.faulted || self.handle.is_none() {
            return;
        }
        if !self.derived.force && self.derived.pending_batches == 0 {
            return;
        }
        self.derived.force = false;
        let _ = self.publish_derived_inner();
    }

    fn publish_derived_inner(&mut self) -> Result<()> {
        self.seam("journal-fsynced");
        let (rows, bytes) = self.build_publication()?;
        let (stat, _) = journal_index::observe_source(&self.path, None);
        let manifest = journal_index::build_manifest(
            &self.path,
            &rows,
            &bytes,
            &stat,
            self.session_id_override.as_deref(),
        )
        .map_err(|_| storage_failed())?;
        let index_dir =
            journal_index::index_directory_for_with(&self.path, self.index_dir_override.as_deref());
        journal_index::write_generation_file(&index_dir, &manifest.index.generation, &bytes)
            .map_err(|_| storage_failed())?;
        self.seam("generation-written");
        journal_index::publish_manifest_file(&index_dir, &manifest)
            .map_err(|_| storage_failed())?;
        self.seam("manifest-renamed");
        journal_index::cleanup_generations(&index_dir, &manifest.index.generation);
        self.derived.published = true;
        self.derived.frontier_seq = manifest.frontier.seq;
        self.derived.frontier_offset = manifest.frontier.offset;
        self.derived.pending_rows.clear();
        self.derived.pending_bytes = 0;
        self.derived.pending_batches = 0;
        if let Some(fast) = self.fast.as_mut() {
            fast.rows = rows;
            fast.frontier_seq = manifest.frontier.seq;
            fast.frontier_offset = manifest.frontier.offset;
            fast.logical.set(true);
        }
        Ok(())
    }

    fn build_publication(&mut self) -> Result<(Vec<IndexRow>, Vec<u8>)> {
        let (stat, _) = journal_index::observe_source(&self.path, None);
        let logged = self
            .records()
            .get("session")
            .and_then(|record| record["channel"].as_str())
            .map(str::to_owned);
        let mut prefix = Vec::new();
        let mut start_seq = 0u64;
        let mut start_offset = 0u64;
        if self.derived.published {
            let verdict = journal_index::classify_source(
                &self.path,
                &stat,
                ClassifyOptions {
                    verify_index: true,
                    stat_signals: true,
                    logged_channel: logged.as_deref(),
                    from: None,
                    index_dir: self.index_dir_override.as_deref(),
                    session_id: self.session_id_override.as_deref(),
                },
            );
            if let SourceVerdict::Accept(accepted) = verdict {
                prefix = accepted
                    .rows
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|row| row.seq <= accepted.frontier_seq)
                    .collect();
                start_seq = accepted.frontier_seq;
                start_offset = accepted.frontier_offset;
            }
        }
        if start_seq == 0 && self.fast.as_ref().is_some_and(|fast| !fast.logical.get()) {
            self.ensure_logical()?;
        }
        let mut rows = prefix;
        rows.extend(self.scan_region(start_seq, start_offset)?);
        rows.extend(self.derived.pending_rows.iter().cloned());
        let bytes = journal_index::serialize_rows(&rows);
        Ok((rows, bytes))
    }

    fn scan_region(&self, start_seq: u64, start_offset: u64) -> Result<Vec<IndexRow>> {
        let end = self
            .derived
            .pending_rows
            .first()
            .map(|row| row.offset)
            .unwrap_or(self.size);
        if end <= start_offset {
            return Ok(Vec::new());
        }
        let file = File::open(&self.path).map_err(|_| storage_failed())?;
        let mut region = vec![0; (end - start_offset) as usize];
        let read = read_exact_at(&file, &mut region, start_offset).map_err(|_| storage_failed())?;
        if read != region.len() {
            return Err(storage_failed());
        }
        let mut rows = Vec::new();
        let mut line_start = 0usize;
        while line_start < region.len() {
            let Some(relative_end) = region[line_start..].iter().position(|byte| *byte == b'\n')
            else {
                break;
            };
            let line_end = line_start + relative_end + 1;
            let line = &region[line_start..line_end];
            let seq = start_seq + rows.len() as u64 + 1;
            let batch = self
                .batches()
                .get(seq as usize - 1)
                .ok_or_else(storage_failed)?;
            let mut ids = BTreeMap::new();
            for (id, value) in batch {
                ids.insert(id.clone(), journal_index::value_digest(value)?);
            }
            rows.push(IndexRow {
                seq,
                offset: start_offset + line_start as u64,
                length: line.len() as u64,
                digest: journal_index::sha256_hex(line),
                ids,
            });
            line_start = line_end;
        }
        Ok(rows)
    }

    fn seam(&self, point: &str) {
        let _ = point;
        #[cfg(test)]
        if std::env::var("SOLARIS_PUBLISH_SEAM").ok().as_deref() == Some(point) {
            unsafe {
                kill(getpid(), 9);
            }
        }
    }
}

#[cfg(test)]
unsafe extern "C" {
    fn getpid() -> i32;
    fn kill(pid: i32, sig: i32) -> i32;
}

fn fast_eligible(data: &[u8]) -> bool {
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

fn physical_batch(row: &Value) -> Result<Vec<(String, Value)>> {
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

fn closure_ids(changes: &[Value], id: &str) -> HashSet<String> {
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

fn collect_codec_refs(changes: &[Value]) -> (HashSet<String>, bool) {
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

fn nonempty(value: Option<&Value>) -> Option<&str> {
    value
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
}

fn read_exact_at(file: &File, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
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
fn write_batch(handle: &mut Box<dyn Sink>, bytes: &[u8]) -> io::Result<()> {
    handle.write_all(bytes)?;
    handle.sync_all()
}

/// 解析一行重放记录;任何偏离批次形状都按损坏处理。
fn changes_of(row: &Value) -> &[Value] {
    row["changes"].as_array().map(Vec::as_slice).unwrap_or(&[])
}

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
    use std::process::Command;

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
        assert!(journal.batches().is_empty());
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
            cold.batches()[0],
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
                assert!(journal.batches().is_empty());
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
            .records_mut()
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

        journal.records_mut().get_mut("value").unwrap()["nested"]["count"] = json!(4);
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

    fn loop_journal(dir: &Path) -> (std::path::PathBuf, Journal) {
        let path = dir.join("tick").join("s1.jsonl");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        (path.clone(), Journal::open(&path).unwrap())
    }

    fn session_change(kind: &str) -> Value {
        json!({"id":"session","value":{"kind":kind,"channel":"tick","createdAt":"t0","sessionId":"s1"}})
    }

    #[test]
    fn loop_publish_and_hydrate_match_dense_reads() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut journal) = loop_journal(dir.path());
        journal.append(&[session_change("loop")]).unwrap();
        journal
            .append(&[json!({"id":"input:r","value":{"status":"completed","n":1}})])
            .unwrap();
        journal
            .append(&[json!({"id":"note","value":{"ok":true,"n":2}})])
            .unwrap();
        assert!(
            !super::super::journal_index::index_directory_for(&path)
                .join("manifest.json")
                .exists(),
            "under the threshold a live append does not publish"
        );
        journal.close();
        let index = super::super::journal_index::index_directory_for(&path);
        assert!(index.join("manifest.json").is_file());
        let generations = std::fs::read_dir(index.join("g")).unwrap().count();
        assert_eq!(generations, 1);

        let hydrated = Journal::open(&path).unwrap();
        assert!(hydrated.fast_installed());
        assert_eq!(hydrated.index_observations(), 1);
        let snapshot = hydrated.snapshot(None, None);
        let versions = hydrated.versions("note", None);
        assert!(hydrated.versions("missing", None).is_empty());
        assert!(hydrated.records().get("missing").is_none());
        let digest =
            super::super::journal_index::state_digest_of_records(hydrated.records()).unwrap();
        drop(hydrated);

        super::super::journal_index::remove_index_directory(&path).unwrap();
        let dense = Journal::open(&path).unwrap();
        assert!(!dense.fast_installed());
        assert_eq!(dense.snapshot(None, None), snapshot);
        assert_eq!(dense.versions("note", None), versions);
        assert_eq!(
            super::super::journal_index::state_digest_of_records(dense.records()).unwrap(),
            digest
        );
    }

    #[test]
    fn interactive_close_publishes_but_reopen_stays_dense() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut journal) = loop_journal(dir.path());
        journal.append(&[session_change("interactive")]).unwrap();
        journal.close();
        let reopened = Journal::open(&path).unwrap();
        assert!(!reopened.fast_installed());
        assert_eq!(reopened.seq(), 1);
        assert_eq!(reopened.index_observations(), 1);
    }

    #[test]
    fn forced_publication_covers_the_tail_below_the_threshold() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut journal) = loop_journal(dir.path());
        journal.append(&[session_change("loop")]).unwrap();
        journal.request_forced_publication();
        journal
            .append(&[json!({"id":"rewind","value":{"ok":true}})])
            .unwrap();
        let manifest: Value = serde_json::from_slice(
            &std::fs::read(
                super::super::journal_index::index_directory_for(&path).join("manifest.json"),
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(manifest["frontier"]["seq"], 2);
        let cold = Journal::open(&path).unwrap();
        assert!(cold.fast_installed());
        assert_eq!(cold.records()["rewind"]["ok"], true);
    }

    fn artifact_files(path: &Path) -> Vec<std::path::PathBuf> {
        let dir = path.with_file_name(format!(
            "{}.artifacts",
            path.file_stem().unwrap().to_string_lossy()
        ));
        let mut files: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|file| file.extension().and_then(|ext| ext.to_str()) == Some("json"))
            .collect();
        files.sort();
        files
    }

    fn cached_round(round: u64, chars: usize) -> Vec<Value> {
        let text = "字".repeat(chars);
        let request_id = format!("in{round}");
        let reference = format!("r{round}");
        vec![
            json!({"id": format!("input:{request_id}"), "value": {
                "requestId": request_id, "content": "c", "status": "completed",
                "admittedSeq": round, "round": round
            }}),
            json!({"id": format!("request:{reference}"), "value": {
                "requestRef": reference, "purpose": "answer", "origin": "loop-round",
                "owner": {"submissionId": request_id},
                "result": {"text": text, "blocks": [{"type": "text", "text": text}], "stop": "stop"}
            }}),
            json!({"id": "workflow", "value": {
                "inputRef": request_id, "round": round,
                "requests": {"stable": {
                    "status": "completed", "responseRef": reference, "text": text
                }},
                "investigations": {}, "state": {}, "saved": {}
            }}),
        ]
    }

    #[test]
    fn hydrate_open_leaves_closed_bodies_unread() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut journal) = loop_journal(dir.path());
        journal.append(&[session_change("loop")]).unwrap();
        for (round, chars) in [(1_u64, 4000_usize), (2, 6000), (3, 8000)] {
            journal.append(&cached_round(round, chars)).unwrap();
        }
        journal.close();
        let files = artifact_files(&path);
        assert_eq!(files.len(), 3);
        let sizes: Vec<u64> = files
            .iter()
            .map(|file| std::fs::metadata(file).unwrap().len())
            .collect();
        assert_eq!(
            sizes.iter().collect::<std::collections::HashSet<_>>().len(),
            3
        );

        super::super::response::reset_body_read_bytes();
        let mut opened = Journal::open(&path).unwrap();
        let read = super::super::response::body_read_bytes();
        assert!(opened.fast_installed());
        assert!(opened.prefix_lazy());
        assert_eq!(sizes.iter().filter(|size| **size == read).count(), 1);
        let keys = opened.record_keys().to_vec();
        for id in &keys {
            let needed = id == "session"
                || id == "workflow"
                || id == "loop"
                || id == "stop"
                || id == "binding"
                || id.starts_with("input:")
                || id.starts_with("inbox:");
            if needed {
                opened.materialize(id).unwrap();
            }
        }
        assert_eq!(super::super::response::body_read_bytes(), read);
        assert!(opened.prefix_lazy());
        drop(opened);

        let essential = files
            .iter()
            .find(|file| std::fs::metadata(file).unwrap().len() == read)
            .unwrap()
            .clone();
        for file in &files {
            if file != &essential {
                std::fs::remove_file(file).unwrap();
            }
        }
        super::super::response::reset_body_read_bytes();
        let reopened = Journal::open(&path).unwrap();
        assert!(reopened.prefix_lazy());
        assert_eq!(super::super::response::body_read_bytes(), read);
        let full = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = reopened.records();
        }));
        assert!(full.is_err(), "整份解码必须碰到已删除的闭合正文");

        std::fs::remove_file(&essential).unwrap();
        match Journal::open(&path) {
            Ok(_) => panic!("缺正文必须拒绝打开"),
            Err(error) => assert_eq!(error.code, "corrupt-session"),
        }
    }

    #[test]
    fn hydrate_cold_open_skips_the_dense_body_scan() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut journal) = loop_journal(dir.path());
        journal.append(&[session_change("loop")]).unwrap();
        journal.append(&cached_round(1, 4000)).unwrap();
        for n in 0..1000 {
            if n % 50 == 0 {
                journal
                    .append(&cached_round((n as u64) + 2, 20_000))
                    .unwrap();
            } else {
                journal
                    .append(&[json!({"id": format!("note:{n}"), "value": {"n": n}})])
                    .unwrap();
            }
        }
        journal.close();
        let started = std::time::Instant::now();
        let hydrated = Journal::open(&path).unwrap();
        let hydrate_ms = started.elapsed().as_millis();
        assert!(hydrated.fast_installed());
        assert!(hydrated.prefix_lazy());
        drop(hydrated);
        super::super::journal_index::remove_index_directory(&path).unwrap();
        let started = std::time::Instant::now();
        let dense = Journal::open(&path).unwrap();
        let dense_ms = started.elapsed().as_millis();
        assert!(!dense.fast_installed());
        eprintln!("hydrate_open_ms={hydrate_ms} dense_open_ms={dense_ms}");
        assert!(
            hydrate_ms < dense_ms,
            "hydrate {hydrate_ms}ms should be cheaper than dense {dense_ms}ms"
        );
    }

    #[test]
    fn a_broken_manifest_reopens_dense_and_matches() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut journal) = loop_journal(dir.path());
        journal.append(&[session_change("loop")]).unwrap();
        journal
            .append(&[json!({"id":"note","value":{"n":1}})])
            .unwrap();
        journal.close();
        let manifest =
            super::super::journal_index::index_directory_for(&path).join("manifest.json");
        std::fs::write(&manifest, b"{not json").unwrap();
        let hydrated = Journal::open(&path).unwrap();
        assert!(!hydrated.fast_installed());
        super::super::journal_index::remove_index_directory(&path).unwrap();
        let dense = Journal::open(&path).unwrap();
        assert_eq!(hydrated.snapshot(None, None), dense.snapshot(None, None));
    }

    #[test]
    fn faulted_journal_does_not_publish() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut journal) = loop_journal(dir.path());
        journal.append(&[session_change("loop")]).unwrap();
        journal.fail_append(false);
        assert_eq!(
            journal
                .append(&[json!({"id":"note","value":true})])
                .unwrap_err()
                .code,
            "storage-failed"
        );
        journal.close();
        assert!(
            !super::super::journal_index::index_directory_for(&path)
                .join("manifest.json")
                .exists()
        );
    }

    #[test]
    fn publication_failure_keeps_the_committed_batch() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut journal) = loop_journal(dir.path());
        journal.append(&[session_change("loop")]).unwrap();
        let index = super::super::journal_index::index_directory_for(&path);
        std::fs::write(&index, b"not-a-directory").unwrap();
        journal.request_forced_publication();
        journal
            .append(&[json!({"id":"note","value":{"kept":true}})])
            .unwrap();
        assert_eq!(journal.seq(), 2);
        assert_eq!(journal.records()["note"]["kept"], true);
        journal.close();
        let cold = Journal::open(&path).unwrap();
        assert_eq!(cold.seq(), 2);
        assert!(!cold.fast_installed());
    }

    #[test]
    fn mtime_change_at_the_frontier_falls_back_to_dense() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut journal) = loop_journal(dir.path());
        journal.append(&[session_change("loop")]).unwrap();
        journal.close();
        let touched = Command::new("touch").arg(&path).status().unwrap();
        assert!(touched.success());
        let hydrated = Journal::open(&path).unwrap();
        assert!(!hydrated.fast_installed());
        assert_eq!(hydrated.snapshot(None, None)["session"]["kind"], "loop");
    }

    fn run_publish_child(dir: &Path, seam: &str) -> std::process::ExitStatus {
        let mut child = Command::new(std::env::current_exe().unwrap());
        child.env("SOLARIS_PUBLISH_CHILD", seam);
        child.env("SOLARIS_PUBLISH_SEAM", seam);
        child.env("SOLARIS_PUBLISH_DIR", dir);
        child.args([
            "--exact",
            "storage::journal::tests::publish_crash_windows_replay_the_batch_once",
            "--test-threads",
            "1",
        ]);
        child.status().unwrap()
    }

    #[test]
    fn publish_crash_windows_replay_the_batch_once() {
        if let Ok(seam) = std::env::var("SOLARIS_PUBLISH_CHILD") {
            let dir = std::env::var("SOLARIS_PUBLISH_DIR").unwrap();
            let path = Path::new(&dir).join("tick").join("s1.jsonl");
            let mut journal = Journal::open(&path).unwrap();
            journal.request_forced_publication();
            journal
                .append(&[json!({"id":"note","value":{"seam":seam}})])
                .unwrap();
            return;
        }
        for seam in ["journal-fsynced", "generation-written", "manifest-renamed"] {
            let dir = tempfile::tempdir().unwrap();
            let (path, mut journal) = loop_journal(dir.path());
            journal.append(&[session_change("loop")]).unwrap();
            journal.close();
            let before = std::fs::read(
                super::super::journal_index::index_directory_for(&path).join("manifest.json"),
            )
            .unwrap();
            let status = run_publish_child(dir.path(), seam);
            assert!(!status.success(), "{seam} child should die at the seam");
            let cold = Journal::open(&path).unwrap();
            assert_eq!(cold.seq(), 2, "{seam}");
            assert_eq!(cold.versions("note", None).len(), 1, "{seam}");
            let after = std::fs::read(
                super::super::journal_index::index_directory_for(&path).join("manifest.json"),
            )
            .unwrap();
            if seam == "manifest-renamed" {
                assert_ne!(after, before, "{seam}");
                assert!(cold.fast_installed(), "{seam}");
            } else {
                assert_eq!(after, before, "{seam}");
            }
        }
    }
}
