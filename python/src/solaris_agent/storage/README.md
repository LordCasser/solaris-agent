# storage:持久存储

**用途**:物理数据卷与编码边界:单 session 追加日志(Journal,冷重放/损坏分级/尾修)、卷级单写者锁(VolumeLock)、顺序重放恢复。

**架构位置与职责边界**:session 提交已校验的变更批次,storage 追加(write+flush+fsync)并确认完整写入后 session 才发布新快照;打开时沿日志冷重放重建 records。不执行模型、工具、授权或 session 生命周期策略;server 持有卷级单进程锁([VolumeLock](lock.py)),storage 不调度工作。工具证据 artifact 文件由 [core/tool/evidence](../core/tool/README.md) 写读(session 级 `<sessionId>.artifacts/` 目录,内容寻址命名),storage 不拥有其语义。职责详情见 [arch_example/storage](../../../../arch_example/storage/README.md)。

**当前功能**:已实现 JSONL Journal——每提交批 append 一行 `{"version":1,"seq":n,"changes":[{"id","value"},...]}`;变更 id 形状与批内去重校验(非空字符串、ASCII 字母数字起始,后续仅 `[A-Za-z0-9_.:-]`,无独立长度上限;公开 requestId 的 128 字符上限归入口校验,内部命名空间不缩短该范围)、非 JSON 值拒绝(invalid-json)、1MiB 单行上限、目录自动创建、单写者句柄复用与 `close()`(关闭后追加返回 session-closed 503)。打开即冷重放:逐行 `json.loads` + version/seq 连续校验(从 1 递增)+ 变更形状校验,重建 `records`(id→最新 value)与 `seq`;同时建立按 id 保存的私有 JSON 历史版本索引。`Journal.snapshot(*, seqs=None, until_seq=None)` 按已提交 seq 集合与物理上界取每个 id 在该范围内最后一次 upsert,`null` 仍作为当前值保留;返回值独立解码,不受原 changes、`records` 或其他 snapshot 返回值后续修改影响。索引只由完整冷重放/成功落盘的 append 构造,完整尾批修复计入、撕裂尾截断不计入;损坏分级——末行无换行符时先按完整批次判据(`json.loads` 成功 + version/seq/changes 形状合法 = 内容完整)尝试保留:解析成功则补写换行并 fsync 落盘保留该记录,解析失败才按截断重写尾修(fsync);完整区域内任何坏行(含中间坏行、UTF-8 解码失败)拒绝为 corrupt-session 503 且不改文件。每批 append 经 write+flush+os.fsync 落盘;write/flush/fsync 任一 OSError 即置 faulted 并抛 storage-failed 503——faulted 后任何 append 直接 storage-failed 拒绝(不重试、不继续),`seq` 仅在成功落盘后递增,坏写不占用 seq。已实现 VolumeLock:`.solaris-agent.lock` + fcntl flock(独占、非阻塞,POSIX),被他进程持有时拒绝 volume-already-open 409(details `{"constraint":"storage-owner"}`),close 释放锁。F1 的 session-exists 拒绝重开行为已被冷重放恢复取代。未实现:并发写序列化(attempt 重试归 core/model)、timeline branch/node/turn 的解释与分支可见性查询、压缩记录(F10)、运行中写入故障后的内存快照失效跟踪(faulted 仅拒绝后续写入)。

**文件**

- `__init__.py`:包入口,再导出 Journal/VolumeLock。
- `journal.py`:追加式 JSONL 日志——冷重放与按提交 seq 构建的不可变历史版本索引、固定 seq 集合/物理上界快照、损坏分级与尾修(内容完整尾行补换行保留,撕裂尾行截断)、fsync 批次追加、写故障 faulted 拒绝后续 append、关闭。
- `lock.py`:数据卷单写者生命周期锁(锁文件 + fcntl flock,单进程最简,POSIX)。

**共同合同**:[根 openspec](../../../../openspec/) · [session-service](../../../../openspec/specs/session-service/spec.md)(数据卷单进程独占、恢复扫描条款)
